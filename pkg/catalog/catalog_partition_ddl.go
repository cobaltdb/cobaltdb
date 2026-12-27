package catalog

import (
	"fmt"
	"math"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Partition maintenance: ALTER TABLE ... ADD PARTITION, DROP PARTITION
// and TRUNCATE PARTITION (MySQL's retention pattern for time-series
// tables). Each changes the partition trees in place under the catalog's
// write lock, refused while a transaction has buffered writes to the
// table; DROP and TRUNCATE rebuild the table's secondary indexes, whose
// entries named the removed rows. Like MySQL's DDL they are not undone by
// a ROLLBACK.

// partitionDefFor converts a partition definition: a LIST partition's
// values (ListKeys), a RANGE bound (integer MaxValue, MAXVALUE, or another
// value as Bound). prevMax is the previous integer bound.
func (c *Catalog) partitionDefFor(sp *query.SinglePartition, prevMax *int64) (PartitionDef, error) {
	pd := PartitionDef{Name: sp.Name}
	if sp.In {
		for _, ve := range sp.Values {
			v, err := evaluateExpression(c, nil, nil, ve, nil)
			if err != nil {
				return pd, fmt.Errorf("partition %s: %w", sp.Name, err)
			}
			pd.ListKeys = append(pd.ListKeys, partitionValueKey(v))
		}
		return pd, nil
	}
	if len(sp.Values) == 0 {
		return pd, nil
	}
	if isMaxValuePartitionBound(sp.Values[0]) {
		pd.MaxValue, pd.MinValue, pd.IsMax = math.MaxInt64, *prevMax, true
		*prevMax = pd.MaxValue
		return pd, nil
	}
	if nl, ok := sp.Values[0].(*query.NumberLiteral); ok {
		pd.MaxValue, pd.MinValue = int64(nl.Value), *prevMax
		*prevMax = pd.MaxValue
		return pd, nil
	}
	// A bound that is an expression (TO_DAYS('2024-01-01')) or a string
	// (RANGE COLUMNS over dates): its value.
	v, err := evaluateExpression(c, nil, nil, sp.Values[0], nil)
	if err != nil {
		return pd, fmt.Errorf("partition %s: %w", sp.Name, err)
	}
	if f, ok := v.(float64); ok && f == math.Trunc(f) {
		v = int64(f)
	}
	if n, isInt := v.(int64); isInt {
		pd.MaxValue, pd.MinValue = n, *prevMax
		*prevMax = n
	} else {
		pd.Bound = ValueToStringKey(v)
	}
	return pd, nil
}

// partitionedTableLocked returns a partitioned table that no transaction
// has buffered writes to.
func (c *Catalog) partitionedTableLocked(tableName string) (*TableDef, error) {
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return nil, err
	}
	if table.Partition == nil {
		return nil, fmt.Errorf("Partition management on a not partitioned table is not possible") //nolint:staticcheck // MySQL's message (1505)
	}
	if c.pendingWritesToTableLocked(table.Name) {
		return nil, fmt.Errorf("cannot change the partitions of %s while a transaction has uncommitted writes to it", table.Name)
	}
	return table, nil
}

// AddPartitions adds RANGE or LIST partitions after the existing ones.
func (c *Catalog) AddPartitions(tableName string, def *query.PartitionDef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	info := table.Partition
	if def == nil || len(def.Partitions) == 0 {
		return fmt.Errorf("ADD PARTITION needs partition definitions")
	}
	prevMax := int64(math.MinInt64)
	for _, p := range info.Partitions {
		if p.Bound == "" {
			prevMax = p.MaxValue
		}
	}
	var added []PartitionDef
	for _, sp := range def.Partitions {
		for _, p := range info.Partitions {
			if strings.EqualFold(p.Name, sp.Name) {
				return fmt.Errorf("Duplicate partition name %s", sp.Name) //nolint:staticcheck // MySQL's message (1517)
			}
		}
		if info.Type == query.PartitionTypeRange {
			if n := len(info.Partitions); n > 0 && info.Partitions[n-1].IsMax {
				return fmt.Errorf("MAXVALUE can only be used in last partition definition") //nolint:staticcheck // MySQL's message (1481)
			}
			last := prevMax
			pd, err := c.partitionDefFor(sp, &prevMax)
			if err != nil {
				return err
			}
			if pd.Bound == "" && !pd.IsMax && pd.MaxValue <= last && len(info.Partitions) > 0 {
				return fmt.Errorf("VALUES LESS THAN value must be strictly increasing for each partition") //nolint:staticcheck // MySQL's message (1493)
			}
			added = append(added, pd)
			continue
		}
		pd, err := c.partitionDefFor(sp, &prevMax)
		if err != nil {
			return err
		}
		added = append(added, pd)
	}
	all := append(append([]PartitionDef(nil), info.Partitions...), added...)
	if err := partitionLayoutError(info.Type, info.ColumnsForm, 0, all, def.Partitions); err != nil {
		return err
	}
	for i := range added {
		tree, err := btree.NewBTree(c.pool)
		if err != nil {
			return fmt.Errorf("failed to create partition tree for %s:%s: %w", table.Name, added[i].Name, err)
		}
		added[i].RootPageID = tree.RootPageID()
		c.tableTrees[table.Name+":"+added[i].Name] = tree
	}
	info.Partitions = append(info.Partitions, added...)
	return nil
}

// DropPartitions drops RANGE or LIST partitions and their rows.
func (c *Catalog) DropPartitions(tableName string, names []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	info := table.Partition
	if info.Type != query.PartitionTypeRange && info.Type != query.PartitionTypeList {
		return fmt.Errorf("DROP PARTITION can only be used on RANGE/LIST partitions") //nolint:staticcheck // MySQL's message (1512)
	}
	drop := map[string]bool{}
	for _, n := range names {
		found := false
		for _, p := range info.Partitions {
			if strings.EqualFold(p.Name, n) {
				found = true
				drop[strings.ToLower(p.Name)] = true
			}
		}
		if !found {
			return fmt.Errorf("Error in list of partitions to DROP") //nolint:staticcheck // MySQL's message (1507)
		}
	}
	if len(drop) == len(info.Partitions) {
		return fmt.Errorf("Cannot remove all partitions, use DROP TABLE instead") //nolint:staticcheck // MySQL's message (1508)
	}
	kept := info.Partitions[:0:0]
	for _, p := range info.Partitions {
		if drop[strings.ToLower(p.Name)] {
			delete(c.tableTrees, table.Name+":"+p.Name)
			continue
		}
		kept = append(kept, p)
	}
	info.Partitions = kept
	return c.rebuildTableIndexesLocked(table.Name)
}

// TruncatePartitions removes the rows of the named partitions (every
// partition when names is nil).
func (c *Catalog) TruncatePartitions(tableName string, names []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	var trees []btree.TreeStore
	for _, p := range table.Partition.Partitions {
		match := names == nil
		for _, n := range names {
			if strings.EqualFold(n, p.Name) {
				match = true
			}
		}
		if match {
			if tree := c.tableTrees[table.Name+":"+p.Name]; tree != nil {
				trees = append(trees, tree)
			}
		}
	}
	if names != nil && len(trees) != len(names) {
		return fmt.Errorf("Unknown partition in table '%s'", table.Name) //nolint:staticcheck // close to MySQL's 1735
	}
	for _, tree := range trees {
		if err := c.replaceTreeContentsLocked(tree, nil); err != nil {
			return err
		}
	}
	return c.rebuildTableIndexesLocked(table.Name)
}

// ReorganizePartitions replaces consecutive partitions by new definitions
// and moves their rows into them (MySQL's REORGANIZE PARTITION: splitting
// a MAXVALUE partition is how RANGE tables with one gain partitions). A
// row no new partition takes fails the statement before anything changes.
func (c *Catalog) ReorganizePartitions(tableName string, names []string, def *query.PartitionDef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	info := table.Partition
	if info.Type != query.PartitionTypeRange && info.Type != query.PartitionTypeList {
		return fmt.Errorf("REORGANIZE PARTITION without definitions is only supported for RANGE/LIST here")
	}
	if def == nil || len(def.Partitions) == 0 || len(names) == 0 {
		return fmt.Errorf("REORGANIZE PARTITION needs partitions and definitions")
	}
	// The named partitions, consecutive and in order.
	first := -1
	for i, p := range info.Partitions {
		if strings.EqualFold(p.Name, names[0]) {
			first = i
		}
	}
	if first < 0 || first+len(names) > len(info.Partitions) {
		return fmt.Errorf("Error in list of partitions to REORGANIZE") //nolint:staticcheck // MySQL's message (1507)
	}
	for k, n := range names {
		if !strings.EqualFold(info.Partitions[first+k].Name, n) {
			return fmt.Errorf("Error in list of partitions to REORGANIZE") //nolint:staticcheck // MySQL's message (1507)
		}
	}
	// New definitions; bounds continue from the partition before.
	prevMax := int64(math.MinInt64)
	if first > 0 && info.Partitions[first-1].Bound == "" {
		prevMax = info.Partitions[first-1].MaxValue
	}
	var added []PartitionDef
	for _, sp := range def.Partitions {
		for i, p := range info.Partitions {
			if (i < first || i >= first+len(names)) && strings.EqualFold(p.Name, sp.Name) {
				return fmt.Errorf("Duplicate partition name %s", sp.Name) //nolint:staticcheck // MySQL's message (1517)
			}
		}
		pd, err := c.partitionDefFor(sp, &prevMax)
		if err != nil {
			return err
		}
		added = append(added, pd)
	}
	newParts := append(append(append([]PartitionDef(nil), info.Partitions[:first]...), added...), info.Partitions[first+len(names):]...)
	if info.Type == query.PartitionTypeRange {
		// The bounds must still increase strictly (MySQL's 1493): a new
		// partition below or at its predecessor's bound was accepted.
		prev, havePrev := int64(0), false
		for i, p := range newParts {
			if p.IsMax {
				if i != len(newParts)-1 {
					return fmt.Errorf("MAXVALUE can only be used in last partition definition") //nolint:staticcheck // MySQL's message (1481)
				}
				continue
			}
			if p.Bound != "" {
				havePrev = false // RANGE COLUMNS bounds are compared elsewhere
				continue
			}
			if havePrev && p.MaxValue <= prev {
				return fmt.Errorf("VALUES LESS THAN value must be strictly increasing for each partition") //nolint:staticcheck // MySQL's message (1493)
			}
			prev, havePrev = p.MaxValue, true
		}
	}
	// Route the old partitions' rows into the new ones before changing
	// anything.
	probe := &TableDef{Name: table.Name, Columns: table.Columns, PrimaryKey: table.PrimaryKey,
		Partition: &PartitionInfo{Type: info.Type, Column: info.Column, Expr: info.Expr, ColumnsForm: info.ColumnsForm, Partitions: newParts}}
	moved := map[string][][2][]byte{}
	for _, n := range names {
		tree := c.tableTrees[table.Name+":"+info.Partitions[first+indexOfName(names, n)].Name]
		if tree == nil {
			continue
		}
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return err
		}
		for iter.HasNext() {
			k, v, err := iter.Next()
			if err != nil {
				iter.Close()
				return err
			}
			row, err := decodeVersionedRow(v, len(table.Columns))
			if err != nil {
				iter.Close()
				return fmt.Errorf("REORGANIZE PARTITION: failed to decode a row of %s: %w", table.Name, err)
			}
			pv, err := c.partitionValue(probe, row.Data)
			if err != nil {
				iter.Close()
				return err
			}
			target, err := probe.partitionForValue(pv)
			if err != nil {
				iter.Close()
				return err
			}
			moved[target] = append(moved[target], [2][]byte{append([]byte(nil), k...), append([]byte(nil), v...)})
		}
		iter.Close()
	}
	for i := range added {
		tree, err := btree.NewBTree(c.pool)
		if err != nil {
			return fmt.Errorf("failed to create partition tree for %s:%s: %w", table.Name, added[i].Name, err)
		}
		added[i].RootPageID = tree.RootPageID()
		for _, kv := range moved[table.Name+":"+added[i].Name] {
			if err := tree.Put(kv[0], kv[1]); err != nil {
				return err
			}
		}
		// A new partition may reuse an old one's name: drop the old tree
		// first.
		c.tableTrees[table.Name+":"+added[i].Name] = tree
	}
	for _, n := range names {
		stillNamed := false
		for _, a := range added {
			if strings.EqualFold(a.Name, n) {
				stillNamed = true
			}
		}
		if !stillNamed {
			delete(c.tableTrees, table.Name+":"+info.Partitions[first+indexOfName(names, n)].Name)
		}
	}
	info.Partitions = append(append(append([]PartitionDef(nil), info.Partitions[:first]...), added...), info.Partitions[first+len(names):]...)
	return nil
}

// indexOfName is the position of n in names (case-insensitive).
func indexOfName(names []string, n string) int {
	for i, x := range names {
		if strings.EqualFold(x, n) {
			return i
		}
	}
	return -1
}

// partitionInfoFor builds a table's partitioning from its PARTITION BY
// clause (no trees yet).
func (c *Catalog) partitionInfoFor(def *query.PartitionDef) (*PartitionInfo, error) {
	info := &PartitionInfo{Type: def.Type, Column: def.Column, ColumnsForm: def.Columns}
	if def.Expression != nil {
		info.Expr = exprToSQL(def.Expression)
	}
	if def.NumPartitions > 0 {
		info.NumParts = def.NumPartitions
	}
	// RANGE ... LESS THAN: each value is the partition's upper bound.
	prevMax := int64(math.MinInt64)
	for _, sp := range def.Partitions {
		pd, err := c.partitionDefFor(sp, &prevMax)
		if err != nil {
			return nil, err
		}
		info.Partitions = append(info.Partitions, pd)
	}
	// HASH/KEY with PARTITIONS n and no definitions: p0 .. p(n-1).
	if len(info.Partitions) == 0 && info.NumParts > 0 {
		for i := 0; i < info.NumParts; i++ {
			info.Partitions = append(info.Partitions, PartitionDef{Name: fmt.Sprintf("p%d", i)})
		}
	}
	if err := partitionLayoutError(info.Type, info.ColumnsForm, def.NumPartitions, info.Partitions, def.Partitions); err != nil {
		return nil, err
	}
	return info, nil
}

// RepartitionTable is ALTER TABLE t PARTITION BY ... (def) and ALTER
// TABLE t REMOVE PARTITIONING (def nil): every row moves to the tree the
// new layout routes it to (the table's own tree without partitioning).
// Index entries name rows by key and stay valid.
func (c *Catalog) RepartitionTable(tableName string, def *query.PartitionDef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return err
	}
	if def == nil && table.Partition == nil {
		return fmt.Errorf("Partition management on a not partitioned table is not possible") //nolint:staticcheck // MySQL's message (1505)
	}
	if def != nil {
		for _, fts := range c.ftsIndexes {
			if fts.TableName == table.Name {
				return ErrFullTextPartitioned
			}
		}
	}
	if c.pendingWritesToTableLocked(table.Name) {
		return fmt.Errorf("cannot change the partitions of %s while a transaction has uncommitted writes to it", table.Name)
	}
	var info *PartitionInfo
	if def != nil {
		if err := partitionColumnsError(def, c.tablePartitionTarget(table)); err != nil {
			return err
		}
		if info, err = c.partitionInfoFor(def); err != nil {
			return err
		}
		if len(info.Partitions) == 0 {
			return fmt.Errorf("partitioning of %s defines no partitions", table.Name)
		}
	}
	// The current trees and their rows.
	var oldTrees []string
	if table.Partition != nil {
		for _, p := range table.Partition.Partitions {
			oldTrees = append(oldTrees, table.Name+":"+p.Name)
		}
	} else {
		oldTrees = []string{table.Name}
	}
	probe := &TableDef{Name: table.Name, Columns: table.Columns, PrimaryKey: table.PrimaryKey, Partition: info}
	moved := map[string][][2][]byte{}
	for _, name := range oldTrees {
		tree := c.tableTrees[name]
		if tree == nil {
			continue
		}
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return err
		}
		for iter.HasNext() {
			k, v, err := iter.Next()
			if err != nil {
				iter.Close()
				return err
			}
			target := table.Name
			if info != nil {
				row, err := decodeVersionedRow(v, len(table.Columns))
				if err != nil {
					iter.Close()
					return fmt.Errorf("partitioning %s: failed to decode a row: %w", table.Name, err)
				}
				pv, err := c.partitionValue(probe, row.Data)
				if err != nil {
					iter.Close()
					return err
				}
				if target, err = probe.partitionForValue(pv); err != nil {
					iter.Close()
					return err
				}
			}
			moved[target] = append(moved[target], [2][]byte{append([]byte(nil), k...), append([]byte(nil), v...)})
		}
		iter.Close()
	}
	// New trees, filled before anything is switched.
	newTrees := map[string]btree.TreeStore{}
	if info != nil {
		for i := range info.Partitions {
			tree, err := btree.NewBTree(c.pool)
			if err != nil {
				return fmt.Errorf("failed to create partition tree for %s:%s: %w", table.Name, info.Partitions[i].Name, err)
			}
			info.Partitions[i].RootPageID = tree.RootPageID()
			newTrees[table.Name+":"+info.Partitions[i].Name] = tree
		}
	} else {
		tree, err := btree.NewBTree(c.pool)
		if err != nil {
			return err
		}
		newTrees[table.Name] = tree
	}
	for name, tree := range newTrees {
		for _, kv := range moved[name] {
			if err := tree.Put(kv[0], kv[1]); err != nil {
				return err
			}
		}
	}
	for _, name := range oldTrees {
		delete(c.tableTrees, name)
	}
	if info == nil {
		// The table's own tree is new: the old one may hold keys from
		// before the table was partitioned.
		table.RootPageID = newTrees[table.Name].RootPageID()
	} else if table.Partition == nil {
		// The rows left the table's own tree for the partitions.
		empty, err := btree.NewBTree(c.pool)
		if err != nil {
			return err
		}
		table.RootPageID = empty.RootPageID()
		newTrees[table.Name] = empty
	}
	for name, tree := range newTrees {
		c.tableTrees[name] = tree
	}
	table.Partition = info
	c.noteSchemaChange(table.Name)
	return nil
}
