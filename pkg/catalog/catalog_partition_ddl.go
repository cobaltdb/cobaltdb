package catalog

import (
	"fmt"
	"math"
	"sort"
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

// maxValueBound marks MAXVALUE in a RANGE COLUMNS tuple bound.
const maxValueBound = "\x00MAXVALUE"

// partitionTupleKey is the LIST key of a tuple of column values.
func partitionTupleKey(vals []interface{}) string {
	keys := make([]string, len(vals))
	for i, v := range vals {
		keys[i] = partitionValueKey(v)
	}
	return strings.Join(keys, "\x1f")
}

// isMaxBound reports whether a tuple bound's element is MAXVALUE.
func isMaxBound(b interface{}) bool {
	s, ok := b.(string)
	return ok && s == maxValueBound
}

// tupleBelowBound reports whether a row's tuple sorts before a RANGE
// COLUMNS bound: compared element by element, NULL below every value and
// MAXVALUE above every value, as MySQL compares column lists.
func tupleBelowBound(vals, bounds []interface{}) bool {
	for j, b := range bounds {
		if isMaxBound(b) {
			return true
		}
		if j >= len(vals) || vals[j] == nil {
			return true
		}
		switch c := compareValues(vals[j], b); {
		case c < 0:
			return true
		case c > 0:
			return false
		}
	}
	return false
}

// compareBoundTuples orders two RANGE COLUMNS bounds (MAXVALUE highest).
func compareBoundTuples(a, b []interface{}) int {
	for j := 0; j < len(a) && j < len(b); j++ {
		am, bm := isMaxBound(a[j]), isMaxBound(b[j])
		switch {
		case am && bm:
			continue
		case am:
			return 1
		case bm:
			return -1
		}
		if c := compareValues(a[j], b[j]); c != 0 {
			return c
		}
	}
	return 0
}

// linearHashIndex is MySQL's LINEAR HASH partition of a hash value: the
// value masked by the next power of two, then by half of it when that
// names no partition (get_part_id_from_linear_hash).
func linearHashIndex(v int64, parts int) int {
	mask := int64(1)
	for mask < int64(parts) {
		mask <<= 1
	}
	mask--
	id := v & mask
	if id >= int64(parts) {
		id = v & (((mask + 1) >> 1) - 1)
	}
	return int(id)
}

var errColumnListInconsistent = fmt.Errorf("Inconsistency in usage of column lists for partitioning") //nolint:staticcheck // MySQL's message (1064)

// partitionSpecFor converts a partition definition of the layout info:
// a tuple of bounds or values for several COLUMNS columns, else as
// partitionDefFor, after MySQL's checks of the values' count (1064's
// column list inconsistencies, 1657 for RANGE).
func (c *Catalog) partitionSpecFor(info *PartitionInfo, sp *query.SinglePartition, prevMax *int64) (PartitionDef, error) {
	pd, err := c.partitionBoundsFor(info, sp, prevMax)
	pd.Comment, pd.MaxRows, pd.MinRows = sp.Comment, sp.MaxRows, sp.MinRows
	return pd, err
}

// partitionBoundsFor is partitionSpecFor's bounds and LIST values.
func (c *Catalog) partitionBoundsFor(info *PartitionInfo, sp *query.SinglePartition, prevMax *int64) (PartitionDef, error) {
	width := len(info.Columns)
	if sp.In {
		pd := PartitionDef{Name: sp.Name}
		for _, ve := range sp.Values {
			row, isRow := ve.(*query.RowExpr)
			switch {
			case isRow && width <= 1:
				return pd, fmt.Errorf("Row expressions in VALUES IN only allowed for multi-field column partitioning") //nolint:staticcheck // MySQL's message (1064)
			case isRow && len(row.Items) != width, !isRow && width > 1:
				return pd, errColumnListInconsistent
			case !isRow:
				return c.partitionDefFor(sp, prevMax)
			}
			vals := make([]interface{}, len(row.Items))
			for i, item := range row.Items {
				v, err := evaluateExpression(c, nil, nil, item, nil)
				if err != nil {
					return pd, fmt.Errorf("partition %s: %w", sp.Name, err)
				}
				vals[i] = v
			}
			pd.ListKeys = append(pd.ListKeys, partitionTupleKey(vals))
		}
		return pd, nil
	}
	if info.Type != query.PartitionTypeRange || len(sp.Values) <= 1 && width <= 1 {
		return c.partitionDefFor(sp, prevMax)
	}
	if !info.ColumnsForm {
		return PartitionDef{}, fmt.Errorf("Cannot have more than one value for this type of RANGE partitioning") //nolint:staticcheck // MySQL's message (1657)
	}
	if len(sp.Values) != width {
		return PartitionDef{}, errColumnListInconsistent
	}
	pd := PartitionDef{Name: sp.Name, IsMax: true}
	for _, ve := range sp.Values {
		if isMaxValuePartitionBound(ve) {
			pd.Bounds = append(pd.Bounds, maxValueBound)
			continue
		}
		pd.IsMax = false
		v, err := evaluateExpression(c, nil, nil, ve, nil)
		if err != nil {
			return pd, fmt.Errorf("partition %s: %w", sp.Name, err)
		}
		if f, ok := v.(float64); ok && f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			v = int64(f)
		}
		pd.Bounds = append(pd.Bounds, v)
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
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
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
			pd, err := c.partitionSpecFor(info, sp, &prevMax)
			if err != nil {
				return err
			}
			if pd.Bound == "" && !pd.IsMax && pd.MaxValue <= last && len(info.Partitions) > 0 {
				return fmt.Errorf("VALUES LESS THAN value must be strictly increasing for each partition") //nolint:staticcheck // MySQL's message (1493)
			}
			added = append(added, pd)
			continue
		}
		pd, err := c.partitionSpecFor(info, sp, &prevMax)
		if err != nil {
			return err
		}
		added = append(added, pd)
	}
	all := append(append([]PartitionDef(nil), info.Partitions...), added...)
	if err := partitionLayoutError(info.Type, info.ColumnsForm, 0, all, def.Partitions); err != nil {
		return err
	}
	if info.Type == query.PartitionTypeHash || info.Type == query.PartitionTypeKey {
		// A row's HASH/KEY partition depends on the count: every row moves.
		next := *info
		next.Partitions, next.NumParts = all, 0 // named now, as SHOW CREATE TABLE lists them
		return c.repartitionLocked(table, &next)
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

var errTooManyPartitions = fmt.Errorf("Too many partitions (including subpartitions) were defined") //nolint:staticcheck // MySQL's message (1499)

// unknownPartitionName returns the first of names that names no partition
// of info, "" when all do.
func unknownPartitionName(info *PartitionInfo, names []string) string {
	for _, n := range names {
		found := false
		for _, p := range info.Partitions {
			if strings.EqualFold(p.Name, n) {
				found = true
				break
			}
		}
		if !found {
			return n
		}
	}
	return ""
}

// PartitionsUnknown reports for a table's partition maintenance (ALTER
// TABLE ... ANALYZE/CHECK/OPTIMIZE/REPAIR/REBUILD PARTITION) MySQL's
// errors: 1505 for a table without partitions, else whether a name
// (names nil: ALL) names none of its partitions.
func (c *Catalog) PartitionsUnknown(tableName string, names []string) (bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return false, err
	}
	if table.Partition == nil {
		return false, fmt.Errorf("Partition management on a not partitioned table is not possible") //nolint:staticcheck // MySQL's message (1505)
	}
	return unknownPartitionName(table.Partition, names) != "", nil
}

// CoalescePartitions drops the last n partitions of a HASH or KEY table,
// moving every row into the partitions kept (COALESCE PARTITION n).
func (c *Catalog) CoalescePartitions(tableName string, n int) error {
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	info := table.Partition
	switch {
	case info.Type != query.PartitionTypeHash && info.Type != query.PartitionTypeKey:
		return fmt.Errorf("COALESCE PARTITION can only be used on HASH/KEY partitions") //nolint:staticcheck // MySQL's message (1509)
	case n == 0:
		return fmt.Errorf("At least one partition must be coalesced") //nolint:staticcheck // MySQL's message (1515)
	case n >= len(info.Partitions):
		return fmt.Errorf("Cannot remove all partitions, use DROP TABLE instead") //nolint:staticcheck // MySQL's message (1508)
	}
	next := *info
	next.Partitions = append([]PartitionDef(nil), info.Partitions[:len(info.Partitions)-n]...)
	if next.NumParts > 0 {
		next.NumParts = len(next.Partitions)
	}
	return c.repartitionLocked(table, &next)
}

// AddPartitionCount adds n partitions to a HASH or KEY table (ADD
// PARTITION PARTITIONS n), named p<position> as MySQL names them, and
// moves every row.
func (c *Catalog) AddPartitionCount(tableName string, n int) error {
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	info := table.Partition
	switch {
	case info.Type == query.PartitionTypeRange:
		return fmt.Errorf("For RANGE partitions each partition must be defined") //nolint:staticcheck // MySQL's message (1492)
	case info.Type == query.PartitionTypeList:
		return fmt.Errorf("For LIST partitions each partition must be defined") //nolint:staticcheck // MySQL's message (1492)
	case n == 0:
		return fmt.Errorf("At least one partition must be added") //nolint:staticcheck // MySQL's message (1514)
	case len(info.Partitions)+n > maxPartitions:
		return errTooManyPartitions
	}
	next := *info
	next.Partitions = append([]PartitionDef(nil), info.Partitions...)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("p%d", len(next.Partitions))
		if unknownPartitionName(info, []string{name}) == "" {
			return fmt.Errorf("Duplicate partition name %s", name) //nolint:staticcheck // MySQL's message (1517)
		}
		next.Partitions = append(next.Partitions, PartitionDef{Name: name})
	}
	if next.NumParts > 0 {
		next.NumParts = len(next.Partitions)
	}
	return c.repartitionLocked(table, &next)
}

// DropPartitions drops RANGE or LIST partitions and their rows.
func (c *Catalog) DropPartitions(tableName string, names []string) error {
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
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
	if len(names) >= len(info.Partitions) {
		// Counted before the names are looked up, as MySQL does.
		return fmt.Errorf("Cannot remove all partitions, use DROP TABLE instead") //nolint:staticcheck // MySQL's message (1508)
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
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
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
	if unknown := unknownPartitionName(table.Partition, names); unknown != "" {
		return fmt.Errorf("Unknown partition '%s' in table '%s'", unknown, GivenTableName(table.Name)) //nolint:staticcheck // MySQL's message (1735)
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
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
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
		pd, err := c.partitionSpecFor(info, sp, &prevMax)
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
			if len(p.Bounds) > 0 {
				// Column list bounds: each above the one before.
				if i > 0 && len(newParts[i-1].Bounds) > 0 && compareBoundTuples(newParts[i-1].Bounds, p.Bounds) >= 0 {
					return fmt.Errorf("VALUES LESS THAN value must be strictly increasing for each partition") //nolint:staticcheck // MySQL's message (1493)
				}
				continue
			}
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
		Partition: &PartitionInfo{Type: info.Type, Column: info.Column, Expr: info.Expr, ColumnsForm: info.ColumnsForm,
			Columns: info.Columns, Linear: info.Linear, Algorithm: info.Algorithm, KeyHash: info.KeyHash, Partitions: newParts}}
	moved := map[string][][2][]byte{}
	movedAt := map[string]map[string]int{} // the live row wins over a tombstone (repartitionLocked)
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
			at := movedAt[target]
			if at == nil {
				at = map[string]int{}
				movedAt[target] = at
			}
			entry := [2][]byte{append([]byte(nil), k...), append([]byte(nil), v...)}
			if i, seen := at[string(k)]; seen {
				if !storedRowLive(moved[target][i][1], len(table.Columns)) {
					moved[target][i] = entry
				}
				continue
			}
			at[string(k)] = len(moved[target])
			moved[target] = append(moved[target], entry)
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
	info := &PartitionInfo{Type: def.Type, Column: def.Column, ColumnsForm: def.Columns,
		Columns: def.ColumnList, Linear: def.Linear}
	if def.Type == query.PartitionTypeKey {
		info.KeyHash = keyHashVersion
	}
	if def.Algorithm == 1 {
		info.Algorithm = 1
	}
	if def.Expression != nil {
		info.Expr = exprToSQL(def.Expression)
	}
	if def.NumPartitions > 0 {
		if len(def.Partitions) > 0 && len(def.Partitions) != def.NumPartitions {
			return nil, fmt.Errorf("Wrong number of partitions defined, mismatch with previous setting") //nolint:staticcheck // MySQL's message (1064)
		}
		if len(def.Partitions) == 0 {
			info.NumParts = def.NumPartitions // named p0 ..., else as listed
		}
	}
	// RANGE ... LESS THAN: each value is the partition's upper bound.
	prevMax := int64(math.MinInt64)
	for _, sp := range def.Partitions {
		pd, err := c.partitionSpecFor(info, sp, &prevMax)
		if err != nil {
			return nil, err
		}
		info.Partitions = append(info.Partitions, pd)
	}
	// HASH/KEY with PARTITIONS n and no definitions: p0 .. p(n-1).
	if len(info.Partitions) == 0 && def.NumPartitions > 0 {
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
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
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
		if updateSetSequential() && (len(table.ForeignKeys) > 0 || c.tableIsReferencedLocked(table.Name)) {
			return errForeignKeyPartitioned
		}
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
	return c.repartitionLocked(table, info)
}

// repartitionLocked moves every row of table into the partitions of info
// (the table's own tree when info is nil), in new trees.
func (c *Catalog) repartitionLocked(table *TableDef, info *PartitionInfo) error {
	if info != nil && info.Type == query.PartitionTypeKey {
		info.KeyHash = keyHashVersion // every row moves: MySQL's placement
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
	// A row moved between partitions by an UPDATE leaves a tombstone
	// under its key in the old tree: the live row wins, whichever tree is
	// read first (the tombstone written over it lost the row).
	movedAt := map[string]map[string]int{}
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
			at := movedAt[target]
			if at == nil {
				at = map[string]int{}
				movedAt[target] = at
			}
			entry := [2][]byte{append([]byte(nil), k...), append([]byte(nil), v...)}
			if i, seen := at[string(k)]; seen {
				if !storedRowLive(moved[target][i][1], len(table.Columns)) {
					moved[target][i] = entry
				}
				continue
			}
			at[string(k)] = len(moved[target])
			moved[target] = append(moved[target], entry)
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

// ExchangePartition swaps the rows of a partition with those of a table
// of the same definition (ALTER TABLE ... EXCHANGE PARTITION p WITH TABLE
// t): the trees change places and both tables' indexes are rebuilt.
// Unless withoutValidation, each of the table's rows must belong to the
// partition (1737). Like the other partition DDL it is not undone by a
// ROLLBACK.
func (c *Catalog) ExchangePartition(tableName, partition, otherName string, withoutValidation bool) error {
	c.ddlMu.Lock() // changes table trees: not between a long DDL's phases
	defer c.ddlMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer c.beginApply([]string{""})()
	table, err := c.partitionedTableLocked(tableName)
	if err != nil {
		return err
	}
	pi := -1
	for i, p := range table.Partition.Partitions {
		if strings.EqualFold(p.Name, partition) {
			pi = i
		}
	}
	other, err := c.getTableLocked(otherName)
	if err != nil {
		if _, isView := c.views[otherName]; isView {
			return fmt.Errorf("Can't open table") //nolint:staticcheck // MySQL's message (1177)
		}
		return err
	}
	given := GivenTableName(other.Name)
	switch {
	case pi < 0:
		return fmt.Errorf("Unknown partition '%s' in table '%s'", partition, GivenTableName(table.Name)) //nolint:staticcheck // MySQL's message (1735)
	case other.Temporary:
		return fmt.Errorf("Table to exchange with partition is temporary: '%s'", given) //nolint:staticcheck // MySQL's message (1733)
	case other.Partition != nil:
		return fmt.Errorf("Table to exchange with partition is partitioned: '%s'", given) //nolint:staticcheck // MySQL's message (1732)
	case c.foreignKeysTouchLocked(other.Name) || c.foreignKeysTouchLocked(table.Name):
		name := given
		if c.foreignKeysTouchLocked(table.Name) {
			name = GivenTableName(table.Name)
		}
		return fmt.Errorf("Table to exchange with partition has foreign key references: '%s'", name) //nolint:staticcheck // MySQL's message (1740)
	case !c.sameExchangeDefinitionLocked(table, other):
		return fmt.Errorf("Tables have different definitions") //nolint:staticcheck // MySQL's message (1736)
	case c.pendingWritesToTableLocked(other.Name):
		return fmt.Errorf("cannot exchange a partition with %s while a transaction has uncommitted writes to it", other.Name)
	}
	pname := table.Partition.Partitions[pi].Name
	partKey := table.Name + ":" + pname
	partTree, otherTree := c.tableTrees[partKey], c.tableTrees[other.Name]
	if partTree == nil || otherTree == nil {
		return fmt.Errorf("EXCHANGE PARTITION: missing tree of %s or %s", partKey, other.Name)
	}
	if !withoutValidation {
		iter, err := otherTree.Scan(nil, nil)
		if err != nil {
			return err
		}
		for iter.HasNext() {
			_, v, err := iter.Next()
			if err != nil {
				iter.Close()
				return err
			}
			row, err := decodeVersionedRow(v, len(other.Columns))
			if err != nil {
				iter.Close()
				return fmt.Errorf("EXCHANGE PARTITION: failed to decode a row of %s: %w", other.Name, err)
			}
			if row.Version.DeletedAt > 0 {
				continue
			}
			pv, err := c.partitionValue(table, row.Data)
			if err == nil {
				var target string
				target, err = table.partitionForValue(pv)
				if err == nil && target != partKey {
					err = fmt.Errorf("Found a row that does not match the partition") //nolint:staticcheck // MySQL's message (1737)
				}
			}
			if err != nil {
				iter.Close()
				if strings.Contains(err.Error(), "no partition") {
					err = fmt.Errorf("Found a row that does not match the partition") //nolint:staticcheck // MySQL's message (1737)
				}
				return err
			}
		}
		iter.Close()
	}
	if err := c.rekeyExchangedRowsLocked(table, other, partKey, otherTree); err != nil {
		return err
	}
	c.tableTrees[partKey], c.tableTrees[other.Name] = otherTree, partTree
	table.Partition.Partitions[pi].RootPageID = otherTree.RootPageID()
	other.RootPageID = partTree.RootPageID()
	c.noteSchemaChange(table.Name)
	c.noteSchemaChange(other.Name)
	c.resetTupleCounts(table.Name)
	c.resetTupleCounts(other.Name)
	c.raiseAutoIncrementToKeysLocked(table.Name)
	c.raiseAutoIncrementToKeysLocked(other.Name)
	if err := c.rebuildTableIndexesLocked(table.Name); err != nil {
		return err
	}
	return c.rebuildTableIndexesLocked(other.Name)
}

// foreignKeysTouchLocked reports whether a table has foreign keys or is
// referenced by one.
func (c *Catalog) foreignKeysTouchLocked(name string) bool {
	if t := c.tables[name]; t != nil && len(t.ForeignKeys) > 0 {
		return true
	}
	for _, t := range c.tables {
		for _, fk := range t.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, name) {
				return true
			}
		}
	}
	return false
}

// sameExchangeDefinitionLocked compares what EXCHANGE PARTITION requires
// to match: the columns (names ignoring case, declared types,
// nullability, AUTO_INCREMENT, generation, visibility), the primary key
// and the keys. Defaults and comments may differ, as in MySQL.
func (c *Catalog) sameExchangeDefinitionLocked(a, b *TableDef) bool {
	if len(a.Columns) != len(b.Columns) || len(a.PrimaryKey) != len(b.PrimaryKey) {
		return false
	}
	typeOf := func(col ColumnDef) string {
		if col.SQLType != "" {
			return strings.ToLower(col.SQLType)
		}
		return strings.ToLower(col.Type)
	}
	for i := range a.Columns {
		x, y := a.Columns[i], b.Columns[i]
		if !strings.EqualFold(x.Name, y.Name) || typeOf(x) != typeOf(y) || x.NotNull != y.NotNull ||
			x.AutoIncrement != y.AutoIncrement || x.Generated != y.Generated || x.Invisible != y.Invisible ||
			normalizeCollation(x.Collation) != normalizeCollation(y.Collation) {
			return false
		}
	}
	for i := range a.PrimaryKey {
		if !strings.EqualFold(a.PrimaryKey[i], b.PrimaryKey[i]) {
			return false
		}
	}
	keys := func(table string) []string {
		var out []string
		for _, idx := range c.indexes {
			if idx.TableName == table && !idx.Hidden {
				out = append(out, fmt.Sprintf("%t:%s", idx.Unique, strings.ToLower(strings.Join(idx.Columns, ","))))
			}
		}
		sort.Strings(out)
		return out
	}
	return strings.Join(keys(a.Name), ";") == strings.Join(keys(b.Name), ";")
}

// rekeyExchangedRowsLocked gives the rows of a keyless table's EXCHANGE
// PARTITION that come in (incoming, the other table's tree) new row ids
// from the table's counter where another partition already uses theirs:
// a row id names one row across a table's partitions (indexes and the
// reads merging partition trees take it so), and the other table
// numbered its rows by its own counter, so the row came in hidden behind
// the partitioned table's row of that id.
func (c *Catalog) rekeyExchangedRowsLocked(table, other *TableDef, partKey string, incoming btree.TreeStore) error {
	if len(table.PrimaryKey) > 0 {
		return nil
	}
	for i := range table.Columns {
		if table.Columns[i].AutoIncrement {
			return nil // rows keyed by the column's values
		}
	}
	var others []btree.TreeStore
	for _, name := range table.getPartitionTreeNames() {
		if name != partKey {
			if t := c.tableTrees[name]; t != nil {
				others = append(others, t)
			}
		}
	}
	if len(others) == 0 {
		return nil
	}
	type move struct{ key, value []byte }
	var moves []move
	iter, err := incoming.Scan(nil, nil)
	if err != nil {
		return err
	}
	for iter.HasNext() {
		k, v, err := iter.Next()
		if err != nil {
			iter.Close()
			return err
		}
		for _, t := range others {
			if _, err := t.Get(k); err == nil {
				moves = append(moves, move{append([]byte(nil), k...), append([]byte(nil), v...)})
				break
			}
		}
	}
	iter.Close()
	if len(moves) == 0 {
		return nil
	}
	// New ids above every key of both tables.
	c.raiseAutoIncrementToKeysLocked(table.Name)
	c.raiseAutoIncrementToKeysLocked(other.Name)
	if other.AutoIncSeq > table.AutoIncSeq {
		table.AutoIncSeq = other.AutoIncSeq
	}
	for _, m := range moves {
		id, err := nextAutoIncrement(table)
		if err != nil {
			return err
		}
		if err := incoming.Delete(m.key); err != nil {
			return err
		}
		if err := incoming.Put([]byte(formatKey(id)), m.value); err != nil {
			return err
		}
	}
	return nil
}
