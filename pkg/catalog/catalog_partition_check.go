package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// maxPartitions is MySQL's MAX_PARTITIONS (1499 past it).
const maxPartitions = 8192

// partitionLayoutError checks a partitioning's definitions as MySQL
// does: the count (1499), VALUES clauses the type does not take (1480),
// RANGE partitions without VALUES LESS THAN and LIST ones without
// VALUES IN (MySQL's 1064), repeated names (1517), RANGE bounds that do
// not increase (1493) or MAXVALUE before the last (1481), and LIST
// values defined twice (1495). parts is the whole layout, specs the
// definitions the statement gave (for ADD PARTITION, the added ones).
func partitionLayoutError(ptype query.PartitionType, columnsForm bool, numParts int, parts []PartitionDef, specs []*query.SinglePartition) error {
	if len(parts) > maxPartitions || numParts > maxPartitions {
		return fmt.Errorf("Too many partitions (including subpartitions) were defined") //nolint:staticcheck // MySQL's message (1499)
	}
	for _, sp := range specs {
		switch {
		case sp.In && ptype != query.PartitionTypeList:
			return fmt.Errorf("Only LIST PARTITIONING can use VALUES IN in partition definition") //nolint:staticcheck // MySQL's message (1480)
		case !sp.In && len(sp.Values) > 0 && ptype != query.PartitionTypeRange:
			return fmt.Errorf("Only RANGE PARTITIONING can use VALUES LESS THAN in partition definition") //nolint:staticcheck // MySQL's message (1480)
		case ptype == query.PartitionTypeRange && len(sp.Values) == 0:
			return fmt.Errorf("Syntax error: RANGE PARTITIONING requires definition of VALUES LESS THAN for each partition") //nolint:staticcheck // MySQL's message (1064)
		case ptype == query.PartitionTypeList && !sp.In:
			return fmt.Errorf("Syntax error: LIST PARTITIONING requires definition of VALUES IN for each partition") //nolint:staticcheck // MySQL's message (1064)
		}
	}
	for i, p := range parts {
		for _, earlier := range parts[:i] {
			if strings.EqualFold(p.Name, earlier.Name) {
				return fmt.Errorf("Duplicate partition name %s", p.Name) //nolint:staticcheck // MySQL's message (1517)
			}
		}
	}
	switch ptype {
	case query.PartitionTypeRange:
		for i := 1; i < len(parts); i++ {
			prev, cur := parts[i-1], parts[i]
			if prev.IsMax {
				return fmt.Errorf("MAXVALUE can only be used in last partition definition") //nolint:staticcheck // MySQL's message (1481)
			}
			// Integer bounds only: RANGE COLUMNS bounds may be tuples, of
			// which only the first value is kept.
			if len(cur.Bounds) > 0 && len(prev.Bounds) > 0 && compareBoundTuples(prev.Bounds, cur.Bounds) >= 0 {
				return fmt.Errorf("VALUES LESS THAN value must be strictly increasing for each partition") //nolint:staticcheck // MySQL's message (1493)
			}
			if !columnsForm && !cur.IsMax && cur.Bound == "" && prev.Bound == "" && cur.MaxValue <= prev.MaxValue {
				return fmt.Errorf("VALUES LESS THAN value must be strictly increasing for each partition") //nolint:staticcheck // MySQL's message (1493)
			}
		}
	case query.PartitionTypeList:
		seen := map[string]bool{}
		for _, p := range parts {
			for _, k := range p.ListKeys {
				if seen[k] {
					return fmt.Errorf("Multiple definition of same constant in list partitioning") //nolint:staticcheck // MySQL's message (1495)
				}
				seen[k] = true
			}
		}
	}
	return nil
}

// partitionTarget is what partitionColumnsError checks a partitioning
// against: the table's columns and its unique keys.
type partitionTarget struct {
	columns []ColumnDef
	primary []string
	uniques [][]string
}

// partitionColumnsError checks the columns a partitioning reads: each
// must exist (1488 for KEY and COLUMNS lists, else 1054 'partition
// function'); in MySQL sessions a column partitioned by value (RANGE,
// LIST, HASH without COLUMNS) must be an integer type (1659), and the
// primary key, then every unique key, must hold every partitioning
// column (1503).
func partitionColumnsError(def *query.PartitionDef, target partitionTarget) error {
	var names []string
	if len(def.ColumnList) > 0 {
		names = append(names, def.ColumnList...)
	} else if def.Column != "" {
		names = append(names, def.Column)
	}
	if def.Expression != nil {
		walkColumnRefs(def.Expression, func(e query.Expression) {
			switch x := e.(type) {
			case *query.Identifier:
				name := x.Name
				if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
					name = name[dot+1:]
				}
				names = append(names, name)
			case *query.QualifiedIdentifier:
				names = append(names, x.Column)
			}
		})
	}
	listed := def.Type == query.PartitionTypeKey || def.Columns
	for _, name := range names {
		col := columnNamed(target.columns, name)
		if col == nil {
			if listed {
				return fmt.Errorf("Field in list of fields for partition function not found in table") //nolint:staticcheck // MySQL's message (1488)
			}
			return fmt.Errorf("Unknown column '%s' in 'partition function'", name) //nolint:staticcheck // MySQL's message (1054)
		}
		if updateSetSequential() && blobPartitionType(col) {
			return errPartitionBlob
		}
		if updateSetSequential() && !listed && def.Expression == nil && !integerPartitionType(col) {
			return fmt.Errorf("Field '%s' is of a not allowed type for this type of partitioning", col.Name) //nolint:staticcheck // MySQL's message (1659)
		}
	}
	if !updateSetSequential() {
		return nil
	}
	if def.Expression != nil {
		if err := partitionExpressionError(def.Expression, target.columns); err != nil {
			return err
		}
	}
	if len(names) == 0 && def.Type == query.PartitionTypeKey {
		names = target.primary // KEY () partitions by the primary key
		if len(names) == 0 && !target.hasNotNullUnique() {
			return fmt.Errorf("Field in list of fields for partition function not found in table") //nolint:staticcheck // MySQL's message (1488)
		}
	}
	if len(target.primary) > 0 && !keyHoldsAll(target.primary, names) {
		return fmt.Errorf("A PRIMARY KEY must include all columns in the table's partitioning function (prefixed columns are not considered).") //nolint:staticcheck // MySQL's message (1503)
	}
	for _, key := range target.uniques {
		if !keyHoldsAll(key, names) {
			return fmt.Errorf("A UNIQUE INDEX must include all columns in the table's partitioning function (prefixed columns are not considered).") //nolint:staticcheck // MySQL's message (1503)
		}
	}
	return nil
}

// hasNotNullUnique reports whether a unique key over NOT NULL columns
// exists, which KEY () uses when there is no primary key.
func (t partitionTarget) hasNotNullUnique() bool {
	for _, key := range t.uniques {
		ok := len(key) > 0
		for _, name := range key {
			if col := columnNamed(t.columns, name); col == nil || !col.NotNull {
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func columnNamed(cols []ColumnDef, name string) *ColumnDef {
	for i := range cols {
		if strings.EqualFold(cols[i].Name, name) {
			return &cols[i]
		}
	}
	return nil
}

func keyHoldsAll(key, names []string) bool {
	for _, name := range names {
		found := false
		for _, k := range key {
			if strings.EqualFold(k, name) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// integerPartitionType reports whether MySQL partitions by a column of
// this type's value: integers, YEAR and BIT (not dates, strings,
// decimals, floats, ENUM or SET).
func integerPartitionType(col *ColumnDef) bool {
	decl := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if decl == "" {
		return col.Type == "INTEGER"
	}
	word := decl
	if i := strings.IndexAny(word, " ("); i >= 0 {
		word = word[:i]
	}
	switch word {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "MIDDLEINT", "INT", "INTEGER", "BIGINT",
		"INT1", "INT2", "INT3", "INT4", "INT8", "BOOL", "BOOLEAN", "SERIAL", "YEAR", "BIT":
		return true
	}
	return false
}

// createTablePartitionTarget is the partitionTarget of a CREATE TABLE.
func createTablePartitionTarget(stmt *query.CreateTableStmt) partitionTarget {
	var t partitionTarget
	for _, col := range stmt.Columns {
		t.columns = append(t.columns, ColumnDef{Name: col.Name, Type: tokenTypeToColumnType(col.Type), SQLType: col.SQLType, NotNull: col.NotNull || col.PrimaryKey})
		if col.PrimaryKey {
			t.primary = append(t.primary, col.Name)
		}
		if col.Unique {
			t.uniques = append(t.uniques, []string{col.Name})
		}
	}
	t.primary = append(t.primary, stmt.PrimaryKey...)
	t.uniques = append(t.uniques, stmt.UniqueConstraints...)
	for _, u := range stmt.NamedUniqueConstraints {
		t.uniques = append(t.uniques, u.Columns)
	}
	return t
}

// tablePartitionTarget is the partitionTarget of an existing table.
func (c *Catalog) tablePartitionTarget(table *TableDef) partitionTarget {
	t := partitionTarget{columns: table.Columns, primary: table.PrimaryKey}
	for _, col := range table.Columns {
		if col.Unique {
			t.uniques = append(t.uniques, []string{col.Name})
		}
	}
	for _, idx := range c.indexes {
		if idx.TableName == table.Name && idx.Unique && !idx.Hidden {
			t.uniques = append(t.uniques, idx.Columns)
		}
	}
	return t
}

// partitionColumnNames are the columns a stored partitioning reads (its
// column, or those its expression names; none for KEY ()).
func partitionColumnNames(info *PartitionInfo) []string {
	if info.Column != "" {
		return []string{info.Column}
	}
	if info.Expr == "" {
		return nil
	}
	expr, err := query.ParseExpression(info.Expr)
	if err != nil {
		return nil
	}
	var names []string
	walkColumnRefs(expr, func(e query.Expression) {
		switch x := e.(type) {
		case *query.Identifier:
			names = append(names, x.Name)
		case *query.QualifiedIdentifier:
			names = append(names, x.Column)
		}
	})
	return names
}
