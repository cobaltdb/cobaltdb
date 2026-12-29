package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's partition selection, t PARTITION (p1, p2): a SELECT, UPDATE or
// DELETE reads only the named partitions' rows and an INSERT refuses rows
// routed elsewhere. The engine turns the clause into a condition that
// routes each row's partitioning value (PartitionSelection) and adds it
// where the table's rows are filtered.

// errUnknownPartition is MySQL's 1735.
func errUnknownPartition(name, table string) error {
	return fmt.Errorf("Unknown partition '%s' in table '%s'", name, table) //nolint:staticcheck // MySQL's message (1735)
}

// errPartitionClauseOnPlainTable is MySQL's 1747.
var errPartitionClauseOnPlainTable = fmt.Errorf("PARTITION () clause on non partitioned table") //nolint:staticcheck // MySQL's message

// errRowNotInPartitionSet is MySQL's 1748.
var errRowNotInPartitionSet = fmt.Errorf("Found a row not matching the given partition set") //nolint:staticcheck // MySQL's message

// PartitionSelection returns a condition true for rows of table stored in
// one of the named partitions, reading its columns qualified by qualifier
// (unqualified when empty). It fails with 1747 for a table without
// partitions and 1735 for a name the table lacks; a missing table returns
// nil (the statement reports it).
func (c *Catalog) PartitionSelection(table, qualifier string, names []string) (query.Expression, error) {
	def, err := c.GetTable(table)
	if err != nil {
		return nil, nil
	}
	selected, err := selectedPartitions(def, names)
	if err != nil {
		return nil, err
	}
	var values []query.Expression
	if cols := def.partitionTupleColumns(); cols != nil {
		for _, col := range cols {
			values = append(values, &query.Identifier{Name: col}) // routed by the tuple
		}
	} else {
		value, err := partitionValueExpr(def)
		if err != nil {
			return nil, err
		}
		values = []query.Expression{value}
	}
	if qualifier != "" {
		cols := make(map[string]query.Expression, len(def.Columns))
		for _, col := range def.Columns {
			cols[strings.ToLower(col.Name)] = &query.QualifiedIdentifier{Table: qualifier, Column: col.Name}
		}
		for i := range values {
			values[i], _ = SubstituteIdentifiers(values[i], cols)
		}
	}
	return &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
		vals := make([]interface{}, len(values))
		for i, e := range values {
			v, err := e.Evaluate(ev)
			if err != nil {
				return nil, err
			}
			vals[i] = v
		}
		var v interface{} = vals
		if len(vals) == 1 {
			v = vals[0]
		}
		name, err := def.partitionForValue(v)
		if err != nil {
			// A row the current partitions do not take is in none of them.
			return false, nil
		}
		return selected[name], nil
	}}, nil
}

// selectedPartitions maps the tree names ("table:partition") of the named
// partitions to true.
func selectedPartitions(def *TableDef, names []string) (map[string]bool, error) {
	if def.Partition == nil || len(def.Partition.Partitions) == 0 {
		return nil, errPartitionClauseOnPlainTable
	}
	selected := make(map[string]bool, len(names))
	for _, n := range names {
		found := false
		for _, p := range def.Partition.Partitions {
			if strings.EqualFold(p.Name, n) {
				selected[def.Name+":"+p.Name] = true
				found = true
				break
			}
		}
		if !found {
			return nil, errUnknownPartition(n, def.Name)
		}
	}
	return selected, nil
}

// partitionValueExpr is the expression a row's partitioning value is
// computed by (partitionValue) when it is no tuple: the partitioning
// expression, the partitioning column, or for KEY () the primary key
// column (the first one of tables partitioned before keyHashVersion).
func partitionValueExpr(def *TableDef) (query.Expression, error) {
	if def.Partition.Expr != "" {
		e, err := query.ParseExpression(def.Partition.Expr)
		if err != nil {
			return nil, fmt.Errorf("partition expression %q: %w", def.Partition.Expr, err)
		}
		return e, nil
	}
	col := def.Partition.Column
	if col == "" && len(def.PrimaryKey) > 0 {
		col = def.PrimaryKey[0]
	}
	if col == "" {
		return nil, fmt.Errorf("partition column not found in table '%s'", def.Name)
	}
	return &query.Identifier{Name: col}, nil
}

// checkInsertPartitions fails with 1748 when an INSERT ... PARTITION (...)
// row is routed to a partition the statement did not name (treeName is the
// row's partition tree).
func checkInsertPartitions(table *TableDef, stmt *query.InsertStmt, treeName string) error {
	if stmt == nil || len(stmt.Partitions) == 0 {
		return nil
	}
	selected, err := selectedPartitions(table, stmt.Partitions)
	if err != nil {
		return err
	}
	if !selected[treeName] {
		return errRowNotInPartitionSet
	}
	return nil
}
