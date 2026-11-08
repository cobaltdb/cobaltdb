package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Ties of a descending ORDER BY. MySQL serves `WHERE a = ? ORDER BY t DESC
// LIMIT n` with an index on (a, t) by scanning the index backward, so rows
// with equal t come in descending primary key order: the latest row first.
// The engine's sort is stable over rows in key order and returned the
// oldest tied row. Applications rely on the backward order without saying
// it: Matomo looks up a visitor's latest visit with exactly that query, and
// with two visits in the same second attached actions to the older one.
// Without an index for the ORDER BY MySQL sorts (filesort), keeping key
// order for ties, as the engine does.

// indexBackwardTies reports whether stmt is such a query on table: LIMIT,
// every ORDER BY item a DESC column of the table, and an index whose
// last columns are the ORDER BY columns and whose others the WHERE fixes
// with top-level equalities. Callers hold c.mu.
func (c *Catalog) indexBackwardTies(table *TableDef, stmt *query.SelectStmt) bool {
	if table == nil || stmt == nil || stmt.Limit == nil || len(stmt.OrderBy) == 0 || len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 {
		return false
	}
	var order []string
	for _, ob := range stmt.OrderBy {
		if ob == nil || !ob.Desc {
			return false
		}
		var name string
		switch e := ob.Expr.(type) {
		case *query.Identifier:
			name = e.Name
		case *query.QualifiedIdentifier:
			name = e.Column
		default:
			return false
		}
		if table.GetColumnIndex(name) < 0 {
			return false
		}
		order = append(order, name)
	}
	fixed := map[string]bool{}
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		b, ok := e.(*query.BinaryExpr)
		if !ok {
			return
		}
		switch b.Operator {
		case query.TokenAnd:
			walk(b.Left)
			walk(b.Right)
		case query.TokenEq:
			for _, side := range []query.Expression{b.Left, b.Right} {
				switch x := side.(type) {
				case *query.Identifier:
					fixed[strings.ToLower(x.Name)] = true
				case *query.QualifiedIdentifier:
					fixed[strings.ToLower(x.Column)] = true
				}
			}
		}
	}
	walk(stmt.Where)
	// The ORDER BY columns must end the index: trailing index columns
	// would order the ties in MySQL's backward scan (and are not sorted
	// on here).
	matches := func(cols []string) bool {
		if start := len(cols) - len(order); start >= 0 {
			prefixFixed := true
			for _, col := range cols[:start] {
				if !fixed[strings.ToLower(col)] {
					prefixFixed = false
					break
				}
			}
			if !prefixFixed {
				return false
			}
			for i, col := range order {
				if !strings.EqualFold(cols[start+i], col) {
					return false
				}
			}
			return true
		}
		return false
	}
	for _, idx := range c.indexes {
		if idx != nil && !idx.Hidden && strings.EqualFold(idx.TableName, table.Name) && matches(idx.Columns) {
			return true
		}
	}
	return false
}
