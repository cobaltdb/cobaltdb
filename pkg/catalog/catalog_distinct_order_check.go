package catalog

import (
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkDistinctOrderBy refuses an ORDER BY of a SELECT DISTINCT that
// reads a column the select list does not hold (MySQL's 3065): DISTINCT
// keeps one row of each select-list value, so the column has no single
// value to sort by. An ORDER BY item may repeat a select expression whole
// or name a select alias; otherwise every column it reads must be a plain
// column item. Aggregates of a grouped query, windows and subqueries are
// not looked into; a query aggregated without GROUP BY (one row) and
// stars pass. Only whole statements are checked (MySQL drops the ORDER
// BY of IN/EXISTS subqueries first, and nested blocks do not know where
// they are), and only in MySQL protocol sessions, like lobKeyPartError:
// the embedded API sorts by such columns as SQLite does.
func (c *Catalog) checkDistinctOrderBy(stmt *query.SelectStmt) error {
	if stmt == nil || !stmt.Distinct || len(stmt.OrderBy) == 0 || stmt.From == nil || !updateSetSequential() {
		return nil
	}
	if len(stmt.GroupBy) == 0 {
		for _, col := range stmt.Columns {
			if groupHasAggregate(col) {
				return nil
			}
		}
	}
	b, err := c.newSourceBlock(stmt, false)
	if err != nil || b == nil {
		return nil
	}
	items := map[string]bool{}
	cols := map[gcCol]bool{}
	for _, col := range stmt.Columns {
		e := col
		if ae, ok := col.(*query.AliasExpr); ok {
			e = ae.Expr
		}
		switch x := e.(type) {
		case *query.StarExpr:
			return nil
		case *query.ColumnRef:
			if x.Column == "*" {
				return nil
			}
		case *query.Identifier:
			if x.Name == "*" {
				return nil
			}
		}
		items[b.canon(e)] = true
		if rc, ok := b.resolve(e); ok {
			cols[rc] = true
		}
	}
	for i, ob := range stmt.OrderBy {
		if ob == nil || ob.Expr == nil {
			continue
		}
		e := ob.Expr
		if id, ok := e.(*query.Identifier); ok && b.aliases[toLowerFast(id.Name)] {
			continue
		}
		if items[b.canon(e)] {
			continue
		}
		if col, bad := distinctOrderViolation(b, e, cols, len(stmt.GroupBy) > 0); bad {
			return fmt.Errorf("Expression #%d of ORDER BY clause is not in SELECT list, references column '%s' which is not in SELECT list; this is incompatible with DISTINCT", i+1, b.columnText(col)) //nolint:staticcheck // MySQL's message (3065)
		}
	}
	return nil
}

// distinctOrderViolation is the first column e reads that is no plain
// column item of the select list.
func distinctOrderViolation(b *gcBlock, e query.Expression, cols map[gcCol]bool, grouped bool) (gcCol, bool) {
	switch x := e.(type) {
	case nil:
		return gcCol{}, false
	case *query.Identifier, *query.QualifiedIdentifier, *query.ColumnRef:
		if col, ok := b.resolve(e); ok && !cols[col] {
			return col, true
		}
		return gcCol{}, false
	case *query.FunctionCall:
		if isAggregateCall(x) && grouped {
			return gcCol{}, false
		}
	case *query.WindowExpr, *query.SubqueryExpr, *query.ExistsExpr:
		return gcCol{}, false
	case *query.InExpr:
		if x.Subquery != nil {
			return distinctOrderViolation(b, x.Expr, cols, grouped)
		}
	}
	for _, child := range groupChildren(e) {
		if col, bad := distinctOrderViolation(b, child, cols, grouped); bad {
			return col, true
		}
	}
	return gcCol{}, false
}
