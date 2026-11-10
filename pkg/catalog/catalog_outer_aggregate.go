package catalog

import (
	"reflect"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A subquery without FROM whose select item has an aggregate,
// `SELECT (SELECT MAX(id) + 1) FROM t`, aggregates the outer query in
// MySQL: its columns are outer references, so MAX(id) is an aggregate of
// the outer query, and the query returns one row. Evaluated as a
// correlated subquery it ran once per outer row over that row alone
// (one row per table row, each its own id + 1). inlineOuterAggregates
// replaces such a subquery in the select list by its item, which is the
// same value: the subquery has no FROM, WHERE, GROUP BY, HAVING, ORDER BY
// or LIMIT, so it is its item evaluated on the outer row (group).
// An UPDATE's SET keeps the subquery: there MySQL evaluates it per row.

// inlineOuterAggregates returns stmt with such subqueries of its select
// list inlined, or stmt itself when there is none.
func inlineOuterAggregates(stmt *query.SelectStmt) *query.SelectStmt {
	var cols []query.Expression
	for i, col := range stmt.Columns {
		if inlined, changed := inlineOuterAggregateExpr(col); changed {
			if cols == nil {
				cols = append([]query.Expression(nil), stmt.Columns...)
			}
			cols[i] = inlined
		}
	}
	if cols == nil {
		return stmt
	}
	cp := *stmt
	cp.Columns = cols
	return &cp
}

// outerAggregateItem is the select item of a FROM-less single-item
// subquery that aggregates, or nil.
func outerAggregateItem(sub *query.SubqueryExpr) query.Expression {
	q := sub.Query
	if q == nil || q.From != nil || len(q.Joins) > 0 || q.Where != nil || len(q.GroupBy) > 0 ||
		q.Having != nil || len(q.OrderBy) > 0 || q.Limit != nil || q.Offset != nil || q.Distinct ||
		len(q.Columns) != 1 || q.Rollup {
		return nil
	}
	item := q.Columns[0]
	if ae, ok := item.(*query.AliasExpr); ok {
		item = ae.Expr
	}
	if item == nil || query.ExprContainsWindow(item) {
		return nil
	}
	// An aggregate belongs to the query its columns come from: COUNT(*)
	// reads none and aggregates the subquery's own single row (1).
	var aggs []*query.FunctionCall
	collectAggregatesFromExpr(item, &aggs)
	if len(aggs) == 0 {
		return nil
	}
	for _, agg := range aggs {
		if !aggregateReadsColumn(agg) {
			return nil
		}
	}
	return item
}

// aggregateReadsColumn reports whether an aggregate's arguments name a
// column.
func aggregateReadsColumn(agg *query.FunctionCall) bool {
	found := false
	var visit func(v reflect.Value)
	visit = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch v.Interface().(type) {
			case *query.Identifier, *query.QualifiedIdentifier:
				found = true
				return
			}
			visit(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					visit(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				visit(v.Index(i))
			}
		}
	}
	for _, a := range agg.Args {
		visit(reflect.ValueOf(&a).Elem())
	}
	return found
}

func inlineOuterAggregateExpr(e query.Expression) (query.Expression, bool) {
	switch x := e.(type) {
	case *query.SubqueryExpr:
		if item := outerAggregateItem(x); item != nil {
			return query.CloneExpression(item), true
		}
	case *query.AliasExpr:
		if inner, ok := inlineOuterAggregateExpr(x.Expr); ok {
			cp := *x
			cp.Expr = inner
			return &cp, true
		}
	case *query.BinaryExpr:
		l, lok := inlineOuterAggregateExpr(x.Left)
		r, rok := inlineOuterAggregateExpr(x.Right)
		if lok || rok {
			cp := *x
			cp.Left, cp.Right = l, r
			return &cp, true
		}
	case *query.UnaryExpr:
		if inner, ok := inlineOuterAggregateExpr(x.Expr); ok {
			cp := *x
			cp.Expr = inner
			return &cp, true
		}
	case *query.FunctionCall:
		var args []query.Expression
		for i, a := range x.Args {
			if inner, ok := inlineOuterAggregateExpr(a); ok {
				if args == nil {
					args = append([]query.Expression(nil), x.Args...)
				}
				args[i] = inner
			}
		}
		if args != nil {
			cp := *x
			cp.Args = args
			return &cp, true
		}
	}
	return e, false
}
