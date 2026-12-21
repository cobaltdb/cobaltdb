package catalog

import (
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// An aggregate in a nested query whose arguments read only columns of an
// enclosing query is that query's aggregate in MySQL: in
//
//	SELECT (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) FROM a
//
// SUM(a.x) sums a over the outer query's group (here the whole table, one
// row), and the subquery runs once per group with the sum in place. Run as
// a correlated subquery it got SUM(<a row's x>) and failed ("unknown
// function: SUM"), or, as the subquery's own aggregate (SELECT SUM(a.x)
// FROM c), summed the outer row's x once per row of c.
//
// markNestedOuterAggregates marks such aggregates of the queries nested in
// a statement's select list, HAVING and ORDER BY
// (query.FunctionCall.OuterAggregate, with query.SelectStmt.
// OuterAggregates on every query from the statement down to them), on a
// copy. collectAggregatesFromExpr lists marked ones as aggregates of the
// expression holding the subquery, so the grouped paths compute them with
// the statement's other aggregates, and replaceAggregatesInExpr puts their
// values into the subquery before it runs (replaceOuterAggregates). An
// aggregate reads a query's column when the nearest scope with the name is
// that query: a source alias or name for t.c, a source column for c. One
// in WHERE, ON or GROUP BY is MySQL's 1111. ORDER BY is left alone when
// nothing else aggregates the statement (MySQL's 3029).
func (c *Catalog) markNestedOuterAggregates(stmt *query.SelectStmt) (*query.SelectStmt, error) {
	if stmt == nil || stmt.From == nil || !hasNestedAggregate(stmt) {
		return stmt, nil
	}
	outer, ok := c.aggregateScopeOf(stmt, false)
	if !ok {
		return stmt, nil
	}
	cloned, ok := query.CloneStatement(stmt).(*query.SelectStmt)
	if !ok || cloned == nil {
		return stmt, nil
	}
	clauses := queryClauseExprs(cloned)
	marked := false
	var err error
	markClause := func(i int) bool {
		found := false
		for _, e := range clauses[i] {
			for _, nested := range nestedQueriesOf(e) {
				m, merr := c.markOuterAggregatesIn(nested, nil, outer)
				if merr != nil && err == nil {
					err = merr
				}
				found = found || m
			}
		}
		return found
	}
	// field list, having clause; then WHERE, ON and GROUP BY, where an
	// aggregate is refused.
	for _, i := range []int{0, 4} {
		if markClause(i) {
			marked = true
		}
	}
	for _, i := range []int{1, 2, 3} {
		if markClause(i) {
			return nil, errInvalidGroupFunction
		}
	}
	aggregated := marked || len(cloned.GroupBy) > 0 || exprHasAggregate(cloned.Having)
	for _, col := range cloned.Columns {
		if aggregated {
			break
		}
		aggregated = exprHasAggregate(col)
	}
	if aggregated && markClause(5) {
		marked = true
	}
	if err != nil {
		return nil, err
	}
	if !marked {
		return stmt, nil
	}
	return cloned, nil
}

// aggregateScope is what a query's references can name without leaving
// it: its sources' names (t in t.c) and columns.
type aggregateScope struct {
	quals map[string]bool
	cols  map[string]bool
}

// aggregateScopeOf returns q's scope, its SELECT aliases among the
// columns when withAliases. ok is false when a source's names or columns are unknown.
func (c *Catalog) aggregateScopeOf(q *query.SelectStmt, withAliases bool) (aggregateScope, bool) {
	quals, ok := sourceQualifiers(q)
	if !ok {
		return aggregateScope{}, false
	}
	src := q
	if !withAliases {
		cp := *q
		cp.Columns = nil
		src = &cp
	}
	cols, ok := c.queryScopeColumns(src)
	if !ok {
		return aggregateScope{}, false
	}
	return aggregateScope{quals: quals, cols: cols}, true
}

// markOuterAggregatesIn marks the aggregates of q (and of the queries
// nested in it) that read only outer's columns; chain holds the scopes of
// the queries between outer and q. It reports whether it marked any, and
// 1111 for an aggregate of q's own in its WHERE, ON or GROUP BY.
func (c *Catalog) markOuterAggregatesIn(q *query.SelectStmt, chain []aggregateScope, outer aggregateScope) (bool, error) {
	own, ok := c.aggregateScopeOf(q, true)
	if !ok {
		return false, nil
	}
	chain = append(chain[:len(chain):len(chain)], own)
	marked := false
	clauses := queryClauseExprs(q)
	for i, exprs := range clauses {
		for _, e := range exprs {
			var aggs []*query.FunctionCall
			collectAggregatesFromExpr(e, &aggs)
			for _, f := range aggs {
				if f.OuterAggregate {
					continue
				}
				home, ok := aggregateHome(f, chain, outer)
				switch {
				case !ok:
				case home < 0:
					f.OuterAggregate = true
					marked = true
				case home == len(chain)-1 && i >= 1 && i <= 3:
					// Not here: one reading no column goes out to the
					// statement, as MySQL moves it to an outer query
					// (SELECT (SELECT COUNT(*) FROM b WHERE b.y <
					// COUNT(*)) FROM a counts a).
					if len(chain) == 1 && !aggregateReadsColumn(f) {
						f.OuterAggregate = true
						marked = true
						continue
					}
					return false, errInvalidGroupFunction
				}
			}
		}
	}
	for _, exprs := range clauses {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				m, err := c.markOuterAggregatesIn(nested, chain, outer)
				if err != nil {
					return false, err
				}
				marked = marked || m
			}
		}
	}
	if marked {
		q.OuterAggregates = true
	}
	return marked, nil
}

// aggregateHome returns the query f aggregates in: the innermost one any
// column of its arguments belongs to (the index of its scope in chain, or
// -1 for the statement's own, the scope outside chain), as in MySQL. An
// aggregate reading no column (COUNT(*)) is the innermost query's. ok is
// false for a column no scope is known to have, an argument holding a
// query or another aggregate, or a statement source of unknown columns.
func aggregateHome(f *query.FunctionCall, chain []aggregateScope, outer aggregateScope) (int, bool) {
	exprs := append([]query.Expression{f.Filter}, f.Args...)
	for _, ob := range f.OrderBy {
		if ob != nil {
			exprs = append(exprs, ob.Expr)
		}
	}
	home, reads, ok := -1, false, true
	for _, e := range exprs {
		if e == nil {
			continue
		}
		if len(nestedQueriesOf(e)) > 0 || exprHasAggregate(e) || query.ExprContainsWindow(e) {
			return 0, false
		}
		walkColumnRefs(e, func(ref query.Expression) {
			if !ok {
				return
			}
			reads = true
			level := -1
			switch r := ref.(type) {
			case *query.QualifiedIdentifier:
				t := strings.ToLower(r.Table)
				for k := len(chain) - 1; k >= 0; k-- {
					if chain[k].quals[t] {
						level = k
						break
					}
				}
				if level < 0 && !outer.quals[t] {
					ok = false
				}
			case *query.Identifier:
				name := strings.ToLower(r.Name)
				if strings.Contains(name, ".") {
					ok = false
					return
				}
				for k := len(chain) - 1; k >= 0; k-- {
					if chain[k].cols[name] {
						level = k
						break
					}
				}
				if level < 0 && !outer.cols[name] {
					ok = false
				}
			default:
				ok = false
			}
			if level > home {
				home = level
			}
		})
		if !ok {
			return 0, false
		}
	}
	if !reads {
		return len(chain) - 1, true
	}
	return home, true
}

// hasNestedAggregate reports whether a query nested in stmt's clauses (at
// any depth) has an aggregate reading a column, or any in its WHERE, ON or
// GROUP BY, so most statements skip the copy and the scope maps.
func hasNestedAggregate(stmt *query.SelectStmt) bool {
	var inQuery func(q *query.SelectStmt) bool
	inQuery = func(q *query.SelectStmt) bool {
		for i, exprs := range queryClauseExprs(q) {
			for _, e := range exprs {
				var aggs []*query.FunctionCall
				collectAggregatesFromExpr(e, &aggs)
				for _, f := range aggs {
					if (i >= 1 && i <= 3) || aggregateReadsColumn(f) {
						return true
					}
				}
				for _, nested := range nestedQueriesOf(e) {
					if inQuery(nested) {
						return true
					}
				}
			}
		}
		return false
	}
	for _, exprs := range queryClauseExprs(stmt) {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				if inQuery(nested) {
					return true
				}
			}
		}
	}
	return false
}

// collectOuterAggregates appends the marked aggregates of q and of the
// marked queries nested in it.
func collectOuterAggregates(q *query.SelectStmt, result *[]*query.FunctionCall) {
	if q == nil || !q.OuterAggregates {
		return
	}
	var visit func(v reflect.Value)
	visit = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.FunctionCall:
				if x.OuterAggregate {
					*result = append(*result, x)
					return
				}
			case *query.SelectStmt:
				if !x.OuterAggregates {
					return
				}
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
	visit(reflect.ValueOf(q).Elem())
}

// replaceOuterAggregates returns q with the marked aggregates aggResults
// holds replaced by their values, copying only what changes (q itself
// when nothing does).
func replaceOuterAggregates(q *query.SelectStmt, aggResults map[*query.FunctionCall]interface{}) *query.SelectStmt {
	if len(aggResults) == 0 {
		return q
	}
	return replaceOuterAggregatesWith(q, func(f *query.FunctionCall) query.Expression {
		if val, ok := aggResults[f]; ok {
			return aggregateLiteral(f, val)
		}
		return nil
	})
}

// replaceOuterAggregatesWith returns q with each marked aggregate replaced
// by what with gives for it (nil: kept), copying only what changes.
func replaceOuterAggregatesWith(q *query.SelectStmt, with func(*query.FunctionCall) query.Expression) *query.SelectStmt {
	if q == nil || !q.OuterAggregates {
		return q
	}
	if v, changed := replaceMarkedValue(reflect.ValueOf(q), with); changed {
		return v.Interface().(*query.SelectStmt)
	}
	return q
}

func replaceMarkedValue(v reflect.Value, with func(*query.FunctionCall) query.Expression) (reflect.Value, bool) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v, false
		}
		if f, ok := v.Interface().(*query.FunctionCall); ok && f.OuterAggregate {
			if v.Type() == expressionInterfaceType {
				if e := with(f); e != nil {
					out := reflect.New(v.Type()).Elem()
					out.Set(reflect.ValueOf(e))
					return out, true
				}
			}
			return v, false
		}
		inner, changed := replaceMarkedValue(v.Elem(), with)
		if !changed {
			return v, false
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(inner)
		return out, true
	case reflect.Pointer:
		if v.IsNil() || v.Elem().Kind() != reflect.Struct {
			return v, false
		}
		if s, ok := v.Interface().(*query.SelectStmt); ok && !s.OuterAggregates {
			return v, false
		}
		inner, changed := replaceMarkedValue(v.Elem(), with)
		if !changed {
			return v, false
		}
		out := reflect.New(v.Elem().Type())
		out.Elem().Set(inner)
		return out, true
	case reflect.Struct:
		var out reflect.Value
		for i := 0; i < v.NumField(); i++ {
			if !v.Type().Field(i).IsExported() {
				continue
			}
			field, changed := replaceMarkedValue(v.Field(i), with)
			if !changed {
				continue
			}
			if !out.IsValid() {
				out = reflect.New(v.Type()).Elem()
				out.Set(v)
			}
			out.Field(i).Set(field)
		}
		if out.IsValid() {
			return out, true
		}
	case reflect.Slice:
		var out reflect.Value
		for i := 0; i < v.Len(); i++ {
			item, changed := replaceMarkedValue(v.Index(i), with)
			if !changed {
				continue
			}
			if !out.IsValid() {
				out = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
				reflect.Copy(out, v)
			}
			out.Index(i).Set(item)
		}
		if out.IsValid() {
			return out, true
		}
	}
	return v, false
}

// resolveOuterAggregatesIn is resolveAggregateInExpr for the marked
// aggregates of q: each is matched to its (hidden) result column of the
// grouped row.
func resolveOuterAggregatesIn(q *query.SelectStmt, selectCols []selectColInfo, row []interface{}) *query.SelectStmt {
	return replaceOuterAggregatesWith(q, func(f *query.FunctionCall) query.Expression {
		if e := resolveAggregateInExpr(f, selectCols, row); e != query.Expression(f) {
			return e
		}
		return nil
	})
}

// emptyGroupNullItem reports a select item that is a scalar subquery
// holding aggregates of the statement: over no rows (an aggregate query
// without GROUP BY) MySQL returns NULL for it rather than running it
// (Item_singlerow_subselect::no_rows_in_result), while an expression
// around it, EXISTS and IN run it.
func emptyGroupNullItem(expr query.Expression) bool {
	if a, ok := expr.(*query.AliasExpr); ok {
		expr = a.Expr
	}
	sub, ok := expr.(*query.SubqueryExpr)
	return ok && sub.Query != nil && sub.Query.OuterAggregates
}
