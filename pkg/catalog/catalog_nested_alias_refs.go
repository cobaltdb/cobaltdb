package catalog

import (
	"fmt"
	"reflect"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// GroupFunctionReferenceError is MySQL's 1247 for a subquery in a SELECT
// item reading an earlier item's alias whose expression is an aggregate.
type GroupFunctionReferenceError struct {
	Name string // the reference as written
}

func (e *GroupFunctionReferenceError) Error() string {
	return fmt.Sprintf("Reference '%s' not supported (reference to group function)", e.Name)
}

// WindowAliasError is MySQL's 3594 (ER_WINDOW_INVALID_WINDOW_FUNC_ALIAS):
// HAVING or a nested query reads the alias of a window function item.
type WindowAliasError struct {
	Name string // the alias as written
}

func (e *WindowAliasError) Error() string {
	return fmt.Sprintf("You cannot use the alias '%s' of an expression containing a window function in this context.'", e.Name)
}

// substituteNestedAliasRefs gives a query nested in a SELECT item the
// SELECT aliases of earlier items, and one nested in HAVING or ORDER BY
// every alias, as MySQL resolves them: SELECT x + 1 AS q, (SELECT q) reads
// x + 1. A reference is replaced by a copy of the alias's expression when,
// as for checkForwardAliasRefs, no nearer scope and no source of the
// level has the name; it is left alone (to fail as an unknown column) when
// the expression reads a name a nearer scope has, which the copy would
// then read instead or holds a subquery, or when it stands in an
// aggregate's arguments (MySQL aggregates such a reference in the nested
// query, the copy would aggregate the level). An aggregate alias is 1247
// and a window function's 3594, also read by HAVING. stmt is copied
// only when a reference is replaced. Forward references are
// checkForwardAliasRefs' 1247.
func (c *Catalog) substituteNestedAliasRefs(stmt *query.SelectStmt) (*query.SelectStmt, error) {
	if stmt == nil || !hasSelectAlias(stmt) {
		return stmt, nil
	}
	if err := c.havingWindowAlias(stmt); err != nil {
		return stmt, err
	}
	if !hasNestedQueries(stmt) {
		return stmt, nil
	}
	found, err := c.nestedAliasRefs(stmt)
	if err != nil || len(found) == 0 {
		return stmt, err
	}
	clone, ok := query.CloneStatement(stmt).(*query.SelectStmt)
	if !ok {
		return stmt, nil
	}
	found, err = c.nestedAliasRefs(clone)
	if err != nil || len(found) == 0 {
		return stmt, err
	}
	replaceIdentifiers(clone, found)
	return clone, nil
}

func hasSelectAlias(q *query.SelectStmt) bool {
	for _, col := range q.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			return true
		}
	}
	return false
}

// nestedAliasRefs maps the identifiers of queries nested in level that
// name a SELECT alias of level to the alias's expression.
func (c *Catalog) nestedAliasRefs(level *query.SelectStmt) (map[*query.Identifier]query.Expression, error) {
	type alias struct {
		index int
		expr  query.Expression
	}
	first := map[string]alias{}
	for i, col := range level.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			lower := toLowerFast(ae.Alias)
			if _, seen := first[lower]; !seen {
				first[lower] = alias{i, ae.Expr}
			}
		}
	}
	sources, known := c.staticLevelSources(level)
	if !known {
		return nil, nil
	}
	found := map[*query.Identifier]query.Expression{}
	var firstErr error
	// visit checks q, nested in item k of level (k < 0: HAVING or ORDER
	// BY, where every alias is visible); blocked are the names of the
	// queries between q and level.
	var visit func(q *query.SelectStmt, k int, blocked map[string]bool) bool
	visit = func(q *query.SelectStmt, k int, blocked map[string]bool) bool {
		scope, known := c.staticScopeColumns(q)
		if !known {
			return false
		}
		inner := make(map[string]bool, len(blocked)+len(scope))
		for n := range blocked {
			inner[n] = true
		}
		for n := range scope {
			inner[n] = true
		}
		clauses := queryClauseExprs(q)
		inAggregate := map[*query.Identifier]bool{}
		for _, exprs := range clauses {
			for _, e := range exprs {
				var aggs []*query.FunctionCall
				collectAggregatesFromExpr(e, &aggs)
				for _, agg := range aggs {
					for _, arg := range agg.Args {
						for _, id := range unqualifiedColumnIdents(arg) {
							inAggregate[id] = true
						}
					}
				}
			}
		}
		for _, exprs := range clauses {
			for _, e := range exprs {
				for _, id := range unqualifiedColumnIdents(e) {
					lower := toLowerFast(id.Name)
					if inner[lower] || sources[lower] {
						continue
					}
					a, ok := first[lower]
					if !ok || (k >= 0 && a.index >= k) {
						continue
					}
					if exprHasWindow(a.expr) {
						if firstErr == nil {
							firstErr = &WindowAliasError{Name: id.Name}
						}
						continue
					}
					if exprHasAggregate(a.expr) {
						if firstErr == nil {
							firstErr = &GroupFunctionReferenceError{Name: id.Name}
						}
						continue
					}
					if inAggregate[id] || hasNestedQueryExpr(a.expr) || readsShadowedName(a.expr, inner) {
						continue
					}
					found[id] = a.expr
				}
			}
		}
		for _, exprs := range clauses {
			for _, e := range exprs {
				for _, nested := range nestedQueriesOf(e) {
					if !visit(nested, k, inner) {
						return false
					}
				}
			}
		}
		return true
	}
	for k, col := range level.Columns {
		for _, nested := range nestedQueriesOf(col) {
			visit(nested, k, nil)
		}
	}
	var tail []query.Expression
	if level.Having != nil {
		tail = append(tail, level.Having)
	}
	for _, ob := range level.OrderBy {
		if ob != nil {
			tail = append(tail, ob.Expr)
		}
	}
	for _, e := range tail {
		for _, nested := range nestedQueriesOf(e) {
			visit(nested, -1, nil)
		}
	}
	return found, firstErr
}

// havingWindowAlias is 3594 for a HAVING name (outside nested queries)
// that is the alias of a window function item and no source's column.
func (c *Catalog) havingWindowAlias(q *query.SelectStmt) error {
	if q.Having == nil {
		return nil
	}
	windows := map[string]string{}
	for _, col := range q.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" && exprHasWindow(ae.Expr) {
			windows[toLowerFast(ae.Alias)] = ae.Alias
		}
	}
	if len(windows) == 0 {
		return nil
	}
	sources, known := c.staticLevelSources(q)
	if !known {
		return nil
	}
	for _, id := range unqualifiedColumnIdents(q.Having) {
		lower := toLowerFast(id.Name)
		if _, ok := windows[lower]; ok && !sources[lower] {
			return &WindowAliasError{Name: id.Name}
		}
	}
	return nil
}

func hasNestedQueryExpr(e query.Expression) bool {
	return len(nestedQueriesOf(e)) > 0
}

// readsShadowedName reports whether e reads an unqualified name in names.
func readsShadowedName(e query.Expression, names map[string]bool) bool {
	for _, id := range unqualifiedColumnIdents(e) {
		if names[toLowerFast(id.Name)] {
			return true
		}
	}
	return false
}

// replaceIdentifiers replaces, in place, each expression slot of root
// holding one of found's identifiers by a copy of its expression.
func replaceIdentifiers(root interface{}, found map[*query.Identifier]query.Expression) {
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return
			}
			if id, ok := v.Interface().(*query.Identifier); ok {
				if e, hit := found[id]; hit && v.CanSet() && v.Type() == expressionInterfaceType {
					v.Set(reflect.ValueOf(query.CloneExpression(e)))
				}
				return
			}
			walk(v.Elem())
		case reflect.Pointer:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(root))
}
