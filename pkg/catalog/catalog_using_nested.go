package catalog

import (
	"reflect"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A USING or NATURAL join has one result column per joined name
// (https://dev.mysql.com/doc/refman/8.4/en/join.html): COALESCE(a.c, b.c),
// which is the preserved side's value for LEFT and RIGHT joins.
// normalizeUsingJoins substitutes that merged column for unqualified
// references in the statement's own clauses. A correlated subquery reading
// the name (at any depth) counted both sides' columns at run time and failed
// with 1052. rewriteMergedNamesInSubqueries gives those references the
// merged expression too. The nearest scope rule still applies: a name that
// the subquery, or a query between it and the statement, has (in its
// sources or SELECT aliases) is left alone.

// mergedNamesForSubqueries returns the merged names a nested query may read
// as the merged column. A name qualifies when no source outside the merge has
// it (staticSourceCounts collapses each merge into one source) and it is not
// a SELECT alias of stmt. It returns nil when stmt's sources cannot be
// resolved from definitions, leaving the runtime to decide.
func (c *Catalog) mergedNamesForSubqueries(stmt *query.SelectStmt, merged map[string]query.Expression) map[string]query.Expression {
	counts, _, ok := c.staticSourceCounts(stmt)
	if !ok {
		return nil
	}
	aliases := map[string]bool{}
	for _, col := range stmt.Columns {
		if ae, isAlias := col.(*query.AliasExpr); isAlias && ae.Alias != "" {
			aliases[toLowerFast(ae.Alias)] = true
		}
	}
	var out map[string]query.Expression
	for name, expr := range merged {
		if counts[name] != 1 || aliases[name] {
			continue
		}
		if out == nil {
			out = map[string]query.Expression{}
		}
		out[name] = expr
	}
	return out
}

// rewriteMergedNamesInSubqueries returns stmt with the unqualified
// references to names inside its nested queries (scalar, IN and EXISTS
// subqueries, at any depth) replaced by their merged expression. Clause
// expressions are copied before any change; one without a rewrite keeps its
// original nodes.
func (c *Catalog) rewriteMergedNamesInSubqueries(stmt *query.SelectStmt, names map[string]query.Expression) *query.SelectStmt {
	if len(names) == 0 || !hasNestedQueries(stmt) {
		return stmt
	}
	// qualifiers are the tables the merged expressions read: a nested query
	// declaring one of them as its own source would capture the reference.
	qualifiers := map[string]bool{}
	for _, expr := range names {
		for _, ref := range qualifiedColumnRefs(expr) {
			qualifiers[toLowerFast(ref.Table)] = true
		}
	}
	rewrite := func(e query.Expression) query.Expression {
		if e == nil || len(nestedQueriesOf(e)) == 0 {
			return e
		}
		cp := query.CloneExpression(e)
		changed := false
		for _, nested := range nestedQueriesOf(cp) {
			if c.rewriteMergedNamesIn(nested, names, qualifiers, nil) {
				changed = true
			}
		}
		if !changed {
			return e
		}
		return cp
	}
	out := *stmt
	out.Columns = make([]query.Expression, len(stmt.Columns))
	for i, col := range stmt.Columns {
		out.Columns[i] = rewrite(col)
	}
	out.Where = rewrite(stmt.Where)
	out.Having = rewrite(stmt.Having)
	if len(stmt.GroupBy) > 0 {
		out.GroupBy = make([]query.Expression, len(stmt.GroupBy))
		for i, g := range stmt.GroupBy {
			out.GroupBy[i] = rewrite(g)
		}
	}
	if len(stmt.OrderBy) > 0 {
		out.OrderBy = make([]*query.OrderByExpr, len(stmt.OrderBy))
		for i, ob := range stmt.OrderBy {
			o := *ob
			o.Expr = rewrite(ob.Expr)
			out.OrderBy[i] = &o
		}
	}
	return &out
}

// rewriteMergedNamesIn rewrites, in place, q (a copy owned by the caller)
// and the queries nested in it. blocked holds the names the queries between
// q and the statement have. It reports whether anything changed.
func (c *Catalog) rewriteMergedNamesIn(q *query.SelectStmt, names map[string]query.Expression, qualifiers, blocked map[string]bool) bool {
	scope, known := c.staticScopeColumns(q)
	if !known {
		return false
	}
	// A source of q named like a merged expression's table would capture
	// the qualified reference: leave q and the queries in it alone.
	refs := []*query.TableRef{q.From}
	for _, j := range q.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		if qualifiers[toLowerFast(name)] {
			return false
		}
	}
	inner := make(map[string]bool, len(blocked)+len(scope))
	for k := range blocked {
		inner[k] = true
	}
	for k := range scope {
		inner[k] = true
	}
	visible := map[string]query.Expression{}
	for name, expr := range names {
		if !inner[name] {
			visible[name] = expr
		}
	}
	changed := false
	if len(visible) > 0 {
		for i, col := range q.Columns {
			if id, ok := col.(*query.Identifier); ok {
				if expr, ok := visible[toLowerFast(id.Name)]; ok {
					// Keep the column's name, as the statement's own
					// SELECT list does.
					q.Columns[i] = &query.AliasExpr{Expr: query.CloneExpression(expr), Alias: id.Name}
					changed = true
				}
			}
		}
		v := reflect.ValueOf(q).Elem()
		for _, field := range []string{"Columns", "Where", "Having", "GroupBy", "OrderBy", "Joins"} {
			if rewriteMergedIdentifiers(v.FieldByName(field), visible) {
				changed = true
			}
		}
	}
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				if c.rewriteMergedNamesIn(nested, names, qualifiers, inner) {
					changed = true
				}
			}
		}
	}
	return changed
}

// rewriteMergedIdentifiers replaces, in place, the unqualified identifiers
// named in names by a copy of their merged expression. It does not descend
// into queries (rewriteMergedNamesIn visits them with their own scope) nor
// into join sources.
func rewriteMergedIdentifiers(v reflect.Value, names map[string]query.Expression) bool {
	changed := false
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return false
		}
		if id, ok := v.Interface().(*query.Identifier); ok {
			if expr, found := names[toLowerFast(id.Name)]; found && v.CanSet() {
				v.Set(reflect.ValueOf(query.CloneExpression(expr)))
				return true
			}
			return false
		}
		return rewriteMergedIdentifiers(v.Elem(), names)
	case reflect.Pointer:
		if v.IsNil() {
			return false
		}
		switch v.Interface().(type) {
		case *query.SelectStmt, *query.TableRef:
			return false
		}
		return rewriteMergedIdentifiers(v.Elem(), names)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() && rewriteMergedIdentifiers(v.Field(i), names) {
				changed = true
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if rewriteMergedIdentifiers(v.Index(i), names) {
				changed = true
			}
		}
	}
	return changed
}
