package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Names inside ORDER BY expressions and select aliases (#63). MySQL 8.4 and
// 8.0 resolve a bare ORDER BY name to the select item of that name first
// (find_order_in_list; https://dev.mysql.com/doc/refman/8.4/en/select.html),
// but a column named inside a larger ORDER BY expression is resolved like
// any other column reference (Item_field::fix_fields): in the FROM sources
// first, and in the select list only when no source has the name
// (resolve_ref_in_select_and_group). So
//
//	SELECT w AS v FROM t ORDER BY v     -- by w (the select item)
//	SELECT w AS v FROM t ORDER BY -v    -- by t.v (the source column)
//	SELECT w AS z FROM t ORDER BY -z    -- by w (no source has z)
//
// resolvePositionalRefs substitutes aliases inside ORDER BY expressions
// with their expressions; orderByExprAliases keeps out of that substitution
// the aliases a source column of the statement is known to have. Grouped,
// aggregating and DISTINCT statements keep every alias: MySQL refuses most
// such statements (1055, 3065), and their ORDER BY paths read the group's
// result columns.

// orderByExprAliases returns the select aliases ORDER BY expressions of
// stmt may read as the aliased expressions: selectAliases less the names
// sourceHas reports as source columns.
func orderByExprAliases(stmt *query.SelectStmt, sourceHas func(string) bool) map[string]query.Expression {
	aliases := selectAliases(stmt)
	if len(aliases) == 0 || sourceHas == nil || !orderByReadsSourceFirst(stmt) {
		return aliases
	}
	var kept map[string]query.Expression
	for name, expr := range aliases {
		if sourceHas(name) {
			continue
		}
		if kept == nil {
			kept = make(map[string]query.Expression, len(aliases))
		}
		kept[name] = expr
	}
	return kept
}

// orderByReadsSourceFirst reports whether stmt's ORDER BY expressions are
// evaluated over source rows: no GROUP BY, HAVING, DISTINCT or aggregate.
func orderByReadsSourceFirst(stmt *query.SelectStmt) bool {
	if len(stmt.GroupBy) > 0 || stmt.Having != nil || stmt.Distinct || stmt.Rollup {
		return false
	}
	var aggs []*query.FunctionCall
	for _, col := range stmt.Columns {
		collectAggregatesFromExpr(col, &aggs)
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			collectAggregatesFromExpr(ob.Expr, &aggs)
		}
	}
	return len(aggs) == 0
}

// sourceColumnNames returns whether a name is known, from the catalog's
// definitions alone (staticSourceColumns), to be a column of one of stmt's
// FROM or JOIN sources. Rows are never evaluated: a source whose columns are not
// known statically (JSON_TABLE, LATERAL, parenthesized join groups,
// select items without a name) contributes no name, so its aliases are
// substituted as before. Returns nil when no name is known.
func (c *Catalog) sourceColumnNames(stmt *query.SelectStmt) func(string) bool {
	if stmt == nil || len(stmt.OrderBy) == 0 {
		return nil
	}
	return c.staticSourceColumnNames(stmt)
}

// staticSourceColumnNames is sourceColumnNames for any statement, with or
// without ORDER BY (grouped window inputs, #64).
func (c *Catalog) staticSourceColumnNames(stmt *query.SelectStmt) func(string) bool {
	if stmt == nil || stmt.From == nil {
		return nil
	}
	names := make(map[string]bool)
	add := func(cols []string) {
		for _, n := range cols {
			names[strings.ToLower(n)] = true
		}
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil && j.Table != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if cols, ok := c.staticSourceColumns(ref); ok {
			add(cols)
		}
	}
	if len(names) == 0 {
		return nil
	}
	return func(name string) bool { return names[strings.ToLower(name)] }
}
