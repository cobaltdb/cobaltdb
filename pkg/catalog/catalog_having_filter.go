package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// havingAsRowFilter handles HAVING in a query that neither groups nor
// aggregates (`SELECT s, CHAR_LENGTH(s) l FROM t HAVING l > 2`). MySQL
// filters the result rows with it; the engine's grouped paths are the only
// ones that read HAVING, so such a query returned every row. The condition,
// with SELECT aliases replaced by their expressions (HAVING prefers the
// select list, as in MySQL), is added to WHERE: without grouping, a row
// passes HAVING exactly when it passes the rewritten condition.
// The statement is returned unchanged when it groups or aggregates, or
// when the condition reads a window function (MySQL evaluates HAVING
// before windows and refuses such a reference).
func havingAsRowFilter(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt.Having == nil || len(stmt.GroupBy) > 0 || stmt.Rollup || exprHasAggregate(stmt.Having) {
		return stmt
	}
	for _, col := range stmt.Columns {
		if exprHasAggregate(col) {
			return stmt
		}
	}
	cond := substituteAliasesIn(stmt.Having, selectAliases(stmt))
	if query.ExprContainsWindow(cond) {
		return stmt
	}
	cp := *stmt
	cp.Having = nil
	if cp.Where == nil {
		cp.Where = cond
	} else {
		cp.Where = &query.BinaryExpr{Left: cp.Where, Operator: query.TokenAnd, Right: cond}
	}
	return &cp
}
