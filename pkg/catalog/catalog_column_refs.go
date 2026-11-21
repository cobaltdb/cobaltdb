package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkSingleTableColumnRefs reports an unknown column in the WHERE or the
// select list of a single-table SELECT before any row is read.
// Column names were only resolved per row, so with no row to evaluate
// (an empty table, an index lookup finding nothing, an information_schema
// filter matching no table) `WHERE nope = 1` returned no rows and
// COUNT(nope) returned 0 instead of MySQL's error 1054; Atlas's
// information_schema query then failed later with a misleading error.
// Only bare names are checked: qualified ones, joins,
// derived tables and anything else keep their per-row resolution.
func (c *Catalog) checkSingleTableColumnRefs(stmt *query.SelectStmt) error {
	if stmt == nil || stmt.From == nil || len(stmt.Joins) > 0 {
		return nil
	}
	ref := stmt.From
	if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral {
		return nil
	}
	known := map[string]bool{}
	if t, ok := c.tables[ref.Name]; ok {
		for _, col := range t.Columns {
			known[strings.ToLower(col.Name)] = true
		}
	} else if rs, ok := c.lookupCTEResult(ref.Name); ok {
		for _, name := range rs.columns {
			known[strings.ToLower(name)] = true
		}
	} else {
		return nil // a view, foreign table or anything else
	}
	// SELECT aliases are accepted (HAVING-like uses are resolved later).
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok && a.Alias != "" {
			known[strings.ToLower(a.Alias)] = true
		}
	}
	check := func(e query.Expression) error {
		for _, name := range unqualifiedColumnNames(e) {
			if strings.HasPrefix(name, "@") {
				continue
			}
			if !known[strings.ToLower(name)] {
				return fmt.Errorf("column not found: %s", name)
			}
		}
		return nil
	}
	if stmt.Where != nil && !hasSubqueriesInExpr(stmt.Where) {
		if err := check(stmt.Where); err != nil {
			return err
		}
	}
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		if col != nil && !hasSubqueriesInExpr(col) {
			if err := check(col); err != nil {
				return err
			}
		}
	}
	// GROUP BY and HAVING name their clause, as MySQL's 1054 does (an
	// unknown name there went unreported without rows to read).
	clause := func(e query.Expression, where string) error {
		if e == nil || hasSubqueriesInExpr(e) {
			return nil
		}
		if err := check(e); err != nil {
			name := strings.TrimPrefix(err.Error(), "column not found: ")
			return fmt.Errorf("Unknown column '%s' in '%s'", name, where) //nolint:staticcheck // MySQL's message (1054)
		}
		return nil
	}
	for _, g := range stmt.GroupBy {
		if err := clause(g, "group statement"); err != nil {
			return err
		}
	}
	return clause(stmt.Having, "having clause")
}
