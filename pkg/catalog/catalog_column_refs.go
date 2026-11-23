package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkSingleTableColumnRefs reports an unknown column in the WHERE, the
// select list, GROUP BY, HAVING or (qualified names) ORDER BY of a
// single-table SELECT before any row is read, with MySQL's 1054 naming
// the clause. Column names were only resolved per row, so with no row to
// evaluate (an empty table, an index lookup finding nothing, an
// information_schema filter matching no table) `WHERE nope = 1` returned
// no rows and COUNT(nope) returned 0 instead of MySQL's error 1054;
// Atlas's information_schema query then failed later with a misleading
// error. A name qualified by the table (its alias, else its name) must
// be one of its columns: `WHERE t.nope = 1` went unreported too. Joins, derived tables, views and expressions with
// subqueries keep their per-row resolution.
func (c *Catalog) checkSingleTableColumnRefs(stmt *query.SelectStmt) error {
	if stmt == nil || stmt.From == nil || len(stmt.Joins) > 0 {
		return nil
	}
	ref := stmt.From
	if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral {
		return nil
	}
	columns := map[string]bool{}
	if t, ok := c.tables[ref.Name]; ok {
		for _, col := range t.Columns {
			columns[strings.ToLower(col.Name)] = true
		}
	} else if rs, ok := c.lookupCTEResult(ref.Name); ok {
		for _, name := range rs.columns {
			columns[strings.ToLower(name)] = true
		}
	} else {
		return nil // a view, foreign table or anything else
	}
	known := make(map[string]bool, len(columns))
	for name := range columns {
		known[name] = true
	}
	// SELECT aliases are accepted (HAVING-like uses are resolved later).
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok && a.Alias != "" {
			known[strings.ToLower(a.Alias)] = true
		}
	}
	// The names that qualify this table: its alias, else its name (also
	// without a schema: information_schema.tables is tables). Another
	// qualifier may be an outer query's table, which a nested query reads
	// before its outer references are substituted, so only names
	// qualified by this table are checked.
	qualifiers := map[string]bool{}
	if ref.Alias != "" {
		qualifiers[strings.ToLower(ref.Alias)] = true
	} else {
		qualifiers[strings.ToLower(ref.Name)] = true
		if i := strings.LastIndexByte(ref.Name, '.'); i >= 0 {
			qualifiers[strings.ToLower(ref.Name[i+1:])] = true
		}
	}
	unknown := func(name, where string) error {
		return fmt.Errorf("Unknown column '%s' in '%s'", name, where) //nolint:staticcheck // MySQL's message (1054)
	}
	check := func(e query.Expression, where string, bare bool) error {
		if e == nil || hasSubqueriesInExpr(e) {
			return nil
		}
		if bare {
			for _, name := range unqualifiedColumnNames(e) {
				if !strings.HasPrefix(name, "@") && !known[strings.ToLower(name)] {
					return unknown(name, where)
				}
			}
		}
		for _, q := range qualifiedColumnRefs(e) {
			if q.Table == "" || q.Column == "*" {
				continue
			}
			if qualifiers[strings.ToLower(q.Table)] && !columns[strings.ToLower(q.Column)] {
				return unknown(q.Table+"."+q.Column, where)
			}
		}
		return nil
	}
	if err := check(stmt.Where, "where clause", true); err != nil {
		return err
	}
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		if err := check(col, "field list", true); err != nil {
			return err
		}
	}
	for _, g := range stmt.GroupBy {
		if err := check(g, "group statement", true); err != nil {
			return err
		}
	}
	if err := check(stmt.Having, "having clause", true); err != nil {
		return err
	}
	// ORDER BY's bare names may name select items; its resolver reports
	// them. Qualified names are checked here.
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if err := check(ob.Expr, "order clause", false); err != nil {
				return err
			}
		}
	}
	return nil
}
