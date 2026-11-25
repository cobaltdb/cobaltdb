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

// checkJoinColumnRefs reports a qualified column of a join that its table
// lacks (`JOIN (SELECT b FROM t) d ON d.id = ...`, `ORDER BY t2.nope`),
// with MySQL's 1054 naming the clause. Such names were resolved per row:
// an unknown d.id read another table's id, so the join returned rows, and
// an unknown ORDER BY column was ignored. Qualifiers whose columns are
// not known here (views, outer references, derived tables with computed
// columns) are left to the per-row resolution.
func (c *Catalog) checkJoinColumnRefs(stmt *query.SelectStmt) error {
	if stmt == nil || stmt.From == nil || len(stmt.Joins) == 0 {
		return nil
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j == nil || j.Table == nil {
			return nil
		}
		refs = append(refs, j.Table)
	}
	tables := map[string]map[string]bool{}
	for _, ref := range refs {
		if ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral {
			return nil // rewritten later (expandJoinGroups, expandJSONTables)
		}
		cols := c.joinRefColumns(ref)
		if cols == nil {
			continue
		}
		name := ref.Alias
		if name == "" {
			if ref.Subquery != nil || ref.SubqueryStmt != nil {
				continue
			}
			name = ref.Name
		}
		tables[strings.ToLower(name)] = cols
	}
	if len(tables) == 0 {
		return nil
	}
	check := func(e query.Expression, where string) error {
		if e == nil || hasSubqueriesInExpr(e) {
			return nil
		}
		for _, q := range qualifiedColumnRefs(e) {
			if q.Table == "" || q.Column == "*" {
				continue
			}
			if cols, ok := tables[strings.ToLower(q.Table)]; ok && !cols[strings.ToLower(q.Column)] {
				return fmt.Errorf("Unknown column '%s.%s' in '%s'", q.Table, q.Column, where) //nolint:staticcheck // MySQL's message (1054)
			}
		}
		return nil
	}
	for _, j := range stmt.Joins {
		if err := check(j.Condition, "on clause"); err != nil {
			return err
		}
	}
	if err := check(stmt.Where, "where clause"); err != nil {
		return err
	}
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		if err := check(col, "field list"); err != nil {
			return err
		}
	}
	for _, g := range stmt.GroupBy {
		if err := check(g, "group statement"); err != nil {
			return err
		}
	}
	if err := check(stmt.Having, "having clause"); err != nil {
		return err
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if err := check(ob.Expr, "order clause"); err != nil {
				return err
			}
		}
	}
	return nil
}

// joinRefColumns is the lower-cased column set of a FROM/JOIN table when
// it is known before reading: a base table, or a derived table whose
// select items are all named (aliases or columns).
func (c *Catalog) joinRefColumns(ref *query.TableRef) map[string]bool {
	cols := map[string]bool{}
	switch {
	case ref.Subquery != nil:
		if ref.SubqueryStmt != nil {
			return nil
		}
		for _, item := range ref.Subquery.Columns {
			switch x := item.(type) {
			case *query.AliasExpr:
				if x.Alias == "" {
					return nil
				}
				cols[strings.ToLower(x.Alias)] = true
			case *query.Identifier:
				if strings.Contains(x.Name, ".") || x.Name == "*" {
					return nil
				}
				cols[strings.ToLower(x.Name)] = true
			case *query.QualifiedIdentifier:
				if x.Column == "*" {
					return nil
				}
				cols[strings.ToLower(x.Column)] = true
			default:
				return nil
			}
		}
	case ref.SubqueryStmt != nil:
		return nil
	default:
		if _, ok := c.lookupCTEResult(ref.Name); ok {
			return nil // a CTE or registered result set shadows a table
		}
		t, ok := c.tables[ref.Name]
		if !ok {
			return nil
		}
		for _, col := range t.Columns {
			cols[strings.ToLower(col.Name)] = true
		}
	}
	return cols
}

// checkOrdinalRefs reports ORDER BY n or GROUP BY n past the select list
// (MySQL's 1054 "Unknown column 'n' in 'order clause'"); aggregate
// queries, views and derived tables accepted them and sorted by nothing.
// A select list with a star is left to the resolvers, which know its
// width.
func checkOrdinalRefs(stmt *query.SelectStmt) error {
	if stmt == nil || len(stmt.OrderBy)+len(stmt.GroupBy) == 0 {
		return nil
	}
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		switch x := col.(type) {
		case *query.StarExpr:
			return nil
		case *query.Identifier:
			if x.Name == "*" || strings.HasSuffix(x.Name, ".*") {
				return nil
			}
		case *query.QualifiedIdentifier:
			if x.Column == "*" {
				return nil
			}
		}
	}
	ordinal := func(e query.Expression) (int, bool) {
		nl, ok := e.(*query.NumberLiteral)
		if !ok || nl.Raw == "" || strings.Trim(nl.Raw, "0123456789") != "" {
			return 0, false
		}
		return ordinalLiteral(e)
	}
	n := len(stmt.Columns)
	for _, g := range stmt.GroupBy {
		if k, ok := ordinal(g); ok && (k < 1 || k > n) {
			return fmt.Errorf("Unknown column '%d' in 'group statement'", k) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob == nil {
			continue
		}
		if k, ok := ordinal(ob.Expr); ok && (k < 1 || k > n) {
			return fmt.Errorf("Unknown column '%d' in 'order clause'", k) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	return nil
}
