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
	return checkSourceColumnRefs(stmt, ref, columns)
}

// checkSourceColumnRefs is checkSingleTableColumnRefs over a source with
// the given columns (lower case): also a view or derived table evaluated
// as a result, whose columns applyOuterQuery knows.
func checkSourceColumnRefs(stmt *query.SelectStmt, ref *query.TableRef, columns map[string]bool) error {
	known := make(map[string]bool, len(columns))
	for name := range columns {
		known[name] = true
	}
	// SELECT aliases name result columns in GROUP BY and HAVING (resolved
	// later), not in WHERE or the select list, where MySQL reports them
	// (1054: `SELECT x AS q FROM t WHERE q > 1`).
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
			names := known
			if where == "where clause" || where == "field list" {
				names = columns
			}
			for _, name := range unqualifiedColumnNames(e) {
				if !strings.HasPrefix(name, "@") && !names[strings.ToLower(name)] {
					if where == "field list" {
						if clause := windowClauseNaming(e, name); clause != "" {
							return unknown(name, clause) // SELECT v AS q, RANK() OVER (ORDER BY q)
						}
					}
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
	// ORDER BY's bare names may name select items (their aliases are
	// known); others are the source's columns or MySQL's 1054 of the
	// order clause (the resolver added them to the field list).
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if err := check(ob.Expr, "order clause", true); err != nil {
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
	ordered := make([]map[string]bool, len(refs)) // nil: columns not known
	for i, ref := range refs {
		if ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral {
			return nil // rewritten later (expandJoinGroups, expandJSONTables)
		}
		cols := c.joinRefColumns(ref)
		if cols == nil {
			continue
		}
		ordered[i] = cols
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
	// all: every source's columns, when each is known; a bare name none
	// has is 1054 in the ON, WHERE and select list (MySQL's 'where
	// clause', not the 'field list' the row evaluation reported).
	var all map[string]bool
	for _, cols := range ordered {
		if cols == nil {
			all = nil
			break
		}
		if all == nil {
			all = map[string]bool{}
		}
		for name := range cols {
			all[name] = true
		}
	}
	check := func(e query.Expression, where string) error {
		if e == nil || hasSubqueriesInExpr(e) {
			return nil
		}
		if all != nil && (where == "on clause" || where == "where clause" || where == "field list") {
			for _, name := range unqualifiedColumnNames(e) {
				if !strings.HasPrefix(name, "@") && !all[strings.ToLower(name)] {
					if where == "field list" {
						if clause := windowClauseNaming(e, name); clause != "" {
							return fmt.Errorf("Unknown column '%s' in '%s'", name, clause) //nolint:staticcheck // MySQL's message (1054)
						}
					}
					return fmt.Errorf("Unknown column '%s' in '%s'", name, where) //nolint:staticcheck // MySQL's message (1054)
				}
			}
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
	// A USING column must be a column of the joined table and of the
	// tables before it: MySQL binds it with the FROM clause.
	for i, j := range stmt.Joins {
		for _, u := range j.Using {
			if usingColumnMissing(ordered[:i+1], ordered[i+1], u) {
				return fmt.Errorf("Unknown column '%s' in 'from clause'", u) //nolint:staticcheck // MySQL's message (1054)
			}
		}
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
	switch {
	case ref.SubqueryStmt != nil:
		// (SELECT a ... UNION ...) x: the first branch names the columns.
		if first := firstSetOpSelect(ref.SubqueryStmt); first != nil {
			return namedSelectColumns(first)
		}
		return nil
	case ref.Subquery != nil:
		return namedSelectColumns(ref.Subquery)
	default:
		if _, ok := c.lookupCTEResult(ref.Name); ok {
			return nil // a CTE or registered result set shadows a table
		}
		if v, ok := c.viewNamed(ref.Name); ok {
			return namedSelectColumns(v) // a view: its named columns
		}
		t, ok := c.tables[ref.Name]
		if !ok {
			return nil
		}
		cols := map[string]bool{}
		for _, col := range t.Columns {
			cols[strings.ToLower(col.Name)] = true
		}
		return cols
	}
}

// namedSelectColumns is the lower-cased column set of a query whose
// select items are all named (aliases or columns), else nil.
func namedSelectColumns(sel *query.SelectStmt) map[string]bool {
	if inner := starOverDerived(sel); inner != nil {
		// SELECT * FROM (set operation): a view over UNION is stored so;
		// its columns are the first branch's.
		return namedSelectColumns(inner)
	}
	cols := map[string]bool{}
	for _, item := range sel.Columns {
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
	return cols
}

// checkOrdinalRefs reports ORDER BY n or GROUP BY n past the select list
// (MySQL's 1054 "Unknown column 'n' in 'order clause'"); aggregate
// queries, views and derived tables accepted them and sorted by nothing.
// A select list with a star is left to the resolvers, which know its
// width.
func checkOrdinalRefs(stmt *query.SelectStmt) error {
	return checkOrdinalRefsOver(stmt, -1)
}

// checkOrdinalRefsOver is checkOrdinalRefs for a query over one result of
// sourceWidth columns (a view or derived table: each star in the select
// list stands for all of them); a negative width gives up on stars, as
// for queries over tables.
func checkOrdinalRefsOver(stmt *query.SelectStmt, sourceWidth int) error {
	if stmt == nil || len(stmt.OrderBy)+len(stmt.GroupBy) == 0 {
		return nil
	}
	n := 0
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		star := false
		switch x := col.(type) {
		case *query.StarExpr:
			star = true
		case *query.Identifier:
			star = x.Name == "*" || strings.HasSuffix(x.Name, ".*")
		case *query.QualifiedIdentifier:
			star = x.Column == "*"
		}
		if !star {
			n++
			continue
		}
		if sourceWidth < 0 || len(stmt.Joins) > 0 {
			return nil
		}
		n += sourceWidth
	}
	ordinal := query.OrdinalPosition
	for _, g := range stmt.GroupBy {
		if k, ok := ordinal(g); ok && (k < 1 || k > n) {
			return fmt.Errorf("Unknown column '%s' in 'group statement'", query.OrdinalName(g)) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob == nil {
			continue
		}
		if k, ok := ordinal(ob.Expr); ok && (k < 1 || k > n) {
			return fmt.Errorf("Unknown column '%s' in 'order clause'", query.OrdinalName(ob.Expr)) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	return nil
}

// starOverDerived is the query a `SELECT * FROM (query) alias` reads (the
// first SELECT of a set operation), else nil.
func starOverDerived(sel *query.SelectStmt) *query.SelectStmt {
	if sel == nil || len(sel.Columns) != 1 || sel.From == nil || len(sel.Joins) > 0 {
		return nil
	}
	if star, ok := sel.Columns[0].(*query.StarExpr); !ok || star.Table != "" {
		return nil
	}
	if sel.From.Subquery != nil {
		return sel.From.Subquery
	}
	return firstSetOpSelect(sel.From.SubqueryStmt)
}

// firstSetOpSelect is the first SELECT of a set operation (or the
// statement itself when it is a SELECT), else nil.
func firstSetOpSelect(stmt query.Statement) *query.SelectStmt {
	for depth := 0; stmt != nil && depth < 64; depth++ {
		switch x := stmt.(type) {
		case *query.SelectStmt:
			return x
		case *query.UnionStmt:
			stmt = x.Left
		default:
			return nil
		}
	}
	return nil
}

// usingColumnMissing reports whether the USING column u is certainly not
// a column of the joined table (right) or of any table before it (left);
// a source whose columns are not known (nil) decides nothing.
func usingColumnMissing(left []map[string]bool, right map[string]bool, u string) bool {
	lower := strings.ToLower(u)
	if right != nil && !right[lower] {
		return true
	}
	for _, cols := range left {
		if cols == nil || cols[lower] {
			return false
		}
	}
	return true
}

// windowClauseNaming is the clause MySQL names for an unknown column of a
// select item that only a window's PARTITION BY ('window partition by')
// or ORDER BY ('window order by') reads; "" when it is read elsewhere.
func windowClauseNaming(e query.Expression, name string) string {
	lower := strings.ToLower(name)
	reads := func(x query.Expression) bool {
		for _, n := range unqualifiedColumnNames(x) {
			if strings.ToLower(n) == lower {
				return true
			}
		}
		return false
	}
	switch x := e.(type) {
	case *query.WindowExpr:
		for _, a := range x.Args {
			if reads(a) {
				return ""
			}
		}
		for _, p := range x.PartitionBy {
			if reads(p) {
				return "window partition by"
			}
		}
		for _, ob := range x.OrderBy {
			if ob != nil && reads(ob.Expr) {
				return "window order by"
			}
		}
	case *query.BinaryExpr:
		if c := windowClauseNaming(x.Left, name); c != "" && !reads(x.Right) {
			return c
		}
		if c := windowClauseNaming(x.Right, name); c != "" && !reads(x.Left) {
			return c
		}
	case *query.UnaryExpr:
		return windowClauseNaming(x.Expr, name)
	case *query.CastExpr:
		return windowClauseNaming(x.Expr, name)
	}
	return ""
}
