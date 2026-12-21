package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// outerSourceKey marks, in the innerTables map, what is known of an inner
// source a qualified reference names, so that a reference t.c whose inner
// sources named t all lack c reads the outer t.c, as MySQL resolves it
// (https://dev.mysql.com/doc/refman/8.4/en/correlated-subqueries.html: the
// search goes outward until a query whose source t has the column):
//
//	outerSourceKey + "known\x00" + t            a source t with known columns
//	outerSourceKey + "opaque\x00" + t           a source t whose definition
//	                                            does not tell its columns
//	outerSourceKey + "col\x00" + t + "\x00" + c a source t that has c
//
// Nested queries' keys carry outerNestedKey prefixes like the unqualified
// ones; resolveOuterRefsInNestedQuery keeps its parents' keys, so a level
// sees every source named t between it and the outer row.
const outerSourceKey = "\x00source:"

// qualifiedSourceKeys returns the outerSourceKey entries of subquery and
// the queries nested in it for the source names some qualified reference
// in them uses, or nil when none does. It reads definitions only
// (staticSourceColumns). Callers hold c.mu.
func (c *Catalog) qualifiedSourceKeys(subquery *query.SelectStmt) map[string]bool {
	if subquery == nil {
		return nil
	}
	qualifiers := map[string]bool{}
	var collect func(q *query.SelectStmt)
	collect = func(q *query.SelectStmt) {
		for _, exprs := range queryClauseExprs(q) {
			for _, e := range exprs {
				for _, ref := range qualifiedColumnRefs(e) {
					qualifiers[toLowerFast(ref.Table)] = true
				}
				for _, nested := range nestedQueriesOf(e) {
					collect(nested)
				}
			}
		}
		for _, d := range derivedQueriesOf(q) {
			collect(d.q)
		}
	}
	collect(subquery)
	if len(qualifiers) == 0 {
		return nil
	}
	var keys map[string]bool
	var scan func(q *query.SelectStmt, prefix string)
	scan = func(q *query.SelectStmt, prefix string) {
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
			name = toLowerFast(name)
			if name == "" || !qualifiers[name] {
				continue
			}
			if keys == nil {
				keys = map[string]bool{}
			}
			cols, ok := c.staticSourceColumns(ref)
			if !ok {
				keys[prefix+outerSourceKey+"opaque\x00"+name] = true
				continue
			}
			keys[prefix+outerSourceKey+"known\x00"+name] = true
			for _, col := range cols {
				keys[prefix+outerSourceKey+"col\x00"+name+"\x00"+toLowerFast(col)] = true
			}
		}
		for _, exprs := range queryClauseExprs(q) {
			for _, e := range exprs {
				for _, nested := range nestedQueriesOf(e) {
					scan(nested, outerNestedKey+nestedQueryID(nested)+"\x00")
				}
			}
		}
		for _, d := range derivedQueriesOf(q) {
			scan(d.q, outerNestedKey+nestedQueryID(d.q)+"\x00")
		}
	}
	scan(subquery, "")
	return keys
}

// innerSourceLacksColumn reports whether every inner source named table
// (lower-cased) between the reference and the outer row is known to lack
// column: the reference then belongs to the outer row.
func innerSourceLacksColumn(innerTables map[string]bool, table, column string) bool {
	return innerTables[outerSourceKey+"known\x00"+table] &&
		!innerTables[outerSourceKey+"opaque\x00"+table] &&
		!innerTables[outerSourceKey+"col\x00"+table+"\x00"+toLowerFast(column)]
}

// outerQualifiedValue is the outer row's value of table.column matched by
// the column's source table, or nil when no outer column is that one. A
// single source's row carries no source names (sourceTbl is set for joined
// rows only): its column is matched by name only when table is the name
// that source is visible by in the query whose row it is (its alias, else
// its name: pushOuterSource), as `qz.x` over `FROM qa p` or `qa.x` over
// `FROM qa p` name no outer source and stay unknown (MySQL's 1054).
func outerQualifiedValue(e *query.QualifiedIdentifier, outerRow []interface{}, outerColumns []ColumnDef, innerTables map[string]bool) query.Expression {
	named := false
	for i, col := range outerColumns {
		if col.sourceTbl != "" {
			named = true
		}
		if i < len(outerRow) && strings.EqualFold(col.sourceTbl, e.Table) && strings.EqualFold(col.Name, e.Column) {
			return outerValueExpr(&outerColumns[i], outerRow[i])
		}
	}
	if named || !innerTables[outerSourceKey+"visible\x00"+toLowerFast(e.Table)] {
		return nil
	}
	for i, col := range outerColumns {
		if i < len(outerRow) && strings.EqualFold(col.Name, e.Column) {
			return outerValueExpr(&outerColumns[i], outerRow[i])
		}
	}
	return nil
}

// qualifiedOuterKeys is qualifiedSourceKeys plus, when the outer row is a
// single source's, outerSourceKey + "visible\x00" + the name it is visible
// by. Nested queries' resolutions keep it (resolveOuterRefsInNestedQuery
// copies unprefixed keys): their outer row is the same one.
func (c *Catalog) qualifiedOuterKeys(subquery *query.SelectStmt) map[string]bool {
	keys := c.qualifiedSourceKeys(subquery)
	if keys == nil {
		return nil
	}
	if name := c.currentOuterSource(); name != "" {
		keys[outerSourceKey+"visible\x00"+name] = true
	}
	return keys
}

// pushOuterSource records, for the calling goroutine until the returned
// function runs, the name stmt's single FROM source is visible by (its
// alias, else its name), or "" for a statement of several sources or none.
// A SELECT evaluates its rows - and substitutes them into its subqueries -
// inside its own selectLockedInternal call, so the innermost entry names
// the source of the row being substituted.
func (c *Catalog) pushOuterSource(stmt *query.SelectStmt) func() {
	name := ""
	if stmt != nil && stmt.From != nil && len(stmt.Joins) == 0 {
		name = stmt.From.Alias
		if name == "" {
			name = stmt.From.Name
		}
		name = toLowerFast(name)
	}
	gid := goroutineID()
	v, _ := c.outerSources.LoadOrStore(gid, new([]string))
	stack := v.(*[]string)
	*stack = append(*stack, name)
	return func() {
		*stack = (*stack)[:len(*stack)-1]
		if len(*stack) == 0 {
			c.outerSources.Delete(gid)
		}
	}
}

// currentOuterSource is the innermost pushOuterSource name of the calling
// goroutine ("" when none).
func (c *Catalog) currentOuterSource() string {
	v, ok := c.outerSources.Load(goroutineID())
	if !ok {
		return ""
	}
	stack := *v.(*[]string)
	if len(stack) == 0 {
		return ""
	}
	return stack[len(stack)-1]
}
