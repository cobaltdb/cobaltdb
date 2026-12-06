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
// single table's row carries no source names (sourceTbl is set for joined
// rows only); its column is then matched by name, as the substitution of a
// qualifier no inner source has always matched it.
func outerQualifiedValue(e *query.QualifiedIdentifier, outerRow []interface{}, outerColumns []ColumnDef) query.Expression {
	named := false
	for i, col := range outerColumns {
		if col.sourceTbl != "" {
			named = true
		}
		if i < len(outerRow) && strings.EqualFold(col.sourceTbl, e.Table) && strings.EqualFold(col.Name, e.Column) {
			return outerValueExpr(&outerColumns[i], outerRow[i])
		}
	}
	if named {
		return nil
	}
	for i, col := range outerColumns {
		if i < len(outerRow) && strings.EqualFold(col.Name, e.Column) {
			return outerValueExpr(&outerColumns[i], outerRow[i])
		}
	}
	return nil
}
