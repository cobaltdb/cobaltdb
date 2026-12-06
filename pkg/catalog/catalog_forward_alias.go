package catalog

import (
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ForwardReferenceError is MySQL's 1247 (ER_ILLEGAL_REFERENCE, SQLSTATE
// 42S22): a subquery in a SELECT item reads a SELECT alias of the same or a
// later item of an enclosing query.
type ForwardReferenceError struct {
	Name string // the reference as written
}

func (e *ForwardReferenceError) Error() string {
	return fmt.Sprintf("Reference '%s' not supported (forward reference in item list)", e.Name)
}

// checkForwardAliasRefs rejects forward SELECT alias references the way
// MySQL does when it binds a statement, so no row has to be read: WHERE
// 1=0, empty tables, LIMIT 0 and COM_STMT_PREPARE's probe fail too. In both
// MySQL 8.0.46 and 8.4.13, an unqualified name a subquery of item k reads
// (at any depth, in any of its clauses) is 1247 when all of the following
// hold:
//   - no nearer scope has the name (the subquery, or a query between it and
//     this level);
//   - no source of this level has the name (a source column wins, and two
//     sources make it 1052);
//   - the first SELECT alias with that name is item k or a later one (an
//     earlier alias is legal).
//
// Offending references are noted in b, which keeps the one MySQL binds
// first. Every nested query is checked as a level of its own, so in
// (SELECT (SELECT id) AS id) the inner id meets the middle query's own
// alias. It reads definitions only (staticSourceColumns, staticScopeColumns)
// and changes nothing. A level or scope whose sources it cannot resolve is
// skipped, leaving the reference to the runtime.
func (c *Catalog) checkForwardAliasRefs(level *query.SelectStmt, b *bindErrors) {
	first := map[string]int{}
	for i, col := range level.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			lower := toLowerFast(ae.Alias)
			if _, seen := first[lower]; !seen {
				first[lower] = i
			}
		}
	}
	if len(first) > 0 {
		if sources, known := c.staticLevelSources(level); known {
			for k, col := range level.Columns {
				for _, nested := range nestedQueriesOf(col) {
					c.forwardRefsIn(nested, k, first, sources, nil, b)
				}
			}
		}
	}
	for _, exprs := range queryClauseExprs(level) {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				c.checkForwardAliasRefs(nested, b)
			}
		}
	}
}

// forwardRefsIn notes in b the forward references q (nested in item k of a
// level) and the queries inside it make to that level; blocked holds the
// names of the queries between q and the level.
func (c *Catalog) forwardRefsIn(q *query.SelectStmt, k int, first map[string]int, sources, blocked map[string]bool, b *bindErrors) {
	scope, known := c.staticScopeColumns(q)
	if !known {
		return
	}
	clauses := queryClauseExprs(q)
	for _, exprs := range clauses {
		for _, e := range exprs {
			for _, id := range unqualifiedColumnIdents(e) {
				lower := toLowerFast(id.Name)
				if scope[lower] || blocked[lower] || sources[lower] {
					continue
				}
				if i, ok := first[lower]; ok && i >= k {
					b.note(id, &ForwardReferenceError{Name: id.Name})
				}
			}
		}
	}
	inner := make(map[string]bool, len(blocked)+len(scope))
	for n := range blocked {
		inner[n] = true
	}
	for n := range scope {
		inner[n] = true
	}
	for _, exprs := range clauses {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				c.forwardRefsIn(nested, k, first, sources, inner, b)
			}
		}
	}
}

// staticLevelSources is the set of column names q's FROM/JOIN sources have
// (empty without FROM); known is false when a source cannot be resolved
// from definitions.
func (c *Catalog) staticLevelSources(q *query.SelectStmt) (map[string]bool, bool) {
	names := map[string]bool{}
	if q.From == nil {
		return names, true
	}
	refs := []*query.TableRef{q.From}
	for _, j := range q.Joins {
		if j == nil {
			return nil, false
		}
		refs = append(refs, j.Table)
	}
	for _, ref := range refs {
		cols, ok := c.staticSourceColumns(ref)
		if !ok {
			return nil, false
		}
		for _, n := range cols {
			names[toLowerFast(n)] = true
		}
	}
	return names, true
}
