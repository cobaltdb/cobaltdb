package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkUnknownQualifiers reports, for a whole statement (not a nested
// select the catalog runs for one), a column reference qualified by a name
// that no source in scope is visible by: MySQL's 1054 ("Unknown column
// 'a.id' in 'where clause'"). A qualified reference is resolved per row,
// and a row of one source carries no source names, so `SELECT * FROM b
// WHERE b.aid = a.id` read b's own id and returned rows, and a derived
// table's outer reference that was never substituted did the same
// silently. The scope rules are MySQL's: a nested (scalar, IN, EXISTS)
// query sees its own sources and those of every query around it; a derived
// table's query does not see the sources of the query whose FROM holds it,
// unless it is LATERAL. A source is visible by its alias, else its name
// (also without a schema). Statements with a source that has no name are
// left to the per-row resolution.
func checkUnknownQualifiers(stmt *query.SelectStmt) error {
	if stmt == nil || !hasQualifiedRefs(stmt) {
		return nil
	}
	return checkQualifiersAt(stmt, nil)
}

// hasQualifiedRefs reports whether q or a query in it has a qualified
// column reference (so the common statements skip the scope maps).
func hasQualifiedRefs(q *query.SelectStmt) bool {
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			for _, r := range qualifiedColumnRefs(e) {
				if r.Table != "" && r.Column != "*" {
					return true
				}
			}
			for _, nested := range nestedQueriesOf(e) {
				if hasQualifiedRefs(nested) {
					return true
				}
			}
		}
	}
	for _, d := range derivedQueriesOf(q) {
		if hasQualifiedRefs(d.q) {
			return true
		}
	}
	return false
}

// checkQualifiersAt checks q's clauses with outer as the names the queries
// around it make visible, then the queries nested in q. A nil error with an
// unnamed source anywhere in q's scope means nothing is claimed.
func checkQualifiersAt(q *query.SelectStmt, outer map[string]bool) error {
	own, ok := sourceQualifiers(q)
	if !ok {
		return nil
	}
	scope := make(map[string]bool, len(outer)+len(own))
	for k := range outer {
		scope[k] = true
	}
	for k := range own {
		scope[k] = true
	}
	for i, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			for _, r := range qualifiedColumnRefs(e) {
				if r.Table == "" || r.Column == "*" || scope[strings.ToLower(r.Table)] {
					continue
				}
				return fmt.Errorf("Unknown column '%s.%s' in '%s'", r.Table, r.Column, outerResolutionClauses[i]) //nolint:staticcheck // MySQL's message (1054)
			}
			for _, nested := range nestedQueriesOf(e) {
				if err := checkQualifiersAt(nested, scope); err != nil {
					return err
				}
			}
		}
	}
	for _, d := range derivedQueriesOf(q) {
		visible := outer
		if d.lateral {
			visible = scope
		}
		if err := checkQualifiersAt(d.q, visible); err != nil {
			return err
		}
	}
	return nil
}

// sourceQualifiers returns the lower-cased names q's FROM and JOIN sources
// are visible by (a parenthesized join's tables included); ok is false
// when a source has none.
func sourceQualifiers(q *query.SelectStmt) (map[string]bool, bool) {
	names := map[string]bool{}
	var add func(ref *query.TableRef) bool
	add = func(ref *query.TableRef) bool {
		if ref == nil {
			return true
		}
		if ref.JoinGroup != nil {
			if !add(ref.JoinGroup.From) {
				return false
			}
			for _, j := range ref.JoinGroup.Joins {
				if j != nil && !add(j.Table) {
					return false
				}
			}
			if ref.Alias != "" {
				names[strings.ToLower(ref.Alias)] = true
			}
			return true
		}
		if ref.Alias != "" {
			names[strings.ToLower(ref.Alias)] = true
			return true
		}
		if ref.Name == "" {
			return false
		}
		lower := strings.ToLower(ref.Name)
		names[lower] = true
		if i := strings.LastIndexByte(lower, '.'); i >= 0 {
			names[lower[i+1:]] = true
		}
		return true
	}
	if !add(q.From) {
		return nil, false
	}
	for _, j := range q.Joins {
		if j != nil && !add(j.Table) {
			return nil, false
		}
	}
	return names, true
}
