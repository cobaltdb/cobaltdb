package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A USING or NATURAL join gives its joined names one result column
// (https://dev.mysql.com/doc/refman/8.4/en/join.html), but a source outside
// the merge with the same column (an ON join, a comma operand) is a second
// candidate, so MySQL refuses an unqualified reference to the name with
// 1052 when the statement is prepared. normalizeUsingJoins substituted the
// merged column regardless and the statement returned rows.
// checkMergedNameAmbiguity finds such references from definitions alone
// (staticSourceMerges), before any row is read, in the statement's own
// clauses; nested queries are checkOuterAmbiguityAt's.
//
// Visibility follows MySQL 8.4 and 8.0: the field list, WHERE and ON never
// see SELECT aliases; a bare GROUP BY or ORDER BY item naming a select item
// (an alias, or a column of that name) is that item; HAVING reads select
// items outside aggregate arguments, so only references inside aggregates
// are checked there (an unknown HAVING name is the runtime's). Window
// specifications are left to the runtime (MySQL names them "window
// partition by"/"window order by"). An ON condition sees only the sources
// joined so far.
func (c *Catalog) checkMergedNameAmbiguity(stmt *query.SelectStmt, b *bindErrors) {
	counts, joined, ok := c.staticSourceMerges(stmt)
	if !ok {
		return
	}
	ambiguous := func(counts map[string]int, joined map[string]bool, name string) bool {
		lower := toLowerFast(name)
		return joined[lower] && counts[lower] >= 2
	}
	skip := map[*query.Identifier]bool{}
	for _, exprs := range queryClauseExprs(stmt) {
		for _, e := range exprs {
			var windows []*query.WindowExpr
			query.CollectWindowExprs(e, &windows)
			for _, w := range windows {
				for _, p := range w.PartitionBy {
					for _, id := range unqualifiedColumnIdents(p) {
						skip[id] = true
					}
				}
				for _, ob := range w.OrderBy {
					if ob != nil {
						for _, id := range unqualifiedColumnIdents(ob.Expr) {
							skip[id] = true
						}
					}
				}
			}
		}
	}
	report := func(e query.Expression, clause string, counts map[string]int, joined map[string]bool) {
		for _, id := range unqualifiedColumnIdents(e) {
			if !skip[id] && ambiguous(counts, joined, id.Name) {
				b.note(id, fmt.Errorf("ambiguous column name: %s in %s", id.Name, clause))
			}
		}
	}
	for _, e := range stmt.Columns {
		report(e, "field list", counts, joined)
	}
	report(stmt.Where, "where clause", counts, joined)
	for k, j := range stmt.Joins {
		if j == nil || j.Condition == nil {
			continue
		}
		prefix := *stmt // shallow copy: the statement is not changed
		prefix.Joins = stmt.Joins[:k+1]
		if pc, pj, ok := c.staticSourceMerges(&prefix); ok {
			report(j.Condition, "on clause", pc, pj)
		}
	}
	items := selectItemNames(stmt)
	bareItem := func(e query.Expression) bool {
		id, ok := e.(*query.Identifier)
		return ok && items != nil && items[toLowerFast(id.Name)]
	}
	for _, e := range stmt.GroupBy {
		if !bareItem(e) {
			report(e, "group statement", counts, joined)
		}
	}
	if stmt.Having != nil {
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(stmt.Having, &aggs)
		for _, fc := range aggs {
			for _, a := range fc.Args {
				report(a, "having clause", counts, joined)
			}
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && !bareItem(ob.Expr) {
			report(ob.Expr, "order clause", counts, joined)
		}
	}
}

// hasMergingJoin reports whether q joins a source by USING or NATURAL.
func hasMergingJoin(q *query.SelectStmt) bool {
	for _, j := range q.Joins {
		if j != nil && j.Condition == nil && (len(j.Using) > 0 || j.Natural) {
			return true
		}
	}
	return false
}

// selectItemNames returns the lower-cased names of q's select items that a
// bare GROUP BY or ORDER BY name resolves to before the sources: aliases
// and column references. It is nil when the list has a star, whose columns
// it does not expand.
func selectItemNames(q *query.SelectStmt) map[string]bool {
	names := map[string]bool{}
	for _, col := range q.Columns {
		switch x := col.(type) {
		case *query.AliasExpr:
			if x.Alias != "" {
				names[toLowerFast(x.Alias)] = true
			}
		case *query.Identifier:
			if x.Name == "*" || strings.HasSuffix(x.Name, ".*") {
				return nil
			}
			names[toLowerFast(lastNamePart(x.Name))] = true
		case *query.QualifiedIdentifier:
			if x.Column == "*" {
				return nil
			}
			names[toLowerFast(x.Column)] = true
		case *query.StarExpr:
			return nil
		}
	}
	return names
}

func lastNamePart(name string) string {
	for i := len(name) - 1; i >= 0; i-- {
		if name[i] == '.' {
			return name[i+1:]
		}
	}
	return name
}
