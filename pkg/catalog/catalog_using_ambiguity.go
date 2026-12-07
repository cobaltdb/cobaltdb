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
// are checked there (an unknown HAVING name is the runtime's). An ON
// condition sees only the sources joined so far. Window specifications
// ("window partition by", "window order by") are bound after every other
// clause (catalog_bind_order.go) and see a select item only as a bare
// name (windowSpecItem).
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
	reportWindow := func(e query.Expression, clause string) {
		if id, ok := e.(*query.Identifier); ok && ambiguous(counts, joined, id.Name) {
			switch c.windowSpecItem(stmt, id.Name) {
			case windowItemColumn:
				return
			case windowItemOther:
				b.noteWindow(id, fmt.Errorf("Unknown column '%s' in '%s'", id.Name, clause)) //nolint:staticcheck // MySQL's message (1054)
				return
			}
		}
		for _, id := range unqualifiedColumnIdents(e) {
			if ambiguous(counts, joined, id.Name) {
				b.noteWindow(id, fmt.Errorf("ambiguous column name: %s in %s", id.Name, clause))
			}
		}
	}
	for _, w := range queryWindows(stmt) {
		for _, p := range w.PartitionBy {
			reportWindow(p, "window partition by")
		}
		for _, ob := range w.OrderBy {
			if ob != nil {
				reportWindow(ob.Expr, "window order by")
			}
		}
	}
}

// queryWindows returns the window expressions of q's own clauses (the
// select list and ORDER BY), in order.
func queryWindows(q *query.SelectStmt) []*query.WindowExpr {
	var windows []*query.WindowExpr
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			query.CollectWindowExprs(e, &windows)
		}
	}
	return windows
}

// windowSpecClauses names the clause of each column reference in q's
// window specifications, as MySQL's messages do.
func windowSpecClauses(q *query.SelectStmt) map[query.Expression]string {
	var clauses map[query.Expression]string
	note := func(e query.Expression, clause string) {
		walkColumnRefs(e, func(ref query.Expression) {
			if clauses == nil {
				clauses = map[query.Expression]string{}
			}
			clauses[ref] = clause
		})
	}
	for _, w := range queryWindows(q) {
		for _, p := range w.PartitionBy {
			note(p, "window partition by")
		}
		for _, ob := range w.OrderBy {
			if ob != nil {
				note(ob.Expr, "window order by")
			}
		}
	}
	return clauses
}

const (
	windowItemNone = iota
	// windowItemColumn: the select items of the name read one column (a.id,
	// a.id AS id, a.*), which the name resolves to.
	windowItemColumn
	// windowItemOther: only items of another kind have the name as their
	// alias (a.x AS id, 1 AS id): MySQL 8.4 and 8.0 report the bare window
	// name as an unknown column.
	windowItemOther
)

// windowSpecItem tells what a bare window specification name resolves to
// among q's select items when its sources share it, as MySQL 8.4 and 8.0
// resolve it: items reading two different columns of the name (a.id,
// c.id; *), or a column and another item (a.*, x AS id), leave the name
// ambiguous (windowItemNone, MySQL's 1052).
func (c *Catalog) windowSpecItem(q *query.SelectStmt, name string) int {
	lower := toLowerFast(name)
	var (
		field          string
		fields, others int
		sameField      = true
		scope          *bindScope
	)
	noteField := func(qualifier string) {
		qualifier = toLowerFast(qualifier)
		if fields == 0 {
			field = qualifier
		} else if qualifier != field {
			sameField = false
		}
		fields++
	}
	// tableStar notes t.* when the source t has the column; it reports
	// false for a bare star, whose columns hold the name twice.
	tableStar := func(table string) bool {
		if table == "" {
			return false
		}
		if scope == nil {
			sc := c.staticBindScope(q)
			scope = &sc
		}
		if scope.qualifiers[toLowerFast(table)][lower] {
			noteField(table)
		}
		return true
	}
	columnQualifier := func(e query.Expression) (string, bool) {
		switch x := e.(type) {
		case *query.Identifier:
			if toLowerFast(lastNamePart(x.Name)) == lower {
				return strings.TrimSuffix(x.Name[:len(x.Name)-len(lastNamePart(x.Name))], "."), true
			}
		case *query.QualifiedIdentifier:
			if toLowerFast(x.Column) == lower {
				return x.Table, true
			}
		}
		return "", false
	}
	for _, col := range q.Columns {
		switch x := col.(type) {
		case *query.AliasExpr:
			if x.Alias == "" || toLowerFast(x.Alias) != lower {
				continue
			}
			if qual, ok := columnQualifier(x.Expr); ok {
				noteField(qual)
			} else {
				others++
			}
			continue
		case *query.StarExpr:
			if !tableStar(x.Table) {
				return windowItemNone
			}
			continue
		case *query.Identifier:
			if x.Name == "*" {
				return windowItemNone
			}
			if strings.HasSuffix(x.Name, ".*") {
				tableStar(lastNamePart(strings.TrimSuffix(x.Name, ".*")))
				continue
			}
		case *query.QualifiedIdentifier:
			if x.Column == "*" {
				if !tableStar(x.Table) {
					return windowItemNone
				}
				continue
			}
		}
		if qual, ok := columnQualifier(col); ok {
			noteField(qual)
		}
	}
	switch {
	case fields > 0 && others == 0 && sameField:
		return windowItemColumn
	case fields == 0 && others > 0:
		return windowItemOther
	}
	return windowItemNone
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
