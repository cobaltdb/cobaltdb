package catalog

import (
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkNestedOuterAmbiguity rejects an unqualified column name that a query
// nested in stmt (a scalar, IN or EXISTS subquery, at any depth) reads from
// an enclosing query whose sources share it, as MySQL's 1052 does when the
// statement is prepared: before any row is read, so WHERE 1=0, empty
// tables, LIMIT 0 and COM_STMT_PREPARE's probe fail too. The runtime
// substitution (outerUnqualifiedNames) reported it only when a row was
// evaluated. The nearest scope rule is the runtime's: a name the nested
// query or a query between it and the enclosing one has (sources or SELECT
// aliases) is not the enclosing query's. The error names the clause of the
// query holding the reference.
//
// It reads definitions only (schema-only source resolution,
// staticSourceColumns): it runs no subquery and reads no row. A query whose
// sources it cannot resolve that way (unnamed derived columns, LATERAL,
// JSON_TABLE, parenthesized join groups, NATURAL joins) is left to the
// runtime check. Callers hold c.mu.
func (c *Catalog) checkNestedOuterAmbiguity(stmt *query.SelectStmt) error {
	if stmt == nil {
		return nil
	}
	// The FROM clause is bound first: a USING or NATURAL join meeting an
	// operand with a joined name twice (catalog_using_operands.go).
	if err := c.fromOperandAmbiguity(stmt); err != nil {
		return err
	}
	nested, merges := hasNestedQueries(stmt), hasMergingJoin(stmt)
	orderConflicts := c.orderByAliasConflicts(stmt) // catalog_order_expr_ambiguity.go
	if !nested && !merges && len(orderConflicts) == 0 {
		return nil
	}
	// The checks note every offending reference; the one MySQL binds
	// first is reported (catalog_bind_order.go): a 1052 of an earlier
	// SELECT item wins over a 1247 of a later one, and the other way round.
	b := newBindErrors(stmt)
	if merges {
		c.checkMergedNameAmbiguity(stmt, b) // catalog_using_ambiguity.go
	}
	noteOrderByAliasConflicts(orderConflicts, b)
	if nested {
		c.noteNestedFromAmbiguity(stmt, b) // catalog_using_operands.go
		c.checkForwardAliasRefs(stmt, b)   // MySQL's 1247 (catalog_forward_alias.go)
		c.checkOuterAmbiguityAt(stmt, b)
		c.noteNestedWindowQueries(stmt, b) // #58
	}
	if b.fromQuery != nil || b.window || b.nested || len(orderConflicts) > 0 {
		// A column reference MySQL binds before the nested query's FROM
		// clause, the window specification or an ORDER BY alias conflict
		// and that certainly names no column is its 1054.
		if err := c.unknownColumnBefore(stmt, b); err != nil {
			return err
		}
	}
	return b.err
}

// noteNestedWindowQueries notes in b the merged-name errors of the queries
// nested in stmt's clauses (at any depth) when one of them has window
// functions of its own and an error: the 1052/1054 checkMergedNameAmbiguity
// gives the query's window specifications (#51), with those of its other
// clauses, which MySQL binds before them. MySQL binds a nested query where it
// stands, so these errors are raised at prepare and with empty inputs; the
// nested query only reported them when it ran, which an empty outer table or
// COM_STMT_PREPARE's probe never did (#58). The errors of nested queries
// without windows are noted too, so that one bound earlier keeps precedence
// (SELECT (SELECT id ...), (SELECT SUM(v) OVER (PARTITION BY id) ...) is the
// first item's 1052); when no query with windows noted an error, they are
// dropped and left to the runtime, as before.
func (c *Catalog) noteNestedWindowQueries(stmt *query.SelectStmt, b *bindErrors) {
	saved := *b
	var visit func(level *query.SelectStmt)
	visit = func(level *query.SelectStmt) {
		for _, exprs := range queryClauseExprs(level) {
			for _, e := range exprs {
				for _, nested := range nestedQueriesOf(e) {
					if hasMergingJoin(nested) {
						b.noting = notingQuery
						if len(queryWindows(nested)) > 0 {
							b.noting = notingWindowQuery
						}
						c.checkMergedNameAmbiguity(nested, b)
						b.noting = notingNone
					}
					visit(nested)
				}
			}
		}
	}
	visit(stmt)
	if !b.windowQueryNoted {
		b.err, b.seq, b.fromQuery, b.window, b.nested = saved.err, saved.seq, saved.fromQuery, saved.window, saved.nested
	}
	b.windowQueryNoted = false
}

func hasNestedQueries(q *query.SelectStmt) bool {
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			if len(nestedQueriesOf(e)) > 0 {
				return true
			}
		}
	}
	return false
}

// checkOuterAmbiguityAt notes in b the names nested queries read from
// level that two of its sources have, then checks each nested query as a
// level of its own.
func (c *Catalog) checkOuterAmbiguityAt(level *query.SelectStmt, b *bindErrors) {
	counts, merged, ok := c.staticSourceCounts(level)
	if ok {
		for _, col := range level.Columns {
			if ae, isAlias := col.(*query.AliasExpr); isAlias && ae.Alias != "" {
				merged[toLowerFast(ae.Alias)] = true
			}
		}
		var visit func(n *query.SelectStmt, blocked map[string]bool)
		visit = func(n *query.SelectStmt, blocked map[string]bool) {
			scope, known := c.staticScopeColumns(n)
			if !known {
				return
			}
			clauses := queryClauseExprs(n)
			for i, exprs := range clauses {
				for _, e := range exprs {
					for _, id := range unqualifiedColumnIdents(e) {
						lower := toLowerFast(id.Name)
						if scope[lower] || blocked[lower] || merged[lower] || counts[lower] < 2 {
							continue
						}
						b.note(id, fmt.Errorf("ambiguous column name: %s in %s", id.Name, outerResolutionClauses[i]))
					}
				}
			}
			inner := make(map[string]bool, len(blocked)+len(scope))
			for k := range blocked {
				inner[k] = true
			}
			for k := range scope {
				inner[k] = true
			}
			for _, exprs := range clauses {
				for _, e := range exprs {
					for _, nested := range nestedQueriesOf(e) {
						visit(nested, inner)
					}
				}
			}
		}
		for _, exprs := range queryClauseExprs(level) {
			for _, e := range exprs {
				for _, nested := range nestedQueriesOf(e) {
					visit(nested, nil)
				}
			}
		}
	}
	for _, exprs := range queryClauseExprs(level) {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				c.checkOuterAmbiguityAt(nested, b)
			}
		}
	}
}

// staticSourceCounts counts, per lower-cased column name, the FROM/JOIN
// sources of q that have it, a USING or NATURAL join's joined columns
// counting once with the left side they merge into (the tables of the
// current comma operand: a comma binds less tightly than JOIN). So a name
// merged by USING but also held by a table outside the merge (an ON join, a
// comma) counts twice and stays ambiguous, as in MySQL. merged is returned
// empty for the caller's own additions. ok is false for a source
// staticSourceColumns cannot resolve.
func (c *Catalog) staticSourceCounts(q *query.SelectStmt) (counts map[string]int, merged map[string]bool, ok bool) {
	counts, _, ok = c.staticSourceMerges(q)
	if !ok {
		return nil, nil, false
	}
	return counts, map[string]bool{}, true
}

// staticSourceMerges is staticSourceCounts with the names a USING or
// NATURAL join merged (lower-cased).
func (c *Catalog) staticSourceMerges(q *query.SelectStmt) (counts map[string]int, joinedNames map[string]bool, ok bool) {
	if q.From == nil {
		return nil, nil, false
	}
	counts, joinedNames = map[string]int{}, map[string]bool{}
	// segment holds the column names of the current comma operand so far.
	segment := map[string]bool{}
	add := func(ref *query.TableRef, joined func(lower string) bool) bool {
		names, ok := c.staticSourceColumns(ref)
		if !ok {
			return false
		}
		seen := make(map[string]bool, len(names))
		for _, n := range names {
			lower := toLowerFast(n)
			if seen[lower] {
				continue
			}
			seen[lower] = true
			if segment[lower] && joined(lower) {
				joinedNames[lower] = true
			} else {
				counts[lower]++
			}
		}
		for lower := range seen {
			segment[lower] = true
		}
		return true
	}
	if !add(q.From, func(string) bool { return false }) {
		return nil, nil, false
	}
	for _, j := range q.Joins {
		if j == nil {
			return nil, nil, false
		}
		if j.Comma {
			segment = map[string]bool{}
		}
		var joined func(string) bool
		switch {
		case len(j.Using) > 0:
			using := make(map[string]bool, len(j.Using))
			for _, u := range j.Using {
				using[toLowerFast(u)] = true
			}
			joined = func(lower string) bool { return using[lower] }
		case j.Natural && j.Condition == nil:
			joined = func(string) bool { return true } // every common name
		default:
			joined = func(string) bool { return false }
		}
		if !add(j.Table, joined) {
			return nil, nil, false
		}
	}
	return counts, joinedNames, true
}

// staticScopeColumns is queryScopeColumns over staticSourceColumns: the
// names q's unqualified references read without leaving it.
func (c *Catalog) staticScopeColumns(q *query.SelectStmt) (map[string]bool, bool) {
	scope := map[string]bool{}
	refs := []*query.TableRef{}
	if q.From != nil {
		refs = append(refs, q.From)
	}
	for _, j := range q.Joins {
		if j == nil {
			return nil, false
		}
		refs = append(refs, j.Table)
	}
	for _, ref := range refs {
		names, ok := c.staticSourceColumns(ref)
		if !ok {
			return nil, false
		}
		for _, n := range names {
			scope[toLowerFast(n)] = true
		}
	}
	for _, col := range q.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			scope[toLowerFast(ae.Alias)] = true
		}
	}
	return scope, true
}

// staticSourceColumns returns the column names of a FROM/JOIN source from
// definitions alone: a base table's columns, a materialized CTE's, and a
// view's or derived table's named select list (stars expanded over sources
// resolved the same way). Unlike resolveJoinTableDef it never runs a query,
// so a source whose columns only running it would tell is unknown.
func (c *Catalog) staticSourceColumns(ref *query.TableRef) ([]string, bool) {
	return c.staticSourceColumnsDepth(ref, 0)
}

func (c *Catalog) staticSourceColumnsDepth(ref *query.TableRef, depth int) ([]string, bool) {
	if ref == nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Lateral || depth > 16 {
		return nil, false
	}
	selectNames := func(sel *query.SelectStmt) ([]string, bool) {
		if sel == nil {
			return nil, false
		}
		if names, ok := derivedSelectColumnNames(sel); ok {
			return names, true
		}
		return expandDerivedStarsWith(sel, func(r *query.TableRef) ([]string, bool) {
			return c.staticSourceColumnsDepth(r, depth+1)
		})
	}
	if with, ok := ref.SubqueryStmt.(*query.SelectStmtWithCTE); ok {
		if with.Select == nil {
			return nil, false
		}
		return derivedSelectColumnNames(with.Select)
	}
	if ref.Subquery != nil {
		return selectNames(ref.Subquery)
	}
	if ref.SubqueryStmt != nil {
		return selectNames(leftmostSelect(ref.SubqueryStmt))
	}
	if res, ok := c.lookupCTEResult(ref.Name); ok {
		return res.columns, true
	}
	if t, err := c.getTableLocked(ref.Name); err == nil {
		names := make([]string, len(t.Columns))
		for i, col := range t.Columns {
			names[i] = col.Name
		}
		return names, true
	}
	if view, err := c.getViewLocked(ref.Name); err == nil {
		return selectNames(view)
	}
	return nil, false
}
