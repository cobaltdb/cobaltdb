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
	if stmt == nil || !hasNestedQueries(stmt) {
		return nil
	}
	return c.checkOuterAmbiguityAt(stmt)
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

// checkOuterAmbiguityAt checks the names nested queries read from level,
// then each nested query as a level of its own.
func (c *Catalog) checkOuterAmbiguityAt(level *query.SelectStmt) error {
	counts, merged, ok := c.staticSourceCounts(level)
	if ok {
		for _, col := range level.Columns {
			if ae, isAlias := col.(*query.AliasExpr); isAlias && ae.Alias != "" {
				merged[toLowerFast(ae.Alias)] = true
			}
		}
		var visit func(n *query.SelectStmt, blocked map[string]bool) error
		visit = func(n *query.SelectStmt, blocked map[string]bool) error {
			scope, known := c.staticScopeColumns(n)
			if !known {
				return nil
			}
			clauses := queryClauseExprs(n)
			for i, exprs := range clauses {
				for _, e := range exprs {
					for _, name := range unqualifiedColumnNames(e) {
						lower := toLowerFast(name)
						if scope[lower] || blocked[lower] || merged[lower] || counts[lower] < 2 {
							continue
						}
						return fmt.Errorf("ambiguous column name: %s in %s", name, outerResolutionClauses[i])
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
						if err := visit(nested, inner); err != nil {
							return err
						}
					}
				}
			}
			return nil
		}
		for _, exprs := range queryClauseExprs(level) {
			for _, e := range exprs {
				for _, nested := range nestedQueriesOf(e) {
					if err := visit(nested, nil); err != nil {
						return err
					}
				}
			}
		}
	}
	for _, exprs := range queryClauseExprs(level) {
		for _, e := range exprs {
			for _, nested := range nestedQueriesOf(e) {
				if err := c.checkOuterAmbiguityAt(nested); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// staticSourceCounts counts, per lower-cased column name, the FROM/JOIN
// sources of q that have it; merged holds USING columns. ok is false for a
// NATURAL join or a source staticSourceColumns cannot resolve.
func (c *Catalog) staticSourceCounts(q *query.SelectStmt) (counts map[string]int, merged map[string]bool, ok bool) {
	if q.From == nil {
		return nil, nil, false
	}
	counts, merged = map[string]int{}, map[string]bool{}
	add := func(ref *query.TableRef) bool {
		names, ok := c.staticSourceColumns(ref)
		if !ok {
			return false
		}
		seen := make(map[string]bool, len(names))
		for _, n := range names {
			lower := toLowerFast(n)
			if !seen[lower] {
				seen[lower] = true
				counts[lower]++
			}
		}
		return true
	}
	if !add(q.From) {
		return nil, nil, false
	}
	for _, j := range q.Joins {
		if j == nil || j.Natural || !add(j.Table) {
			return nil, nil, false
		}
		for _, u := range j.Using {
			merged[toLowerFast(u)] = true
		}
	}
	return counts, merged, true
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
