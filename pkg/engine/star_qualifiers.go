package engine

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkStarQualifiers refuses a qualified star that names no table of its
// own SELECT's FROM clause, as MySQL does before it reads anything (#74):
// `SELECT y.* FROM dw d` is 1051 "Unknown table 'y'" in MySQL 8.4 and 8.0
// over base tables, joins, grouped and windowed queries, derived tables,
// views and CTEs, populated or empty. A table is named by its alias when
// it has one (`SELECT dw.* FROM dw d` is 1051 'dw'), else by its name;
// tables of a parenthesized join count. The catalog's paths read such a
// star as no columns, all of a derived source's columns or NULL.
//
// MySQL binds query blocks one at a time and reports the first error
// (audit #602; both pins): UNION branches left to right; a block's
// FROM-clause derived tables and the CTEs it references (also through
// other referenced CTEs) in FROM order, before its own stars; its stars
// before its own columns (a same-block 1051 beats 1054); a set operation's
// ORDER BY after its branches. A CTE nothing references is never bound.
// So the statement is walked in that order
// (starBinder): the blocks bound before the first bad star are checked
// with the catalog's static binder (StaticBindError, definitions only),
// and when one of them has a column error that error is returned instead
// of the 1051. Tables are opened before anything binds, so a missing
// table read by a block that binds is 1146 first. A statement without a
// bad star is left alone, its diagnostics unchanged. The select list of an
// EXISTS subquery is not checked (MySQL ignores it), nor, here, are other
// expression subqueries (#77).
func (db *DB) checkStarQualifiers(stmt query.Statement) error {
	if !statementHasQualifiedStar(stmt) {
		return nil
	}
	b := &starBinder{db: db, visited: map[*query.CTEDef]bool{}}
	b.statement(stmt, nil)
	if b.star == nil {
		return nil
	}
	if b.missing != "" {
		return fmt.Errorf("table '%s' not found", b.missing)
	}
	if b.bind != nil {
		return b.bind
	}
	return b.star
}

// cteScope is the CTEs one WITH clause makes visible, innermost first.
type cteScope struct {
	ctes  map[string]*query.CTEDef
	outer *cteScope
}

func (s *cteScope) lookup(name string) (*query.CTEDef, bool) {
	for ; s != nil; s = s.outer {
		if cte, ok := s.ctes[strings.ToLower(name)]; ok {
			return cte, true
		}
	}
	return nil, false
}

// starBinder walks a statement's query blocks in MySQL's binding order and
// records the first column error of a block bound before the first bad
// star (bind), that star's error (star) and a missing table read by a
// block that binds (missing).
type starBinder struct {
	db      *DB
	visited map[*query.CTEDef]bool
	bind    error
	star    error
	missing string
}

func (b *starBinder) statement(stmt query.Statement, scope *cteScope) {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		b.block(s, scope)
	case *query.UnionStmt:
		b.statement(s.Left, scope)
		b.statement(s.Right, scope)
		// The set operation's ORDER BY binds after its branches, against
		// the first branch's column names.
		if b.star == nil && b.bind == nil {
			b.bind = catalog.StaticSetOpOrderError(s)
		}
	case *query.SelectStmtWithCTE:
		inner := &cteScope{ctes: map[string]*query.CTEDef{}, outer: scope}
		for _, cte := range s.CTEs {
			if cte != nil && cte.Name != "" {
				inner.ctes[strings.ToLower(cte.Name)] = cte
			}
		}
		b.statement(s.Select, inner)
	}
}

// block binds one SELECT: its derived tables and referenced CTEs in FROM
// order, then its stars, then (only to find an error MySQL reports before
// a later bad star) its columns.
func (b *starBinder) block(s *query.SelectStmt, scope *cteScope) {
	if s == nil {
		return
	}
	b.noteMissingTables(s, scope)
	refs := starSourceRefs(s, nil)
	for _, ref := range refs {
		switch {
		case ref.Subquery != nil:
			b.block(ref.Subquery, scope)
		case ref.SubqueryStmt != nil:
			b.statement(ref.SubqueryStmt, scope)
		default:
			if cte, ok := scope.lookup(ref.Name); ok && !b.visited[cte] {
				b.visited[cte] = true // a recursive CTE reads itself
				b.statement(cte.Query, scope)
			}
		}
	}
	if b.star == nil && s.From != nil {
		for _, col := range s.Columns {
			star, ok := col.(*query.StarExpr)
			if ok && star.Table != "" && !starNamesSource(star.Table, refs) {
				b.star = &catalog.UnknownStarTableError{Table: star.Table}
				return
			}
		}
	}
	if b.star == nil && b.bind == nil {
		b.bind = b.db.catalog.StaticBindError(s, func(name string) bool {
			_, ok := scope.lookup(name)
			return ok
		})
	}
	// CTEs the block's expression subqueries read are bound with them,
	// after the block's FROM clause and stars (`WHERE id IN (SELECT id
	// FROM c)` binds c).
	for _, t := range query.TablesReadBy(s) {
		if cte, ok := scope.lookup(t); ok && !b.visited[cte] {
			b.visited[cte] = true
			b.statement(cte.Query, scope)
		}
	}
}

// noteMissingTables records the first table s reads (its FROM clause,
// derived tables and expression subqueries) that is neither a table, a
// view nor a CTE in scope.
func (b *starBinder) noteMissingTables(s *query.SelectStmt, scope *cteScope) {
	if b.missing != "" {
		return
	}
	for _, t := range query.TablesReadBy(s) {
		if t == "" || strings.Contains(t, ".") || strings.EqualFold(t, "dual") {
			continue
		}
		if _, ok := scope.lookup(t); ok {
			continue
		}
		if _, err := b.db.catalog.GetTable(t); err == nil {
			continue
		}
		if v, err := b.db.catalog.GetView(t); err == nil && v != nil {
			continue
		}
		b.missing = t
		return
	}
}

// starSourceRefs lists the table refs of s's FROM clause, the tables of
// parenthesized joins included.
func starSourceRefs(s *query.SelectStmt, refs []*query.TableRef) []*query.TableRef {
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if ref.JoinGroup != nil {
			refs = starSourceRefs(ref.JoinGroup, refs)
			return
		}
		refs = append(refs, ref)
	}
	add(s.From)
	for _, j := range s.Joins {
		if j != nil {
			add(j.Table)
		}
	}
	return refs
}

// starNamesSource reports whether qualifier names one of refs: an aliased
// table by its alias, another by its name (a kept schema qualifier, as in
// information_schema.tables, is not part of it).
func starNamesSource(qualifier string, refs []*query.TableRef) bool {
	for _, ref := range refs {
		name := ref.Alias
		if name == "" {
			name = ref.Name
			if i := strings.LastIndexByte(name, '.'); i >= 0 {
				name = name[i+1:]
			}
		}
		if name != "" && strings.EqualFold(qualifier, name) {
			return true
		}
	}
	return false
}

// statementHasQualifiedStar reports whether some SELECT of stmt reachable
// through set operations, CTE bodies and FROM-clause derived tables has a
// qualified star, so statements without one skip the walk.
func statementHasQualifiedStar(stmt query.Statement) bool {
	found := false
	var walk func(query.Statement)
	var walkSelect func(*query.SelectStmt)
	walkSelect = func(s *query.SelectStmt) {
		if s == nil || found {
			return
		}
		for _, col := range s.Columns {
			if star, ok := col.(*query.StarExpr); ok && star.Table != "" {
				found = true
				return
			}
		}
		for _, ref := range starSourceRefs(s, nil) {
			walkSelect(ref.Subquery)
			if ref.SubqueryStmt != nil {
				walk(ref.SubqueryStmt)
			}
		}
	}
	walk = func(stmt query.Statement) {
		if found {
			return
		}
		switch s := stmt.(type) {
		case *query.SelectStmt:
			walkSelect(s)
		case *query.UnionStmt:
			walk(s.Left)
			walk(s.Right)
		case *query.SelectStmtWithCTE:
			for _, cte := range s.CTEs {
				if cte != nil && cte.Query != nil {
					walk(cte.Query)
				}
			}
			walkSelect(s.Select)
		}
	}
	walk(stmt)
	return found
}
