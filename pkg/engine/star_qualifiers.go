package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// checkStarQualifiers refuses a qualified star that names no table of its
// own SELECT's FROM clause, as MySQL does before it reads anything or
// resolves other names (#74): `SELECT y.* FROM dw d` is 1051 "Unknown
// table 'y'" in MySQL 8.4 and 8.0 over base tables, joins, grouped and
// windowed queries, derived tables, views and CTEs, populated or empty,
// and before an unknown column (1054). A table is named by its alias when
// it has one (`SELECT dw.* FROM dw d` is 1051 'dw'), else by its name;
// tables of a parenthesized join count. The catalog's paths read such a
// star as no columns, all of a derived source's columns or NULL. The
// select list of an EXISTS subquery is not checked (MySQL ignores it),
// nor, here, are other expression subqueries. A statement reading a table
// that does not exist is left alone, so its 1146 comes first, as in MySQL
// (tables are opened before stars are expanded).
func (db *DB) checkStarQualifiers(stmt query.Statement) error {
	if !statementHasQualifiedStar(stmt) || db.statementReadsMissingTable(stmt) {
		return nil
	}
	return starQualifiersIn(stmt)
}

// statementReadsMissingTable reports whether stmt reads a table that is
// neither a table nor a view of the catalog (CTE names are not tables).
func (db *DB) statementReadsMissingTable(stmt query.Statement) bool {
	for _, t := range query.TablesReadBy(stmt) {
		if t == "" || strings.Contains(t, ".") || strings.EqualFold(t, "dual") {
			continue
		}
		if _, err := db.catalog.GetTable(t); err == nil {
			continue
		}
		if v, err := db.catalog.GetView(t); err == nil && v != nil {
			continue
		}
		return true
	}
	return false
}

// starQualifiersIn checks every SELECT of stmt reachable through set
// operations, CTE bodies and the FROM clause (derived tables and
// parenthesized joins).
func starQualifiersIn(stmt query.Statement) error {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		return starQualifiersOfSelect(s)
	case *query.UnionStmt:
		if err := starQualifiersIn(s.Left); err != nil {
			return err
		}
		return starQualifiersIn(s.Right)
	case *query.SelectStmtWithCTE:
		for _, cte := range s.CTEs {
			if cte != nil && cte.Query != nil {
				if err := starQualifiersIn(cte.Query); err != nil {
					return err
				}
			}
		}
		if s.Select != nil {
			return starQualifiersOfSelect(s.Select)
		}
	}
	return nil
}

func starQualifiersOfSelect(s *query.SelectStmt) error {
	if s == nil {
		return nil
	}
	refs := starSourceRefs(s, nil)
	if s.From != nil {
		for _, col := range s.Columns {
			star, ok := col.(*query.StarExpr)
			if !ok || star.Table == "" {
				continue
			}
			if !starNamesSource(star.Table, refs) {
				return &catalog.UnknownStarTableError{Table: star.Table}
			}
		}
	}
	for _, ref := range refs {
		if ref.Subquery != nil {
			if err := starQualifiersOfSelect(ref.Subquery); err != nil {
				return err
			}
		}
		if ref.SubqueryStmt != nil {
			if err := starQualifiersIn(ref.SubqueryStmt); err != nil {
				return err
			}
		}
	}
	return nil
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
// as starQualifiersIn walks it has a qualified star, so statements without
// one skip the table lookups.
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
