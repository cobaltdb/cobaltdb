package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ColumnOrigin is the base-table column a result column reads, with the
// key flags MySQL sends in the column's metadata. Clients use it to edit
// rows of a result: phpMyAdmin reported "Current selection does not
// contain a unique column" for every query and disabled editing, since
// CobaltDB sent no table for any column.
type ColumnOrigin struct {
	Table                                                      string // the table's name in the query (its alias)
	OrgTable                                                   string // the table's name
	OrgName                                                    string // the column's name in the table
	NotNull, PrimaryKey, UniqueKey, MultipleKey, AutoIncrement bool
	PartKey, NoDefault                                         bool
}

// ColumnOrigins returns each result column's origin (zero for columns that
// are not a plain base-table column), or nil when none is known.
func (r *Rows) ColumnOrigins() []ColumnOrigin {
	if r == nil {
		return nil
	}
	if r.originsFn != nil {
		r.origins, r.originsFn = r.originsFn(), nil
	}
	return r.origins
}

// resultColumnOrigins works out the origins of a SELECT's result columns:
// plain references (qualified or not) to a column of a base table in FROM
// or a JOIN, and the columns a * expands to. It returns nil when the
// result columns cannot be matched one to one.
func (db *DB) resultColumnOrigins(stmt *query.SelectStmt, columns []string) []ColumnOrigin {
	if stmt == nil || stmt.From == nil {
		return nil
	}
	var sources []originSource
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Name == "" {
			sources = append(sources, originSource{alias: alias})
			return
		}
		infos, ok := db.catalog.ColumnKeyInfos(ref.Name)
		if !ok {
			sources = append(sources, originSource{alias: alias, name: ref.Name})
			return
		}
		cols := make([]ColumnOrigin, len(infos))
		for i, in := range infos {
			cols[i] = ColumnOrigin{Table: alias, OrgTable: ref.Name, OrgName: in.Name, NotNull: in.NotNull,
				PrimaryKey: in.PrimaryKey, UniqueKey: in.UniqueKey, MultipleKey: in.MultipleKey, AutoIncrement: in.AutoIncrement,
				PartKey: in.PartKey, NoDefault: in.NoDefault}

		}
		sources = append(sources, originSource{alias: alias, name: ref.Name, cols: cols, base: true})
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		if j == nil {
			continue
		}
		before := len(sources)
		add(j.Table)
		// The outer-joined side's columns may be NULL in the result.
		switch j.Type {
		case query.TokenLeft:
			clearNotNull(sources[before:])
		case query.TokenRight:
			clearNotNull(sources[:before])
		case query.TokenFull:
			clearNotNull(sources)
		}
	}
	matches := func(s originSource, qualifier string) bool {
		return qualifier == "" || strings.EqualFold(qualifier, s.alias)
	}
	lookup := func(qualifier, column string) ColumnOrigin {
		var found ColumnOrigin
		n := 0
		for _, s := range sources {
			if !matches(s, qualifier) {
				continue
			}
			if !s.base {
				return ColumnOrigin{} // a source with unknown columns may hold it
			}
			for _, c := range s.cols {
				if strings.EqualFold(c.OrgName, column) {
					found = c
					n++
				}
			}
		}
		if n != 1 {
			return ColumnOrigin{}
		}
		return found
	}
	var out []ColumnOrigin
	known := false
	for _, expr := range stmt.Columns {
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		switch e := expr.(type) {
		case *query.StarExpr:
			for _, s := range sources {
				if !matches(s, e.Table) {
					continue
				}
				if !s.base {
					return nil // its column count is unknown
				}
				out = append(out, s.cols...)
				known = known || len(s.cols) > 0
			}
		case *query.Identifier:
			o := lookup("", e.Name)
			known = known || o.OrgTable != ""
			out = append(out, o)
		case *query.QualifiedIdentifier:
			o := lookup(e.Table, e.Column)
			known = known || o.OrgTable != ""
			out = append(out, o)
		case *query.FunctionCall:
			// COUNT is never NULL (MySQL marks it NOT NULL).
			o := ColumnOrigin{NotNull: strings.EqualFold(e.Name, "COUNT")}
			known = known || o.NotNull
			out = append(out, o)
		default:
			out = append(out, ColumnOrigin{})
		}
	}
	if !known || len(out) != len(columns) {
		return nil
	}
	return out
}

// originSource is a FROM or JOIN source of resultColumnOrigins.
type originSource struct {
	alias, name string
	cols        []ColumnOrigin
	base        bool // a base table; anything else has unknown columns
}

// clearNotNull drops NOT NULL from the columns of outer-joined sources.
func clearNotNull(sources []originSource) {
	for i := range sources {
		for j := range sources[i].cols {
			sources[i].cols[j].NotNull = false
		}
	}
}
