package catalog

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL resolves a column HAVING names outside aggregates and subqueries
// against the SELECT list and the GROUP BY list, then the outer query
// blocks: a select alias, a select item that is the column (also aliased,
// or a star covering it), or a grouped column. A column of the query
// block's own tables found in none of them is 1054 "Unknown column 'b' in
// 'having clause'" (SELECT a FROM t HAVING b > 5), grouped or not, with or
// without ONLY_FULL_GROUP_BY, in MySQL protocol sessions. Names no table of the block has are left
// alone, and so are blocks with a source whose columns are not known
// statically, or with USING/NATURAL joins.

// havingSource is a table of a query block, by the name the block refers
// to it by; cols is nil when its columns are not known.
type havingSource struct {
	qual string
	cols map[string]bool
}

// checkHavingNames checks stmt's query blocks, nested ones included.
// Callers hold c.mu.
func (c *Catalog) checkHavingNames(stmt *query.SelectStmt) error {
	return c.checkHavingNamesIn(stmt)
}

// checkHavingNamesIn is checkHavingNames for any statement (a WITH query).
// Only MySQL protocol sessions are checked (GroupByChecks, whatever their
// sql_mode): the embedded API keeps SQLite's HAVING over any column.
func (c *Catalog) checkHavingNamesIn(stmt query.Statement) error {
	if !boundSQLModeFlags().GroupByChecks {
		return nil
	}
	h := &havingCheck{c: c, ctes: map[string]*query.CTEDef{}}
	h.walk(reflect.ValueOf(stmt), nil, 0)
	return h.err
}

type havingCheck struct {
	c    *Catalog
	ctes map[string]*query.CTEDef
	err  error
}

// walk finds the query blocks under v; outer is the sources of the blocks
// enclosing v, innermost last.
func (h *havingCheck) walk(v reflect.Value, outer [][]havingSource, depth int) {
	if h.err != nil || depth > 200 {
		return
	}
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return
		}
		switch x := v.Interface().(type) {
		case *query.SelectStmtWithCTE:
			for _, cte := range x.CTEs {
				if cte != nil {
					h.ctes[strings.ToLower(cte.Name)] = cte
				}
			}
		case *query.SelectStmt:
			srcs, known := h.sources(x)
			if known && x.Having != nil {
				if err := h.checkBlock(x, srcs, outer); err != nil {
					h.err = err
					return
				}
			}
			inner := append(append([][]havingSource{}, outer...), srcs)
			h.walk(v.Elem(), inner, depth+1)
			return
		}
		h.walk(v.Elem(), outer, depth+1)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				h.walk(v.Field(i), outer, depth+1)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			h.walk(v.Index(i), outer, depth+1)
		}
	}
}

// sources lists stmt's tables; known is false when a table's columns are
// not known or a join merges columns by name.
func (h *havingCheck) sources(stmt *query.SelectStmt) ([]havingSource, bool) {
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j == nil {
			return nil, false
		}
		refs = append(refs, j.Table)
	}
	known := true
	var srcs []havingSource
	for _, ref := range refs {
		if ref == nil {
			if len(refs) > 1 {
				known = false
			}
			continue
		}
		s := havingSource{qual: strings.ToLower(ref.Alias)}
		if s.qual == "" {
			s.qual = strings.ToLower(ref.Name)
		}
		if names, ok := h.columnsOf(ref); ok {
			s.cols = map[string]bool{}
			for _, n := range names {
				s.cols[strings.ToLower(n)] = true
			}
		} else {
			known = false
		}
		srcs = append(srcs, s)
	}
	for _, j := range stmt.Joins {
		if j.Natural || len(j.Using) > 0 {
			known = false
		}
	}
	return srcs, known
}

// columnsOf lists the columns of a table, view, CTE or derived table of
// named columns.
func (h *havingCheck) columnsOf(ref *query.TableRef) ([]string, bool) {
	switch {
	case ref.JoinGroup != nil || ref.JSONTable != nil || ref.SubqueryStmt != nil || ref.Lateral:
		return nil, false
	case ref.Subquery != nil:
		return derivedSelectColumnNames(ref.Subquery)
	case ref.Name == "":
		return nil, false
	}
	if cte := h.ctes[strings.ToLower(ref.Name)]; cte != nil {
		if len(cte.Columns) > 0 {
			return cte.Columns, true
		}
		if sel, ok := cte.Query.(*query.SelectStmt); ok {
			return derivedSelectColumnNames(sel)
		}
		return nil, false
	}
	if res, ok := h.c.lookupCTEResult(ref.Name); ok {
		return res.columns, res.columns != nil // a CTE run before its query
	}
	if def, err := h.c.getTableLocked(ref.Name); err == nil {
		names := make([]string, len(def.Columns))
		for i, col := range def.Columns {
			names[i] = col.Name
		}
		return names, true
	}
	if view, err := h.c.getViewLocked(ref.Name); err == nil && view != nil {
		return derivedSelectColumnNames(view)
	}
	return nil, false
}

// checkBlock checks one query block's HAVING.
func (h *havingCheck) checkBlock(stmt *query.SelectStmt, srcs []havingSource, outer [][]havingSource) error {
	// The names HAVING may use: select aliases, and the columns the select
	// and GROUP BY lists name, by qualifier ("" when unqualified).
	aliases := map[string]bool{}
	named := map[string]map[string]bool{} // column -> qualifiers
	note := func(qual, col string) {
		col = strings.ToLower(col)
		if named[col] == nil {
			named[col] = map[string]bool{}
		}
		named[col][strings.ToLower(qual)] = true
	}
	noteColumn := func(e query.Expression) {
		switch x := e.(type) {
		case *query.Identifier:
			note("", x.Name)
		case *query.QualifiedIdentifier:
			note(x.Table, x.Column)
		}
	}
	for _, item := range stmt.Columns {
		if a, ok := item.(*query.AliasExpr); ok {
			aliases[strings.ToLower(a.Alias)] = true
			item = a.Expr
		}
		if star, ok := item.(*query.StarExpr); ok {
			for _, s := range srcs {
				if star.Table == "" || strings.EqualFold(star.Table, s.qual) {
					for col := range s.cols {
						note(s.qual, col)
					}
				}
			}
			continue
		}
		noteColumn(item)
	}
	for _, g := range stmt.GroupBy {
		noteColumn(g)
	}
	allowed := func(qual, col string) bool {
		quals := named[col]
		return quals[""] || qual == "" && len(quals) > 0 || quals[qual]
	}
	// outerHas reports an enclosing block's table that may have the column.
	outerHas := func(qual, col string) bool {
		for _, scope := range outer {
			for _, s := range scope {
				if (qual == "" || s.qual == qual) && (s.cols == nil || s.cols[col]) {
					return true
				}
			}
		}
		return false
	}
	var bad string
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if bad != "" {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.SelectStmt, *query.WindowExpr:
				return
			case *query.FunctionCall:
				if isAggregateCall(x) {
					return
				}
			case *query.Identifier:
				col := strings.ToLower(x.Name)
				if strings.HasPrefix(col, "@") || aliases[col] || allowed("", col) || outerHas("", col) {
					return
				}
				for _, s := range srcs {
					if s.cols[col] {
						bad = x.Name
						return
					}
				}
				return
			case *query.QualifiedIdentifier:
				qual, col := strings.ToLower(x.Table), strings.ToLower(x.Column)
				for _, s := range srcs {
					if s.qual == qual {
						if s.cols[col] && !allowed(qual, col) && !outerHas(qual, col) {
							bad = x.Table + "." + x.Column
						}
						return
					}
				}
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(&stmt.Having).Elem())
	if bad != "" {
		return fmt.Errorf("Unknown column '%s' in 'having clause'", bad) //nolint:staticcheck // MySQL's message (1054)
	}
	return nil
}
