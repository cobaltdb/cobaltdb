package engine

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// INSERT ... SELECT ... ON DUPLICATE KEY UPDATE may read the SELECT's
// columns in its assignments, as MySQL allows:
//
//	INSERT INTO totals (k) SELECT a FROM t1 ON DUPLICATE KEY UPDATE n = a + 10
//	INSERT INTO t0 (k) SELECT t1.a FROM t1 JOIN t2 ... UPDATE n = t1.b + t2.c2
//
// An unqualified name of the target table reads the existing row; one only
// the SELECT's tables have reads the source row; one both have is MySQL's
// 1052. A qualified name of a SELECT table (or its alias) reads the source
// row. The rows are materialized before the upsert, so each such reference
// is selected as an extra hidden column (or found among the SELECT's own
// columns) and substituted into the assignments as a literal, row by row.
// They used to fail with "Unknown column".

// upsertSourceRef is one source reference of the assignments: its key
// ("name" or "table.column") and where its value is in the materialized
// row: the select item at pos, or (pos < 0) hidden column -pos-1 of those
// appended after the SELECT's own columns.
type upsertSourceRef struct {
	key string
	pos int
}

// position is the reference's index in a materialized row of n columns,
// of which hidden were appended.
func (r upsertSourceRef) position(n, hidden int) int {
	if r.pos < 0 {
		return n - hidden + (-r.pos - 1)
	}
	return r.pos
}

// upsertSourcePlan finds the assignments' references to the SELECT's
// columns and returns the SELECT to run (with hidden columns appended when
// needed), the references, and the number of columns that are inserted.
func (db *DB) upsertSourcePlan(stmt *query.InsertStmt, table *catalog.TableDef) (*query.SelectStmt, []upsertSourceRef, error) {
	sel := stmt.Select
	if sel == nil || stmt.OnConflict == nil {
		return sel, nil, nil
	}
	alias := newUpsertAlias(stmt.OnConflict)
	targetCols := make(map[string]bool, len(table.Columns))
	for _, c := range table.Columns {
		targetCols[strings.ToLower(c.Name)] = true
	}
	sources, sourceCols, derived := db.upsertSelectSources(sel)

	var exprs []query.Expression
	for _, set := range stmt.OnConflict.DoUpdate {
		exprs = append(exprs, set.Value)
	}
	if stmt.OnConflict.Where != nil {
		exprs = append(exprs, stmt.OnConflict.Where)
	}
	var keys []string
	refExpr := map[string]query.Expression{}
	var refErr error
	for _, e := range exprs {
		visitUpsertColumns(e, func(table, column string) {
			if refErr != nil {
				return
			}
			col := strings.ToLower(column)
			var key string
			switch {
			case table == "":
				if _, ok := alias.cols[col]; ok {
					return // a column alias of the row alias (AS new(a, b))
				}
				inTarget := targetCols[col]
				inSource := sourceCols[col] || (derived && !inTarget)
				if inTarget && inSource {
					refErr = fmt.Errorf("Column '%s' in field list is ambiguous", column) //nolint:staticcheck // MySQL's message (1052)
					return
				}
				if !inSource {
					return
				}
				key = col
			case isUpsertRowRef(table, alias):
				return
			case strings.EqualFold(table, stmt.Table) && targetCols[col] && readsUnaliased(sel, stmt.Table):
				// The SELECT reads the target under its own name too.
				refErr = fmt.Errorf("Column '%s.%s' in field list is ambiguous", table, column) //nolint:staticcheck // MySQL's message (1052)
				return
			case sources[strings.ToLower(table)] && !strings.EqualFold(table, stmt.Table):
				key = strings.ToLower(table) + "." + col
			default:
				return
			}
			if _, seen := refExpr[key]; seen {
				return
			}
			if table == "" {
				refExpr[key] = &query.Identifier{Name: column}
			} else {
				refExpr[key] = &query.QualifiedIdentifier{Table: table, Column: column}
			}
			keys = append(keys, key)
		})
	}
	if refErr != nil || len(keys) == 0 {
		return sel, nil, refErr
	}

	// A reference the SELECT already returns reads that column (items map
	// to result columns one to one only without a star); the others are
	// appended as hidden columns.
	run := *sel
	run.Columns = append([]query.Expression(nil), sel.Columns...)
	refs := make([]upsertSourceRef, 0, len(keys))
	hidden := 0
	for _, key := range keys {
		pos := -1
		if !hasStar(sel.Columns) {
			pos = selectedColumnPosition(sel.Columns, refExpr[key])
		}
		if pos < 0 {
			run.Columns = append(run.Columns, query.CloneExpression(refExpr[key]))
			hidden++
			pos = -hidden
		}
		refs = append(refs, upsertSourceRef{key: key, pos: pos})
	}
	return &run, refs, nil
}

// upsertSelectSources lists the SELECT's table names and aliases, the
// columns of its base tables, and whether it reads a derived table (whose
// columns are not listed: an unknown name is then taken as its column).
func (db *DB) upsertSelectSources(sel *query.SelectStmt) (map[string]bool, map[string]bool, bool) {
	sources := map[string]bool{}
	cols := map[string]bool{}
	derived := false
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if ref.Alias != "" {
			sources[strings.ToLower(ref.Alias)] = true
		}
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			derived = true
			return
		}
		if ref.Name == "" {
			return
		}
		sources[strings.ToLower(ref.Name)] = true
		if t, err := db.catalog.GetTable(ref.Name); err == nil {
			for _, c := range t.Columns {
				cols[strings.ToLower(c.Name)] = true
			}
		} else {
			derived = true // a view: its columns are not listed
		}
	}
	add(sel.From)
	for _, j := range sel.Joins {
		add(j.Table)
	}
	return sources, cols, derived
}

// readsUnaliased reports whether sel's FROM or JOINs name table without
// an alias.
func readsUnaliased(sel *query.SelectStmt, table string) bool {
	refs := []*query.TableRef{sel.From}
	for _, j := range sel.Joins {
		refs = append(refs, j.Table)
	}
	for _, ref := range refs {
		if ref != nil && ref.Alias == "" && strings.EqualFold(ref.Name, table) {
			return true
		}
	}
	return false
}

// selectedColumnPosition is the position of the select item reading the
// same column as ref (a plain or qualified reference, unaliased or aliased
// to the column's name), or -1.
func selectedColumnPosition(items []query.Expression, ref query.Expression) int {
	refTable, refCol := columnRefParts(ref)
	for i, item := range items {
		inner, aliasName := item, ""
		if a, ok := item.(*query.AliasExpr); ok {
			inner, aliasName = a.Expr, a.Alias
		}
		table, col := columnRefParts(inner)
		if col == "" || !strings.EqualFold(col, refCol) {
			continue
		}
		if aliasName != "" && !strings.EqualFold(aliasName, refCol) {
			continue
		}
		if refTable == "" || strings.EqualFold(table, refTable) {
			return i
		}
	}
	return -1
}

func columnRefParts(e query.Expression) (string, string) {
	switch x := e.(type) {
	case *query.Identifier:
		return "", x.Name
	case *query.QualifiedIdentifier:
		return x.Table, x.Column
	case *query.ColumnRef:
		return x.Table, x.Column
	}
	return "", ""
}

func hasStar(items []query.Expression) bool {
	for _, item := range items {
		if _, ok := item.(*query.StarExpr); ok {
			return true
		}
	}
	return false
}

// visitUpsertColumns calls f for each column reference of e outside
// VALUES(...) and subqueries.
func visitUpsertColumns(e query.Expression, f func(table, column string)) {
	walkUpsertColumns(reflect.ValueOf(&e).Elem(), func(v reflect.Value) bool {
		table, column := columnRefParts(v.Interface().(query.Expression))
		if column != "" {
			f(table, column)
			return true
		}
		return false
	})
}

// substituteUpsertSource returns a copy of e with each source reference
// replaced by its value in the materialized row.
func substituteUpsertSource(e query.Expression, values map[string]query.Expression) query.Expression {
	if e == nil || len(values) == 0 {
		return e
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		table, column := columnRefParts(v.Interface().(query.Expression))
		if column == "" {
			return false
		}
		key := strings.ToLower(column)
		if table != "" {
			key = strings.ToLower(table) + "." + key
		}
		if lit, ok := values[key]; ok && v.CanSet() {
			v.Set(reflect.ValueOf(lit))
		}
		return true
	})
	return holder.E
}

// walkUpsertColumns visits every Expression-typed value under v, calling
// visit on each; visit returns true when it handled the node (the walk
// does not descend into it). VALUES(...) arguments and subqueries are
// skipped.
func walkUpsertColumns(v reflect.Value, visit func(reflect.Value) bool) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		if v.Type() == expressionType {
			switch x := v.Interface().(type) {
			case *query.SelectStmt:
				return
			case *query.FunctionCall:
				if strings.EqualFold(x.Name, "VALUES") {
					return
				}
			}
			if visit(v) {
				return
			}
		}
		walkUpsertColumns(v.Elem(), visit)
	case reflect.Pointer:
		if !v.IsNil() {
			if _, isSelect := v.Interface().(*query.SelectStmt); isSelect {
				return
			}
			walkUpsertColumns(v.Elem(), visit)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				walkUpsertColumns(v.Field(i), visit)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			walkUpsertColumns(v.Index(i), visit)
		}
	}
}

var expressionType = reflect.TypeOf((*query.Expression)(nil)).Elem()
