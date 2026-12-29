package engine

import (
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's DEFAULT outside INSERT ... VALUES: `UPDATE t SET c = DEFAULT`,
// `ON DUPLICATE KEY UPDATE c = DEFAULT` and the DEFAULT(col) function
// stand for the column's default (its expression, so DEFAULT (b + 1)
// reads the row), NULL for a nullable column without one, and fail with
// 1364 for a NOT NULL column without one. The keyword evaluated to NULL
// there and DEFAULT(col) did not parse.

// resolveDefaultValues returns stmt with the DEFAULT keyword and
// DEFAULT(col) calls in UPDATE SET values and ON DUPLICATE KEY UPDATE
// assignments replaced by the columns' defaults.
func (db *DB) resolveDefaultValues(stmt query.Statement) (query.Statement, error) {
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		if !setsUseDefault(s.Set) {
			return stmt, nil
		}
		cp := query.CloneStatement(s).(*query.UpdateStmt)
		tables := map[string]string{} // qualifier -> table
		addRef := func(name, alias string) {
			if name == "" {
				return
			}
			tables[strings.ToLower(name)] = name
			if alias != "" {
				tables[strings.ToLower(alias)] = name
			}
		}
		addRef(cp.Table, cp.Alias)
		if cp.From != nil && cp.From.Subquery == nil && cp.From.SubqueryStmt == nil {
			addRef(cp.From.Name, cp.From.Alias)
		}
		for _, j := range cp.Joins {
			if j != nil && j.Table != nil && j.Table.Subquery == nil && j.Table.SubqueryStmt == nil {
				addRef(j.Table.Name, j.Table.Alias)
			}
		}
		for _, set := range cp.Set {
			table := cp.Table
			if set.Table != "" {
				if t, ok := tables[strings.ToLower(set.Table)]; ok {
					table = t
				}
			}
			v, err := db.replaceDefaults(set.Value, table, set.Column, tables)
			if err != nil {
				return nil, err
			}
			set.Value = v
		}
		return cp, nil
	case *query.InsertStmt:
		if valuesUseDefaultCall(s.Values) {
			// DEFAULT(col) inside a VALUES expression (DEFAULT(a) + 1)
			// is col's default; the bare DEFAULT keyword is left to the
			// insert, which fills the column itself. It failed with
			// "unknown function: DEFAULT".
			cp := query.CloneStatement(s).(*query.InsertStmt)
			for _, row := range cp.Values {
				for i, e := range row {
					if _, bare := e.(*query.DefaultExpr); bare {
						continue
					}
					v, err := db.replaceDefaults(e, cp.Table, "", map[string]string{strings.ToLower(cp.Table): cp.Table})
					if err != nil {
						return nil, err
					}
					row[i] = v
				}
			}
			s = cp
			stmt = cp
		}
		if s.OnConflict == nil || !setsUseDefault(s.OnConflict.DoUpdate) {
			return stmt, nil
		}
		cp := query.CloneStatement(s).(*query.InsertStmt)
		for _, set := range cp.OnConflict.DoUpdate {
			v, err := db.replaceDefaults(set.Value, cp.Table, set.Column, map[string]string{strings.ToLower(cp.Table): cp.Table})
			if err != nil {
				return nil, err
			}
			set.Value = v
		}
		return cp, nil
	}
	return stmt, nil
}

// setsUseDefault reports whether an assignment's value uses DEFAULT.
func setsUseDefault(sets []*query.SetClause) bool {
	for _, set := range sets {
		if set == nil {
			continue
		}
		found := false
		holder := struct{ E query.Expression }{set.Value}
		walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
			if isDefaultValue(v.Interface().(query.Expression)) {
				found = true
				return true
			}
			return false
		})
		if found {
			return true
		}
	}
	return false
}

// valuesUseDefaultCall reports whether an INSERT's VALUES rows call
// DEFAULT(col).
func valuesUseDefaultCall(rows [][]query.Expression) bool {
	for _, row := range rows {
		for _, e := range row {
			found := false
			holder := struct{ E query.Expression }{e}
			walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
				if fc, ok := v.Interface().(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "DEFAULT") && len(fc.Args) == 1 {
					found = true
					return true
				}
				return false
			})
			if found {
				return true
			}
		}
	}
	return false
}

// isDefaultValue reports the DEFAULT keyword or a DEFAULT(col) call.
func isDefaultValue(e query.Expression) bool {
	switch x := e.(type) {
	case *query.DefaultExpr:
		return true
	case *query.FunctionCall:
		return strings.EqualFold(x.Name, "DEFAULT") && len(x.Args) == 1
	}
	return false
}

// replaceDefaults returns e with DEFAULT (column's default) and
// DEFAULT(col) (col's, in table) replaced.
func (db *DB) replaceDefaults(e query.Expression, table, column string, quals map[string]string) (query.Expression, error) {
	var firstErr error
	holder := struct{ E query.Expression }{e}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		x := v.Interface().(query.Expression)
		if !isDefaultValue(x) {
			return false
		}
		col, from := column, table
		if fc, ok := x.(*query.FunctionCall); ok {
			if qual, name := columnRefParts(fc.Args[0]); name != "" {
				if err := db.defaultCallColumnError(qual, name, &from, quals); err != nil {
					if firstErr == nil {
						firstErr = err
					}
					return true
				}
				col = name
				if qual == "" {
					if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
						col = name[dot+1:]
					}
				}
			}
		}
		def, err := db.columnDefaultValue(from, col)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			return true
		}
		if v.CanSet() {
			v.Set(reflect.ValueOf(&def).Elem())
		}
		return true
	})
	return holder.E, firstErr
}

// defaultCallColumnError is MySQL's 1054 for DEFAULT(col) naming a
// column the statement's table lacks, or qualified by a name that is no
// table of the statement (quals: qualifier -> table); a known qualifier
// sets *table to its table.
func (db *DB) defaultCallColumnError(qual, name string, table *string, quals map[string]string) error {
	text := name
	if qual != "" {
		text = qual + "." + name
	} else if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
		qual, name = name[:dot], name[dot+1:]
	}
	unknown := fmt.Errorf("Unknown column '%s' in 'field list'", text) //nolint:staticcheck // MySQL's message (1054)
	if qual != "" {
		if i := strings.LastIndexByte(qual, '.'); i >= 0 {
			qual = qual[i+1:] // db.t.col
		}
		t, ok := quals[strings.ToLower(qual)]
		if !ok {
			return unknown
		}
		*table = t
	}
	t, err := db.catalog.GetTable(*table)
	if err != nil {
		return nil // the statement reports the table
	}
	for _, c := range t.Columns {
		if strings.EqualFold(c.Name, name) {
			return nil
		}
	}
	return unknown
}

// columnDefaultValue is the expression of a column's default: NULL for a
// nullable column without one, catalog.ErrNoDefaultValue (1364) for a NOT
// NULL one. An unknown table or column leaves NULL (the statement reports
// it).
func (db *DB) columnDefaultValue(table, column string) (query.Expression, error) {
	t, err := db.catalog.GetTable(table)
	if err != nil {
		return &query.NullLiteral{}, nil
	}
	for _, c := range t.Columns {
		if !strings.EqualFold(c.Name, column) {
			continue
		}
		if strings.TrimSpace(c.Default) == "" {
			if first, ok := catalog.EnumImplicitDefault(&c); ok {
				return &query.StringLiteral{Value: first}, nil // a NOT NULL ENUM's first member
			}
			if c.NotNull || c.PrimaryKey {
				return nil, &catalog.ErrNoDefaultValue{Column: c.Name}
			}
			return &query.NullLiteral{}, nil
		}
		return columnDefaultExpr(c.Default), nil
	}
	return &query.NullLiteral{}, nil
}

// resolveSelectDefaults replaces DEFAULT(col) in a single-table SELECT
// (select list, WHERE, HAVING, ORDER BY) by col's default, as MySQL
// evaluates it: the literal default, NULL for a nullable column without
// one, 1364 for a NOT NULL one, 3773 for an expression default, 1054 for
// an unknown column. It failed as an unknown function DEFAULT.
func (db *DB) resolveSelectDefaults(s *query.SelectStmt) (*query.SelectStmt, error) {
	if s == nil || s.From == nil || s.From.Name == "" || s.From.Subquery != nil || s.From.SubqueryStmt != nil || len(s.Joins) > 0 {
		return s, nil
	}
	exprs := func(st *query.SelectStmt) []*query.Expression {
		var out []*query.Expression
		for i := range st.Columns {
			out = append(out, &st.Columns[i])
		}
		out = append(out, &st.Where, &st.Having)
		for _, ob := range st.OrderBy {
			if ob != nil {
				out = append(out, &ob.Expr)
			}
		}
		return out
	}
	found := false
	for _, e := range exprs(s) {
		if *e == nil {
			continue
		}
		holder := struct{ E query.Expression }{*e}
		walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
			if fc, ok := v.Interface().(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "DEFAULT") && len(fc.Args) == 1 {
				found = true
				return true
			}
			return false
		})
	}
	if !found {
		return s, nil
	}
	t, err := db.catalog.GetTable(s.From.Name)
	if err != nil {
		return s, nil
	}
	cp := query.CloneStatement(s).(*query.SelectStmt)
	var firstErr error
	for _, e := range exprs(cp) {
		if *e == nil {
			continue
		}
		holder := struct{ E query.Expression }{*e}
		walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
			fc, ok := v.Interface().(*query.FunctionCall)
			if !ok || !strings.EqualFold(fc.Name, "DEFAULT") || len(fc.Args) != 1 {
				return false
			}
			_, name := columnRefParts(fc.Args[0])
			var col *catalog.ColumnDef
			for i := range t.Columns {
				if strings.EqualFold(t.Columns[i].Name, name) {
					col = &t.Columns[i]
					break
				}
			}
			var def query.Expression
			switch {
			case col == nil:
				err = fmt.Errorf("Unknown column '%s' in 'field list'", name) //nolint:staticcheck // MySQL's message (1054)
			case col.DefaultIsExpr:
				err = fmt.Errorf("DEFAULT function cannot be used with default value expressions") //nolint:staticcheck // MySQL's message (3773)
			case strings.TrimSpace(col.Default) == "" && (col.NotNull || col.PrimaryKey):
				// 1364, a NOT NULL ENUM too (its implicit first member is
				// not a default DEFAULT() reports, as in MySQL).
				err = &catalog.ErrNoDefaultValue{Column: col.Name}
			default:
				def, err = db.columnDefaultValue(t.Name, col.Name)
				if err == nil {
					def = typedDefault(def, col.SQLType)
				}
			}
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				return true
			}
			if v.CanSet() {
				v.Set(reflect.ValueOf(&def).Elem())
			}
			return true
		})
		*e = holder.E
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return cp, nil
}

// decimalTypeRe reads DECIMAL(p,s) / NUMERIC(p,s).
var decimalTypeRe = regexp.MustCompile(`(?i)^\s*(?:DECIMAL|NUMERIC|DEC|FIXED)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)`)

// typedDefault keeps a DECIMAL column's type on its DEFAULT(col) value,
// so it is sent with the column's scale (1.50, not 1.5).
func typedDefault(def query.Expression, sqlType string) query.Expression {
	if _, isNull := def.(*query.NullLiteral); isNull {
		return def
	}
	m := decimalTypeRe.FindStringSubmatch(sqlType)
	if m == nil {
		return def
	}
	p, _ := strconv.Atoi(m[1])
	sc := 0
	if m[2] != "" {
		sc, _ = strconv.Atoi(m[2])
	}
	return &query.CastExpr{Expr: def, TypeName: "DECIMAL", Length: p, Scale: sc}
}
