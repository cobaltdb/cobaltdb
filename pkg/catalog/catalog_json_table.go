package catalog

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// JSON_TABLE in FROM. A JSON_TABLE whose document references no column is
// computed once and registered as a per-query result set under its
// generated name. One that reads a column of a table earlier in FROM (the
// usual, lateral form: FROM t, JSON_TABLE(t.doc, ...) jt) is materialized
// together with that table: each row of the table followed by each of its
// JSON_TABLE rows (a LEFT JOIN ... ON TRUE keeps a row without any, with
// NULLs). The pair is registered as one result set that takes the table's
// place in FROM, and references to either alias are rewritten to it.

func hasJSONTables(stmt *query.SelectStmt) bool {
	if stmt.From != nil && stmt.From.JSONTable != nil {
		return true
	}
	for _, j := range stmt.Joins {
		if j != nil && j.Table != nil && j.Table.JSONTable != nil {
			return true
		}
	}
	return false
}

// expandJSONTables returns stmt with its JSON_TABLEs replaced by result
// sets, and the cleanup that unregisters them. Callers hold c.mu.
func (c *Catalog) expandJSONTables(stmt *query.SelectStmt, args []interface{}) (*query.SelectStmt, func(), error) {
	out, ok := query.CloneStatement(stmt).(*query.SelectStmt)
	if !ok {
		return nil, nil, fmt.Errorf("cannot expand JSON_TABLE")
	}
	var cleanups []func()
	cleanup := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}
	for {
		k := -1 // position of the next JSON_TABLE: 0 = From, i = Joins[i-1]
		if out.From != nil && out.From.JSONTable != nil {
			k = 0
		} else {
			for i, j := range out.Joins {
				if j != nil && j.Table != nil && j.Table.JSONTable != nil {
					k = i + 1
					break
				}
			}
		}
		if k < 0 {
			return out, cleanup, nil
		}
		done, err := c.expandOneJSONTable(out, k, args)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		cleanups = append(cleanups, done)
	}
}

func refAt(stmt *query.SelectStmt, k int) *query.TableRef {
	if k == 0 {
		return stmt.From
	}
	return stmt.Joins[k-1].Table
}

func refAlias(ref *query.TableRef) string {
	if ref.Alias != "" {
		return ref.Alias
	}
	return ref.Name
}

func (c *Catalog) expandOneJSONTable(stmt *query.SelectStmt, k int, args []interface{}) (func(), error) {
	ref := refAt(stmt, k)
	jt := ref.JSONTable
	jtAlias := refAlias(ref)
	names := jt.Names()

	tables, idents := jsonTableExprReferences(jt.Expr)
	if len(tables) == 0 && len(idents) == 0 {
		doc, err := evaluateExpression(c, nil, nil, jt.Expr, args)
		if err != nil {
			return nil, fmt.Errorf("JSON_TABLE: %w", err)
		}
		rows, err := jsonTableDocRows(jt, doc)
		if err != nil {
			return nil, err
		}
		ref.JSONTable = nil
		ref.Name = jtAlias
		return c.setLocalCTEResult(jtAlias, &cteResultSet{columns: names, rows: rows}), nil
	}

	// Lateral: find the earlier table the document reads.
	if k == 0 {
		return nil, fmt.Errorf("JSON_TABLE: unknown column in the document argument")
	}
	src := -1
	for i := 0; i < k; i++ {
		r := refAt(stmt, i)
		if r == nil || r.JSONTable != nil {
			continue
		}
		alias := refAlias(r)
		for t := range tables {
			if strings.EqualFold(t, alias) {
				if src >= 0 && src != i {
					return nil, fmt.Errorf("JSON_TABLE: a document reading more than one table is not supported")
				}
				src = i
			}
		}
	}
	if src < 0 {
		if len(tables) > 0 {
			return nil, fmt.Errorf("JSON_TABLE: unknown table in the document argument")
		}
		if k != 1 {
			return nil, fmt.Errorf("JSON_TABLE: qualify the document's columns with their table")
		}
		src = 0
	}
	srcRef := refAt(stmt, src)
	srcAlias := refAlias(srcRef)

	join := stmt.Joins[k-1]
	left := join.Type == query.TokenLeft
	switch join.Type {
	case query.TokenLeft, query.TokenInner, query.TokenCross, query.TokenJoin, 0:
	default:
		return nil, fmt.Errorf("JSON_TABLE: unsupported join type")
	}
	if left && join.Condition != nil && !isConstantTrue(join.Condition) {
		return nil, fmt.Errorf("JSON_TABLE: LEFT JOIN JSON_TABLE supports only ON TRUE")
	}

	// The earlier table's rows.
	srcStmt := &query.SelectStmt{Columns: []query.Expression{&query.StarExpr{}}, From: srcRef}
	srcCols, srcRows, err := c.selectLockedInternal(srcStmt, args, false)
	if err != nil {
		return nil, err
	}
	evalCols := make([]ColumnDef, len(srcCols))
	taken := make(map[string]bool, len(srcCols))
	for i, n := range srcCols {
		evalCols[i] = ColumnDef{Name: n, sourceTbl: srcAlias}
		taken[strings.ToLower(n)] = true
	}
	// JSON_TABLE columns named like a column of the table get a private name.
	merged := append([]string(nil), srcCols...)
	jtNames := make(map[string]string, len(names))
	for _, n := range names {
		m := n
		if taken[strings.ToLower(n)] {
			m = jtAlias + joinGroupSep + n
		}
		jtNames[strings.ToLower(n)] = m
		merged = append(merged, m)
	}
	var rows [][]interface{}
	for _, srow := range srcRows {
		doc, err := evaluateExpression(c, srow, evalCols, jt.Expr, args)
		if err != nil {
			return nil, fmt.Errorf("JSON_TABLE: %w", err)
		}
		jrows, err := jsonTableDocRows(jt, doc)
		if err != nil {
			return nil, err
		}
		if len(jrows) == 0 && left {
			jrows = [][]interface{}{make([]interface{}, len(names))}
		}
		for _, jr := range jrows {
			row := make([]interface{}, 0, len(merged))
			row = append(append(row, srow...), jr...)
			rows = append(rows, row)
		}
	}

	name := ref.Name // generated, unique in the statement
	if !left && join.Condition != nil {
		if stmt.Where == nil {
			stmt.Where = join.Condition
		} else {
			stmt.Where = &query.BinaryExpr{Left: join.Condition, Operator: query.TokenAnd, Right: stmt.Where}
		}
	}
	stmt.Joins = append(stmt.Joins[:k-1:k-1], stmt.Joins[k:]...)
	newRef := &query.TableRef{Name: name, Alias: name}
	if src == 0 {
		stmt.From = newRef
	} else {
		stmt.Joins[src-1].Table = newRef
	}

	columnFor := func(table, column string) (string, bool) {
		switch {
		case strings.EqualFold(table, srcAlias):
			return column, true
		case strings.EqualFold(table, jtAlias):
			if m, ok := jtNames[strings.ToLower(column)]; ok {
				return m, true
			}
			return column, true
		}
		return "", false
	}
	// Select-list items keep their names; t.* and jt.* list their columns.
	var cols []query.Expression
	for _, col := range stmt.Columns {
		switch e := col.(type) {
		case *query.QualifiedIdentifier:
			if _, ok := columnFor(e.Table, e.Column); ok {
				col = &query.AliasExpr{Expr: e, Alias: e.Column}
			}
		case *query.StarExpr:
			switch {
			case strings.EqualFold(e.Table, srcAlias):
				for _, n := range srcCols {
					cols = append(cols, &query.AliasExpr{Expr: &query.QualifiedIdentifier{Table: srcAlias, Column: n}, Alias: n})
				}
				continue
			case strings.EqualFold(e.Table, jtAlias):
				for _, n := range names {
					cols = append(cols, &query.AliasExpr{Expr: &query.QualifiedIdentifier{Table: jtAlias, Column: n}, Alias: n})
				}
				continue
			}
		}
		cols = append(cols, col)
	}
	stmt.Columns = cols
	rewriteJSONTableReferences(reflect.ValueOf(stmt), name, columnFor)
	return c.setLocalCTEResult(name, &cteResultSet{columns: merged, rows: rows}), nil
}

func isConstantTrue(e query.Expression) bool {
	switch v := e.(type) {
	case *query.BooleanLiteral:
		return v.Value
	case *query.NumberLiteral:
		return v.Value != 0
	}
	return false
}

// rewriteJSONTableReferences points alias.column references of a merged
// table and its JSON_TABLE at the merged result set.
func rewriteJSONTableReferences(v reflect.Value, name string, columnFor func(table, column string) (string, bool)) {
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return
		}
		switch x := v.Interface().(type) {
		case *query.QualifiedIdentifier:
			if col, ok := columnFor(x.Table, x.Column); ok {
				x.Table, x.Column = name, col
			}
			return
		case query.UserVariables:
			return
		}
		rewriteJSONTableReferences(v.Elem(), name, columnFor)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				rewriteJSONTableReferences(v.Field(i), name, columnFor)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			rewriteJSONTableReferences(v.Index(i), name, columnFor)
		}
	}
}

// jsonTableExprReferences lists the tables and bare column names an
// expression reads (subqueries included).
func jsonTableExprReferences(expr query.Expression) (map[string]bool, map[string]bool) {
	tables, idents := map[string]bool{}, map[string]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.QualifiedIdentifier:
				tables[x.Table] = true
				return
			case *query.Identifier:
				if !strings.HasPrefix(x.Name, "@") {
					idents[x.Name] = true
				}
				return
			case query.UserVariables:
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
	walk(reflect.ValueOf(expr))
	return tables, idents
}

// jsonTableDocRows returns JSON_TABLE's rows for one document value (a
// JSON text; NULL gives no rows).
func jsonTableDocRows(jt *query.JSONTable, doc interface{}) ([][]interface{}, error) {
	text, ok := jsonDocArg([]interface{}{doc}, 0)
	if !ok {
		return nil, nil
	}
	var v interface{}
	if err := unmarshalJSONInput(text, &v); err != nil {
		return nil, fmt.Errorf("JSON_TABLE: invalid JSON text in argument 1: %w", err)
	}
	return jsonTableRows(jt, v)
}

func jsonTableRows(jt *query.JSONTable, ctx interface{}) ([][]interface{}, error) {
	matches, err := jsonPathMatches(ctx, jt.Path)
	if err != nil {
		return nil, err
	}
	width := len(jt.Names())
	var out [][]interface{}
	for i, v := range matches {
		row := make([]interface{}, width)
		type slot struct {
			pos  int
			rows [][]interface{}
		}
		var nested []slot
		pos := 0
		for _, col := range jt.Columns {
			if col.Nested != nil {
				rs, err := jsonTableRows(col.Nested, v)
				if err != nil {
					return nil, err
				}
				nested = append(nested, slot{pos, rs})
				pos += len(col.Nested.Names())
				continue
			}
			val, err := jsonTableColumnValue(col, v, i+1)
			if err != nil {
				return nil, err
			}
			row[pos] = val
			pos++
		}
		// Sibling NESTED paths give separate rows, each with NULLs in the
		// other's columns; a row without nested matches is kept once.
		emitted := false
		for _, s := range nested {
			for _, r := range s.rows {
				nr := append([]interface{}(nil), row...)
				copy(nr[s.pos:], r)
				out = append(out, nr)
				emitted = true
			}
		}
		if !emitted {
			out = append(out, row)
		}
	}
	return out, nil
}

// jsonPathMatches returns the values path selects in v: one at most,
// unless the path has a wildcard ([*] or .*).
func jsonPathMatches(v interface{}, path string) ([]interface{}, error) {
	jp, err := getCachedJSONPath(path)
	if err != nil {
		return nil, fmt.Errorf("JSON_TABLE: invalid JSON path %q: %w", path, err)
	}
	var out []interface{}
	var walk func(cur interface{}, segs []string)
	walk = func(cur interface{}, segs []string) {
		if len(segs) == 0 {
			out = append(out, cur)
			return
		}
		seg := segs[0]
		switch {
		case seg == "*":
			switch x := cur.(type) {
			case []interface{}:
				for _, e := range x {
					walk(e, segs[1:])
				}
			case map[string]interface{}:
				keys := make([]string, 0, len(x))
				for key := range x {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				for _, key := range keys {
					walk(x[key], segs[1:])
				}
			}
		case strings.HasPrefix(seg, "[") && strings.HasSuffix(seg, "]"):
			idx, err := strconv.Atoi(seg[1 : len(seg)-1])
			if err != nil {
				return
			}
			arr, ok := cur.([]interface{})
			if !ok {
				if idx == 0 { // a scalar is a one-element array
					walk(cur, segs[1:])
				}
				return
			}
			if idx >= 0 && idx < len(arr) {
				walk(arr[idx], segs[1:])
			}
		default:
			if obj, ok := cur.(map[string]interface{}); ok {
				if e, exists := obj[seg]; exists {
					walk(e, segs[1:])
				}
			}
		}
	}
	walk(v, jp.Segments)
	return out, nil
}

func jsonTableColumnValue(col *query.JSONTableColumn, v interface{}, ordinal int) (interface{}, error) {
	if col.Ordinality {
		return int64(ordinal), nil
	}
	ms, err := jsonPathMatches(v, col.Path)
	if err != nil {
		return nil, err
	}
	if col.Exists {
		return boolInt(len(ms) > 0), nil
	}
	onClause := func(cl query.JSONTableOnClause, what string) (interface{}, error) {
		switch cl.Kind {
		case "ERROR":
			return nil, fmt.Errorf("JSON_TABLE: %s for column '%s'", what, col.Name)
		case "DEFAULT":
			var d interface{}
			if err := json.Unmarshal([]byte(cl.Default), &d); err != nil {
				d = cl.Default
			}
			val, err := jsonTableConvert(d, col.Type)
			if err != nil {
				return nil, fmt.Errorf("JSON_TABLE: invalid default for column '%s': %w", col.Name, err)
			}
			return val, nil
		}
		return nil, nil
	}
	switch {
	case len(ms) == 0:
		return onClause(col.OnEmpty, "missing value")
	case len(ms) > 1:
		return onClause(col.OnError, "more than one value")
	}
	val, err := jsonTableConvert(ms[0], col.Type)
	if err != nil {
		return onClause(col.OnError, err.Error())
	}
	return val, nil
}

// jsonTableConvert converts a JSON value to a column of the declared type.
func jsonTableConvert(v interface{}, sqlType string) (interface{}, error) {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	base := upper
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	if base == "JSON" {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
	if v == nil {
		return nil, nil
	}
	switch v.(type) {
	case map[string]interface{}, []interface{}:
		return nil, fmt.Errorf("cannot store a JSON object or array in a %s column", base)
	}
	var out interface{}
	var err error
	switch base {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT", "BOOL", "BOOLEAN", "YEAR", "BIT", "SERIAL":
		out, err = coerceIntegerColumnValue(v)
	case "DECIMAL", "NUMERIC", "DEC", "FIXED", "FLOAT", "DOUBLE", "REAL":
		out, err = coerceRealColumnValue(v)
	default:
		switch x := v.(type) {
		case string:
			out = x
		case bool:
			out = strconv.FormatBool(x)
		case float64:
			out = strconv.FormatFloat(x, 'f', -1, 64)
		default:
			out = fmt.Sprint(x)
		}
	}
	if err != nil {
		return nil, err
	}
	return declaredLimitsFor(upper).apply(out)
}
