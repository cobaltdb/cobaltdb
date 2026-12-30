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
	if needsLateralExpansion(stmt.From) {
		return true
	}
	for _, j := range stmt.Joins {
		if j != nil && needsLateralExpansion(j.Table) {
			return true
		}
	}
	return false
}

// needsLateralExpansion reports whether ref is a JSON_TABLE or a LATERAL
// derived table (LATERAL (SELECT ...) alias), which expandJSONTables
// materializes the same way: the subquery runs once per row of the table it
// reads, with that row's values for its outer references.
func needsLateralExpansion(ref *query.TableRef) bool {
	return ref != nil && (ref.JSONTable != nil || (ref.Lateral && ref.Subquery != nil))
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
		if needsLateralExpansion(out.From) {
			k = 0
		} else {
			for i, j := range out.Joins {
				if j != nil && needsLateralExpansion(j.Table) {
					k = i + 1
					break
				}
			}
		}
		if k < 0 {
			return out, cleanup, nil
		}
		expand := c.expandOneJSONTable
		if refAt(out, k).JSONTable == nil {
			expand = c.expandOneLateral
		}
		done, err := expand(out, k, args)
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
	src, err := lateralSource(stmt, k, tables, "JSON_TABLE: the document")
	if err != nil {
		return nil, err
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
	return c.mergeLateral(stmt, k, src, jtAlias, args, "JSON_TABLE", func(srcCols []string, evalCols []ColumnDef) ([]string, func([]interface{}) ([][]interface{}, error), error) {
		return names, func(srow []interface{}) ([][]interface{}, error) {
			doc, err := evaluateExpression(c, srow, evalCols, jt.Expr, args)
			if err != nil {
				return nil, fmt.Errorf("JSON_TABLE: %w", err)
			}
			return jsonTableDocRows(jt, doc)
		}, nil
	})
}

// expandOneLateral materializes LATERAL (SELECT ...) alias at position k
// with the earlier table its subquery reads, like a lateral JSON_TABLE. A
// LATERAL subquery that reads no earlier table is an ordinary derived
// table.
func (c *Catalog) expandOneLateral(stmt *query.SelectStmt, k int, args []interface{}) (func(), error) {
	ref := refAt(stmt, k)
	sub := ref.Subquery
	alias := refAlias(ref)
	tables, _ := jsonTableExprReferences(sub)
	src := -1
	if k > 0 {
		var err error
		if src, err = lateralSource(stmt, k, tables, "LATERAL: the subquery"); err != nil {
			return nil, err
		}
		if src < 0 && k == 1 {
			src = 0 // unqualified references to the only earlier table
		}
	}
	if src < 0 {
		ref.Lateral = false
		return func() {}, nil
	}
	return c.mergeLateral(stmt, k, src, alias, args, "LATERAL", func(srcCols []string, evalCols []ColumnDef) ([]string, func([]interface{}) ([][]interface{}, error), error) {
		run := func(srow []interface{}) ([]string, [][]interface{}, error) {
			return c.selectLockedInternal(c.resolveOuterRefsForSubquery(sub, srow, evalCols), args, false)
		}
		// The subquery's columns, from a run over a row of NULLs.
		names, _, err := run(make([]interface{}, len(srcCols)))
		if err != nil {
			return nil, nil, err
		}
		return names, func(srow []interface{}) ([][]interface{}, error) {
			_, rows, err := run(srow)
			return rows, err
		}, nil
	})
}

// lateralSource returns the position of the table before k in FROM whose
// alias is among tables (-1 when none is); more than one is an error.
func lateralSource(stmt *query.SelectStmt, k int, tables map[string]bool, what string) (int, error) {
	src := -1
	for i := 0; i < k; i++ {
		r := refAt(stmt, i)
		if r == nil || needsLateralExpansion(r) {
			continue
		}
		alias := refAlias(r)
		for t := range tables {
			if strings.EqualFold(t, alias) {
				if src >= 0 && src != i {
					return -1, fmt.Errorf("%s reading more than one table is not supported", what)
				}
				src = i
			}
		}
	}
	return src, nil
}

// mergeLateral replaces the table at src and the lateral item at k (alias)
// by one result set: each row of the table followed by each of the rows
// prepare's function returns for it (a LEFT JOIN ... ON TRUE keeps a row
// without any, with NULLs), and rewrites references to either alias.
func (c *Catalog) mergeLateral(stmt *query.SelectStmt, k, src int, alias string, args []interface{}, what string,
	prepare func(srcCols []string, evalCols []ColumnDef) ([]string, func([]interface{}) ([][]interface{}, error), error)) (func(), error) {
	ref := refAt(stmt, k)
	srcRef := refAt(stmt, src)
	srcAlias := refAlias(srcRef)

	join := stmt.Joins[k-1]
	left := join.Type == query.TokenLeft
	switch join.Type {
	case query.TokenLeft, query.TokenInner, query.TokenCross, query.TokenJoin, 0:
	default:
		return nil, fmt.Errorf("%s: unsupported join type", what)
	}
	if left && join.Condition != nil && !isConstantTrue(join.Condition) {
		return nil, fmt.Errorf("%s: LEFT JOIN %s supports only ON TRUE", what, what)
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
	names, rowsFor, err := prepare(srcCols, evalCols)
	if err != nil {
		return nil, err
	}
	// Columns named like a column of the table get a private name.
	merged := append([]string(nil), srcCols...)
	latNames := make(map[string]string, len(names))
	for _, n := range names {
		m := n
		if taken[strings.ToLower(n)] {
			m = alias + joinGroupSep + n
		}
		latNames[strings.ToLower(n)] = m
		merged = append(merged, m)
	}
	var rows [][]interface{}
	for _, srow := range srcRows {
		lrows, err := rowsFor(srow)
		if err != nil {
			return nil, err
		}
		if len(lrows) == 0 && left {
			lrows = [][]interface{}{make([]interface{}, len(names))}
		}
		for _, lr := range lrows {
			row := make([]interface{}, 0, len(merged))
			row = append(append(row, srow...), lr...)
			rows = append(rows, row)
		}
	}

	name := ref.Name // generated, unique in the statement
	if ref.JSONTable == nil {
		name = "__lateral_" + strconv.Itoa(k) + "_" + alias
	}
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
		case strings.EqualFold(table, alias):
			if m, ok := latNames[strings.ToLower(column)]; ok {
				return m, true
			}
			return column, true
		}
		return "", false
	}
	// Select-list items keep their names; t.* and alias.* list their columns.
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
			case strings.EqualFold(e.Table, alias):
				for _, n := range names {
					cols = append(cols, &query.AliasExpr{Expr: &query.QualifiedIdentifier{Table: alias, Column: n}, Alias: n})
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
// expression or statement reads (subqueries included).
func jsonTableExprReferences(expr interface{}) (map[string]bool, map[string]bool) {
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
	if err := unmarshalJSONLossless(text, &v); err != nil {
		if reason, pos, ok := jsonSyntaxError(text); ok {
			return nil, fmt.Errorf("Invalid JSON text in argument 1 to function json_table: \"%s\" at position %d.", reason, pos) //nolint:staticcheck // MySQL's message (3141)
		}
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
		case seg == "*" || seg == memberWildcard:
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
			arr, ok := cur.([]interface{})
			n := 1 // a scalar is a one-element array
			if ok {
				n = len(arr)
			}
			idx, isIdx := jsonArrayIndex(seg, n)
			if !isIdx {
				if lo, hi, isRange, empty := jsonArrayRange(seg, n); isRange && !empty {
					if !ok {
						walk(cur, segs[1:])
						return
					}
					for _, e := range arr[lo : hi+1] {
						walk(e, segs[1:])
					}
				}
				return
			}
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
				if e, exists := obj[jsonPathMemberKey(seg)]; exists {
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
	// MySQL's errors of ERROR ON EMPTY / ERROR ON ERROR.
	onClause := func(cl query.JSONTableOnClause, what error) (interface{}, error) {
		switch cl.Kind {
		case "ERROR":
			return nil, what
		case "DEFAULT":
			var d interface{}
			if err := unmarshalJSONLossless(cl.Default, &d); err != nil {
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
	scalarErr := fmt.Errorf("Can't store an array or an object in the scalar JSON_TABLE column '%s'", col.Name) //nolint:staticcheck // MySQL's message (3666)
	switch {
	case len(ms) == 0:
		return onClause(col.OnEmpty, fmt.Errorf("Missing value for JSON_TABLE column '%s'", col.Name)) //nolint:staticcheck // MySQL's message (3665)
	case len(ms) > 1:
		return onClause(col.OnError, scalarErr)
	}
	switch ms[0].(type) {
	case map[string]interface{}, []interface{}:
		if !strings.EqualFold(jsonTableBaseType(col.Type), "JSON") {
			return onClause(col.OnError, scalarErr)
		}
	}
	if target := jsonTableCastTarget(col.Type, ms[0]); target != "" {
		return onClause(col.OnError, fmt.Errorf("Invalid JSON value for CAST to %s from column %s at row %d", target, col.Name, ordinal)) //nolint:staticcheck // MySQL's message (3156)
	}
	val, err := jsonTableConvert(ms[0], col.Type)
	if err != nil {
		return onClause(col.OnError, fmt.Errorf("Value is out of range for JSON_TABLE's column '%s'", col.Name)) //nolint:staticcheck // MySQL's message (3669)
	}
	return val, nil
}

// jsonTableBaseType is a JSON_TABLE column type's name without its
// length and attributes.
func jsonTableBaseType(sqlType string) string {
	base := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	return base
}

// jsonTableCastTarget is MySQL's CAST type name (INTEGER, DECIMAL, DOUBLE)
// when a JSON string is no number of a numeric column's kind (3156,
// '12abc' or '1e2' for an INT), else "".
func jsonTableCastTarget(sqlType string, v interface{}) string {
	str, ok := v.(string)
	if !ok {
		return ""
	}
	text := strings.TrimSpace(str)
	switch jsonTableBaseType(sqlType) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT", "BOOL", "BOOLEAN", "SERIAL":
		digits := strings.TrimLeft(text, "+-")
		if digits == "" || strings.Trim(digits, "0123456789") != "" || len(text)-len(digits) > 1 {
			return "INTEGER"
		}
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return "DECIMAL"
		}
	case "FLOAT", "DOUBLE", "REAL":
		if _, err := strconv.ParseFloat(text, 64); err != nil {
			return "DOUBLE"
		}
	}
	return ""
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
		// MySQL's canonical text ({"d": "x"}), as JSON columns store it.
		return canonicalJSONText(string(b)), nil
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
