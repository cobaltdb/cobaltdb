package query

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// MySQL embeds a JSON-typed argument of JSON_OBJECT and JSON_ARRAY as JSON
// and any other string as a JSON string: JSON_OBJECT('a', JSON_ARRAY(1))
// is {"a": [1]}, JSON_OBJECT('a', '[1]') is {"a": "[1]"}. The engine keeps
// JSON as text, so the type comes from the argument's expression.

// JSONText is a JSON document passed where JSON values stay JSON; it
// marshals as the document (as a string when it is not valid JSON).
type JSONText string

// MarshalJSON writes the document itself.
func (t JSONText) MarshalJSON() ([]byte, error) {
	if json.Valid([]byte(t)) {
		return []byte(t), nil
	}
	return json.Marshal(string(t))
}

// JSONColumnEvaluator is implemented by evaluators that know which column
// references hold JSON columns.
type JSONColumnEvaluator interface {
	IsJSONColumn(table, column string) bool
}

// JSONNumberTextEvaluator is implemented by evaluators that can return
// the JSON text a document holds for a number at a path (1, 2.0, 1.50),
// so an extracted number is embedded in JSON as written.
type JSONNumberTextEvaluator interface {
	JSONNumberText(doc interface{}, path string) (string, bool)
}

// extractedNumberText is the written JSON text of the number an
// extraction (j->'$.k', JSON_EXTRACT(j, '$.k')) returned.
func extractedNumberText(e Expression, v interface{}, ev Evaluator) (JSONText, bool) {
	switch v.(type) {
	case float64, int64, int, Decimal:
	default:
		return "", false
	}
	ne, ok := ev.(JSONNumberTextEvaluator)
	if !ok {
		return "", false
	}
	var docExpr Expression
	var path string
	switch x := e.(type) {
	case *JSONPathExpr:
		if x.AsText {
			return "", false
		}
		docExpr, path = x.Column, x.Path
	case *FunctionCall:
		if !strings.EqualFold(x.Name, "JSON_EXTRACT") || len(x.Args) != 2 {
			return "", false
		}
		lit, isLit := x.Args[1].(*StringLiteral)
		if !isLit {
			return "", false
		}
		docExpr, path = x.Args[0], lit.Value
	default:
		return "", false
	}
	doc, err := docExpr.Evaluate(ev)
	if err != nil || doc == nil {
		return "", false
	}
	text, ok := ne.JSONNumberText(doc, path)
	if !ok {
		return "", false
	}
	return JSONText(text), true
}

// JSONColumnKindEvaluator is implemented by evaluators that also know
// which column references hold JSON extractions of a derived result: kind
// 1 is a JSON column (its values are JSON text), 2 a column of extracted
// values (a string is a JSON string), 0 neither.
type JSONColumnKindEvaluator interface {
	JSONColumnKind(table, column string) int
}

// JSONColumnsInUseEvaluator is implemented by evaluators that know whether
// any table has a JSON column, so comparisons of plain columns look their
// type up only then.
type JSONColumnsInUseEvaluator interface {
	JSONColumnsInUse() bool
}

// TemporalJSONEvaluator is implemented by evaluators that know which
// expressions are DATETIME, TIMESTAMP or TIME typed: MySQL embeds such a
// value in JSON with six fractional digits.
type TemporalJSONEvaluator interface {
	TemporalJSONValue(e Expression, v interface{}) (interface{}, bool)
}

// jsonTextFunctions return JSON documents as text. (JSON_EXTRACT and ->
// return decoded values, which marshal as themselves.)
var jsonTextFunctions = map[string]bool{
	"JSON_OBJECT": true, "JSON_ARRAY": true, "JSON_SET": true, "JSON_INSERT": true,
	"JSON_REPLACE": true, "JSON_REMOVE": true, "JSON_MERGE": true, "JSON_MERGE_PATCH": true,
	"JSON_MERGE_PRESERVE": true, "JSON_ARRAY_APPEND": true, "JSON_ARRAY_INSERT": true,
	"JSON_KEYS": true, "JSON_ARRAYAGG": true, "JSON_OBJECTAGG": true,
}

// JSONTypedSyntax reports an expression whose syntax gives it MySQL's JSON
// type: a JSON-returning function (JSON_OBJECT, JSON_ARRAYAGG, ...) or
// CAST AS JSON. Column references need an evaluator (jsonTypedExpr).
func JSONTypedSyntax(e Expression) bool {
	if a, ok := e.(*AliasExpr); ok {
		e = a.Expr
	}
	return jsonTypedExpr(e, nil)
}

// jsonTypedExpr reports whether e has MySQL's JSON type.
func jsonTypedExpr(e Expression, ev Evaluator) bool {
	switch x := e.(type) {
	case *CaseExpr:
		// A CASE whose results are all JSON (or NULL) is JSON.
		found := false
		for _, w := range x.Whens {
			if _, null := w.Result.(*NullLiteral); null {
				continue
			}
			if !jsonTypedExpr(w.Result, ev) {
				return false
			}
			found = true
		}
		if x.Else != nil {
			if _, null := x.Else.(*NullLiteral); !null {
				if !jsonTypedExpr(x.Else, ev) {
					return false
				}
				found = true
			}
		}
		return found
	case *FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IF", "IFNULL", "COALESCE":
			args := x.Args
			if strings.EqualFold(x.Name, "IF") {
				if len(args) != 3 {
					return false
				}
				args = args[1:]
			}
			found := false
			for _, a := range args {
				if _, null := a.(*NullLiteral); null {
					continue
				}
				if !jsonTypedExpr(a, ev) {
					return false
				}
				found = true
			}
			return found
		}
		return jsonTextFunctions[strings.ToUpper(x.Name)]
	case *CastExpr:
		return strings.EqualFold(x.TypeName, "JSON")
	case *WindowExpr:
		return jsonTextFunctions[strings.ToUpper(x.Function)] // JSON_ARRAYAGG(x) OVER (...)
	case *SubqueryExpr:
		// (SELECT JSON_ARRAYAGG(x) FROM t) is JSON.
		return x.Query != nil && len(x.Query.Columns) == 1 && JSONTypedSyntax(x.Query.Columns[0])
	case *Identifier:
		je, ok := ev.(JSONColumnEvaluator)
		return ok && je.IsJSONColumn("", x.Name)
	case *QualifiedIdentifier:
		je, ok := ev.(JSONColumnEvaluator)
		return ok && je.IsJSONColumn(x.Table, x.Column)
	}
	return false
}

// embedJSONArguments marks the JSON-typed values of a JSON_OBJECT (value
// positions) or JSON_ARRAY call so they are embedded as JSON.
func embedJSONArguments(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	var first, step int
	switch strings.ToUpper(name) {
	case "JSON_ARRAY":
		first, step = 0, 1
	case "JSON_OBJECT":
		first, step = 1, 2
	case "MEMBER_OF":
		// The value: a JSON-typed one is a document, a binary string
		// MySQL's opaque value (0x41 MEMBER OF ('["A"]') is 0).
		if len(args) > 0 && len(exprs) > 0 {
			args[0] = JSONArgument(exprs[0], args[0], ev)
		}
		return
	case "JSON_SET", "JSON_INSERT", "JSON_REPLACE", "JSON_ARRAY_APPEND", "JSON_ARRAY_INSERT":
		// The values of (path, value) pairs: a JSON-typed value is
		// embedded as JSON, a string stays a JSON string.
		first, step = 2, 2
	default:
		return
	}
	for i := first; i < len(args) && i < len(exprs); i += step {
		args[i] = JSONArgument(exprs[i], args[i], ev)
		// A double from 1e15 up is written in MySQL's exponent form
		// (JSON_ARRAY(1e20) is [1e20]); json.Marshal wrote every digit.
		// An integer literal past BIGINT is a DECIMAL and keeps its digits.
		if f, ok := args[i].(float64); ok && !math.IsInf(f, 0) && !math.IsNaN(f) && math.Abs(f) >= 1e15 {
			if n, isLit := exprs[i].(*NumberLiteral); isLit && BigIntegerLiteral(n.Raw) {
				args[i] = JSONText(n.Raw)
			} else {
				args[i] = JSONText(MySQLDoubleText(f))
			}
		}
	}
}

// jsonTextStringFunctions read a JSON extraction argument (j->'$.k',
// JSON_EXTRACT) as its JSON text, as MySQL converts a JSON value to a
// string: LENGTH(j->'$.k') of "v" is 3 and CONCAT gives '"v"'.
var jsonTextStringFunctions = map[string]bool{
	"LENGTH": true, "CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "OCTET_LENGTH": true,
	"BIT_LENGTH": true, "CONCAT": true, "CONCAT_WS": true, "UPPER": true, "LOWER": true,
	"UCASE": true, "LCASE": true, "TRIM": true, "LTRIM": true, "RTRIM": true,
	"SUBSTRING": true, "SUBSTR": true, "MID": true, "LEFT": true, "RIGHT": true,
	"REPLACE": true, "REVERSE": true, "LPAD": true, "RPAD": true, "INSTR": true,
	"LOCATE": true, "REPEAT": true, "HEX": true, "MD5": true, "SHA1": true, "SHA": true,
	"SHA2": true, "TO_BASE64": true, "ASCII": true, "ORD": true,
}

// jsonExtractionsAsText rewrites the JSON extraction arguments of a string
// function to their JSON text (strings quoted, booleans true/false,
// objects and arrays in MySQL's canonical form); numbers stay numbers.
func jsonExtractionsAsText(name string, exprs []Expression, args []interface{}) {
	if !jsonTextStringFunctions[strings.ToUpper(name)] {
		return
	}
	hex := strings.EqualFold(name, "HEX")
	for i := 0; i < len(args) && i < len(exprs); i++ {
		args[i] = JSONExtractionText(exprs[i], args[i])
		if n, isInt := args[i].(int64); isInt && hex && jsonOperandKind(exprs[i]) == 2 {
			// HEX reads the JSON text too: HEX(j->'$.k') of 1 is '31'.
			args[i] = strconv.FormatInt(n, 10)
		}
	}
}

// jsonDocumentArguments lists the arguments of JSON functions that read a
// JSON document: a JSON extraction there is passed as its JSON text, so a
// JSON string stays a string (JSON_TYPE(j->'$.k') of "2" is STRING, not
// INTEGER, and of "x" no longer fails as invalid JSON). -1 means every
// argument.
var jsonDocumentArguments = map[string][]int{
	"JSON_TYPE": {0}, "JSON_VALUE": {0}, "JSON_LENGTH": {0}, "JSON_KEYS": {0}, "JSON_VALID": {0},
	"JSON_DEPTH": {0}, "JSON_PRETTY": {0}, "JSON_STORAGE_SIZE": {0},
	"JSON_CONTAINS": {0, 1}, "JSON_CONTAINS_PATH": {0}, "JSON_OVERLAPS": {0, 1},
	"JSON_EXTRACT": {0}, "JSON_SEARCH": {0}, "JSON_SET": {0}, "JSON_INSERT": {0},
	"JSON_REPLACE": {0}, "JSON_REMOVE": {0}, "JSON_ARRAY_APPEND": {0},
	"JSON_ARRAY_INSERT": {0}, "JSON_MERGE": {-1}, "JSON_MERGE_PRESERVE": {-1},
	"JSON_MERGE_PATCH": {-1},
}

// jsonExtractionsAsDocuments rewrites the JSON extraction arguments a JSON
// function reads as documents to their JSON text (jsonDocumentArguments).
func jsonExtractionsAsDocuments(name string, exprs []Expression, args []interface{}) {
	positions, ok := jsonDocumentArguments[strings.ToUpper(name)]
	if !ok {
		return
	}
	for i := 0; i < len(args) && i < len(exprs); i++ {
		if positions[0] != -1 && !containsInt(positions, i) || args[i] == nil || jsonOperandKind(exprs[i]) != 2 {
			continue
		}
		if s, isString := JSONExtractionText(exprs[i], args[i]).(string); isString {
			args[i] = s
		}
	}
	if strings.EqualFold(name, "JSON_VALID") && len(args) > 0 && len(exprs) > 0 && args[0] != nil && (jsonTypedExpr(exprs[0], nil) || jsonOperandKind(exprs[0]) == 2) {
		// A JSON-typed value is valid JSON whatever its Go form (an
		// extracted number, CAST(1 AS JSON)): MySQL's JSON_VALID is 1.
		args[0] = "true"
	}
	if (strings.EqualFold(name, "JSON_PRETTY") || strings.EqualFold(name, "JSON_VALUE") && len(args) == 2) && len(args) > 0 && len(exprs) > 0 && jsonTypedExpr(exprs[0], nil) {
		// A JSON function's document keeps its numbers' types (a DECIMAL's
		// scale); a string argument is parsed, so its numbers are read as
		// MySQL reads JSON text.
		if s, isString := args[0].(string); isString {
			args[0] = JSONText(s)
		}
	}
}

func containsInt(list []int, n int) bool {
	for _, x := range list {
		if x == n {
			return true
		}
	}
	return false
}

// JSONExtractionText is v, the value of e, as JSON text when e is a JSON
// extraction (strings quoted, booleans true/false, objects and arrays in
// MySQL's canonical form; numbers unchanged), as MySQL converts a JSON
// value to a string; other values are returned as given.
func JSONExtractionText(e Expression, v interface{}) interface{} {
	if v == nil || jsonOperandKind(e) != 2 {
		return v
	}
	switch x := v.(type) {
	case int64, int:
		return v
	case float64:
		// An extracted number decoded as a float64 is a JSON double:
		// its JSON text keeps the ".0" (CONCAT(j->'$.a') of 2.0 is '2.0').
		return MySQLJSONDoubleText(x)
	case JSONText:
		if jv, ok := decodeJSONText(string(x)); ok {
			if _, null := jv.(jsonNull); null {
				return "null"
			}
			if t, ok := MySQLJSONText(jv); ok {
				return t
			}
		}
		return v
	case fmt.Stringer:
		v = x.String()
	}
	if t, ok := MySQLJSONText(v); ok {
		return t
	}
	return v
}

// JSONArgument returns v, the value of e, as a JSONText when e is
// JSON-typed, so it is embedded as JSON (JSON_ARRAYAGG, JSON_OBJECTAGG).
func JSONArgument(e Expression, v interface{}, ev Evaluator) interface{} {
	if v == nil {
		return v
	}
	if b, ok := v.(bool); ok && choosesValue(e) {
		// CASE/IF/COALESCE/... are no boolean functions: their TRUE is
		// the integer 1 (JSON_ARRAY(CASE WHEN b THEN TRUE ELSE 1 END)
		// is [1]).
		if b {
			return int64(1)
		}
		return int64(0)
	}
	if t, ok := extractedNumberText(e, v, ev); ok {
		return t // an extracted number as the document writes it (1, 2.0)
	}
	if !jsonTypedExpr(e, ev) {
		if t, ok := jsonGeometryValue(e, v, ev); ok {
			return JSONText(t) // a geometry: its GeoJSON
		}
		if t, ok := jsonOpaqueValue(e, v, ev); ok {
			return t // a binary string: MySQL's opaque value
		}
		if te, ok := ev.(TemporalJSONEvaluator); ok {
			if t, ok := te.TemporalJSONValue(e, v); ok {
				return t
			}
		}
		if f, whole := wholeNumber(v); whole && approximateExpr(e, ev, 0) {
			// A DOUBLE is written with ".0" when whole, as MySQL embeds
			// it: JSON_OBJECT('a', double_col) of 2 is {"a": 2.0} (a
			// DOUBLE column may hold the value as an integer).
			return JSONText(MySQLJSONDoubleText(f))
		}
		if f, isFloat := v.(float64); isFloat && f != 0 && math.Abs(f) < 1e-6 && approximateExpr(e, ev, 0) {
			// MySQL writes a small double in fixed notation down to
			// 1e-15 ([0.0000001]); the JSON encoder's exponent form
			// (1e-7) started below 1e-6.
			return JSONText(MySQLJSONDoubleText(f))
		}
		return decimalJSONValue(e, v, ev)
	}
	switch x := v.(type) {
	case string:
		return JSONText(x)
	case []byte:
		return JSONText(x)
	case interface{ String() string }:
		return JSONText(x.String())
	}
	return v
}

// wholeNumber is v as a float64 when it is an integer or a whole float.
func wholeNumber(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, x == math.Trunc(x) && !math.IsInf(x, 0)
	case int64:
		return float64(x), true
	}
	return 0, false
}

// StoredDecimalText is the text MySQL stores for v, the value of a
// DECIMAL-typed e, in a string column: its scale ('1.500' for a
// DECIMAL(8,3) 1.5), an AVG its internal fraction in nine-digit words,
// truncated ('-0.375000000'). ok is false for other expressions.
func StoredDecimalText(e Expression, v interface{}, ev Evaluator) (string, bool) {
	if ApproximateExpr(e, ev) {
		return "", false
	}
	if zeroDecimalResult(e, v) {
		if _, ok := decimalScaleOf(e, ev); ok {
			return "0", true
		}
	}
	inner := e
	if a, ok := inner.(*AliasExpr); ok {
		inner = a.Expr
	}
	if nl, ok := inner.(*NumberLiteral); ok && nl.Source != nil {
		inner = nl.Source
	}
	if text, ok := temporalArithmeticText(inner, v, ev); ok {
		return text, true // DATETIME(3) + 0: '20240229123000.123000'
	}
	division := false
	switch x := inner.(type) {
	case *BinaryExpr:
		division = x.Operator == TokenSlash
	case *FunctionCall:
		division = strings.EqualFold(x.Name, "AVG")
	}
	if division {
		// A quotient keeps its internal fraction, nine-digit words,
		// truncated: i / 3 stores '1.666666666'.
		sc, ok := decimalScaleOf(inner, ev)
		if !ok || sc <= 0 {
			return "", false
		}
		digits := (sc + 8) / 9 * 9
		switch x := v.(type) {
		case Decimal:
			if r := x.Rat(); r != nil {
				return truncateRat(r, digits).FloatString(digits), true
			}
		case float64:
			text := strconv.FormatFloat(x, 'f', digits+3, 64)
			return text[:len(text)-3], true
		case int64:
			return new(big.Rat).SetInt64(x).FloatString(digits), true
		}
		return "", false
	}
	if t, ok := decimalJSONValue(e, v, ev).(JSONText); ok {
		return string(t), true
	}
	return "", false
}

// zeroDecimalResult reports a zero v computed by - * / % MOD or AVG.
// MySQL's decimal subtraction, multiplication, division and AVG make a
// zero result with no fraction digits (decimal_make_zero), so it is 0 in
// JSON and in string columns: JSON_ARRAY(1.5 - 1.5) is [0], while
// 0.00 + 0 keeps its scale.
func zeroDecimalResult(e Expression, v interface{}) bool {
	switch x := v.(type) {
	case float64:
		if x != 0 {
			return false
		}
	case int64:
		if x != 0 {
			return false
		}
	case int:
		if x != 0 {
			return false
		}
	case Decimal:
		if r := x.Rat(); r == nil || r.Sign() != 0 {
			return false
		}
	default:
		return false
	}
	if a, ok := e.(*AliasExpr); ok {
		e = a.Expr
	}
	if nl, ok := e.(*NumberLiteral); ok && nl.Source != nil {
		e = nl.Source
	}
	switch x := e.(type) {
	case *BinaryExpr:
		switch x.Operator {
		case TokenMinus, TokenStar, TokenSlash, TokenPercent:
			return true
		}
	case *FunctionCall:
		return strings.EqualFold(x.Name, "AVG") || strings.EqualFold(x.Name, "MOD")
	}
	return false
}

// decimalJSONValue returns v, the value of e, as a JSON number written with
// its DECIMAL scale when e is DECIMAL-typed, as MySQL embeds a DECIMAL in
// JSON: JSON_OBJECT('k', price) of a DECIMAL(10,2) 10.5 is {"k": 10.50}.
// AVG is left alone (MySQL's JSON form of its result follows other rules).
func decimalJSONValue(e Expression, v interface{}, ev Evaluator) interface{} {
	switch v.(type) {
	case float64, int64, int, Decimal:
		// A Decimal (a DECIMAL value past 15 digits) keeps its scale too:
		// JSON_ARRAY of a DECIMAL(17,4) 1234691346912.4690 dropped the 0.
	default:
		return v
	}
	if fc, ok := e.(*FunctionCall); ok && strings.EqualFold(fc.Name, "UNIX_TIMESTAMP") && v == int64(0) {
		return v // of a text naming no date-time: JSON_ARRAY(UNIX_TIMESTAMP('abc')) is [0]
	}
	if zeroDecimalResult(e, v) && !ApproximateExpr(e, ev) {
		if _, ok := decimalScaleOf(e, ev); ok {
			return int64(0)
		}
	}
	avg := e
	if nl, ok := avg.(*NumberLiteral); ok && nl.Source != nil {
		avg = nl.Source // a substituted aggregate
	}
	if fc, ok := avg.(*FunctionCall); ok && strings.EqualFold(fc.Name, "AVG") {
		// MySQL embeds AVG's internal value, whose fraction fills
		// nine-digit words: JSON_ARRAY(AVG(int_col)) is [2.150000000].
		if d, isDec := v.(Decimal); isDec {
			// An exact AVG (past a double's digits) in the same words.
			if sc, ok := decimalScaleOf(avg, ev); ok && sc > 0 {
				if r := d.Rat(); r != nil {
					return JSONText(r.FloatString((sc + 8) / 9 * 9))
				}
			}
			return v
		}
		f, isFloat := v.(float64)
		if !isFloat {
			return v
		}
		if sc, ok := decimalScaleOf(avg, ev); ok && sc > 0 {
			// Truncated, as MySQL's decimal division: 5/3 is 1.666666666.
			digits := (sc + 8) / 9 * 9
			text := strconv.FormatFloat(f, 'f', digits+3, 64)
			return JSONText(text[:len(text)-3])
		}
		return v
	}
	if t, ok := jsonExactDecimal(e, ev); ok {
		return t // a division: its exact, truncated digits
	}
	if t, ok := chosenBranchDecimalJSON(e, v, ev); ok {
		return t
	}
	if t, ok := DecimalText(e, v, ev).(string); ok {
		return JSONText(t)
	}
	return v
}

// choosesValue reports an expression returning one of its arguments
// (CASE, IF, IFNULL, COALESCE, NULLIF, GREATEST, LEAST), whose type is
// never MySQL's boolean.
func choosesValue(e Expression) bool {
	switch x := e.(type) {
	case *CaseExpr:
		return true
	case *AliasExpr:
		return choosesValue(x.Expr)
	case *FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IF", "IFNULL", "COALESCE", "NULLIF", "GREATEST", "LEAST":
			return true
		}
	}
	return false
}

// chosenBranchDecimalJSON writes an IF/CASE value with the scale of the
// branch it came from, as MySQL embeds it: JSON_ARRAY(IF(a, 1, 2.50))
// is [1] or [2.50], CASE ... THEN b ELSE -1 END of a DECIMAL(8,2) -3
// is [-3.00]. A DOUBLE branch makes the result a DOUBLE.
func chosenBranchDecimalJSON(e Expression, v interface{}, ev Evaluator) (interface{}, bool) {
	var branches []Expression
	switch x := e.(type) {
	case *FunctionCall:
		if !strings.EqualFold(x.Name, "IF") || len(x.Args) != 3 {
			return nil, false
		}
		branches = x.Args[1:]
	case *CaseExpr:
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
	default:
		return nil, false
	}
	var f float64
	switch n := v.(type) {
	case float64:
		f = n
	case int64:
		f = float64(n)
	default:
		return nil, false
	}
	if f == 0 || math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) >= 1e15 {
		return nil, false // a zero DECIMAL is 0 in JSON
	}
	for _, b := range branches {
		if ApproximateExpr(b, ev) {
			return nil, false
		}
	}
	branch, err := chosenBranch(ev, e, 0)
	if err != nil || branch == e {
		return nil, false
	}
	sc, ok := decimalScaleOf(branch, ev)
	if !ok || sc <= 0 || sc > 30 {
		return nil, false
	}
	t, ok := DecimalFloatText(f, sc)
	if !ok {
		return nil, false
	}
	return JSONText(t), true
}
