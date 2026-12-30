package query

import (
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
)

// MySQL compares a JSON value with another value as JSON: the other
// operand becomes a JSON value (a string a JSON string, a number a JSON
// number, TRUE/FALSE JSON booleans) and values of different JSON types
// order by type - BOOLEAN > ARRAY > OBJECT > STRING > numbers > null - so
// JSON 'true' = 1 is false and JSON "v" > 0 is true. Values of one type
// compare naturally (strings by bytes, arrays element by element).
//
// The JSON operands recognized here are those whose type the syntax
// shows: col->'$.p', JSON_EXTRACT, the JSON-returning functions and
// CAST(... AS JSON). A plain JSON column reference is compared as before.

// jsonOperandKind: 0 not JSON, 1 JSON text (a document), 2 an extracted
// value (a Go string is a JSON string).
func jsonOperandKind(e Expression) int {
	switch x := e.(type) {
	case *JSONPathExpr:
		if !x.AsText {
			return 2
		}
	case *FunctionCall:
		name := strings.ToUpper(x.Name)
		if name == "JSON_EXTRACT" {
			return 2
		}
		if jsonTextFunctions[name] {
			return 1
		}
	case *CastExpr:
		if strings.EqualFold(x.TypeName, "JSON") {
			return 1
		}
	}
	return 0
}

// jsonComparison evaluates left op right as a JSON comparison when an
// operand is JSON; handled is false otherwise.
func jsonComparison(ev Evaluator, op TokenType, le, re Expression, left, right interface{}) (result interface{}, handled bool) {
	lk, rk := jsonOperandKind(le), jsonOperandKind(re)
	if lk == 0 && rk == 0 {
		// A JSON column compared with a non-JSON value is a JSON
		// comparison in MySQL too: j < 1 is false for an object (objects
		// sort after numbers) and j = 'x' is true for the JSON string "x".
		if !jsonColumnsInUse(ev) {
			return nil, false
		}
		if lk, rk = jsonColumnKind(ev, le), jsonColumnKind(ev, re); lk == 0 && rk == 0 {
			return nil, false
		}
	}
	// The other side may be a JSON column (j = CAST('{...}' AS JSON)).
	if lk == 0 {
		lk = jsonColumnKind(ev, le)
	} else if rk == 0 {
		rk = jsonColumnKind(ev, re)
	}
	if lk == 0 {
		left = jsonTemporalOperand(ev, le, left)
	}
	if rk == 0 {
		right = jsonTemporalOperand(ev, re, right)
	}
	return jsonCompareKinds(op, lk, rk, left, right)
}

// jsonTemporal is a DATE, TIME or DATETIME value compared with JSON: MySQL
// converts it to a JSON value of its temporal type, which sorts after
// every other JSON type but opaque ones (DATETIME > TIME > DATE >
// BOOLEAN), so d >= j holds for any document j. Rank 9 is an opaque
// value (a binary string), compared by its bytes.
type jsonTemporal struct {
	rank int
	text string
}

// jsonTemporalOperand is v as a jsonTemporal when e is DATE/DATETIME/
// TIMESTAMP/TIME-typed, else v.
func jsonTemporalOperand(ev Evaluator, e Expression, v interface{}) interface{} {
	if v == nil {
		return v
	}
	// A binary string (0x41, _binary 'a', CAST AS BINARY) is an opaque
	// JSON value, which sorts after every other type: 0x41 >= j holds.
	_, hex := IsHexLiteral(e)
	if be, ok := ev.(BinaryStringEvaluator); hex || ok && be.IsBinaryString(e) {
		switch x := v.(type) {
		case []byte:
			return jsonTemporal{rank: 9, text: string(x)}
		case string:
			return jsonTemporal{rank: 9, text: x}
		}
	}
	te, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return v
	}
	text, isText := textArgument(v)
	if !isText {
		return v
	}
	switch te.TemporalType(e, v) {
	case "DATE":
		return jsonTemporal{rank: 6, text: text}
	case "TIME":
		return jsonTemporal{rank: 7, text: text}
	case "DATETIME", "TIMESTAMP":
		return jsonTemporal{rank: 8, text: text}
	}
	return v
}

// jsonCompareKinds compares left and right as JSON values of kinds lk and
// rk (0: a value converted to JSON, a boolean as true/false).
func jsonCompareKinds(op TokenType, lk, rk int, left, right interface{}) (result interface{}, handled bool) {
	if left == nil || right == nil {
		if op == TokenNullSafeEq {
			return left == nil && right == nil, true
		}
		return nil, true
	}
	a, ok := toJSONValue(left, lk)
	if !ok {
		return nil, false
	}
	b, ok := toJSONValue(right, rk)
	if !ok {
		return nil, false
	}
	c, ordered := compareJSONValues(a, b)
	switch op {
	case TokenEq, TokenNullSafeEq:
		return ordered && c == 0, true
	case TokenNeq:
		return !ordered || c != 0, true
	case TokenLt:
		return ordered && c < 0, true
	case TokenLte:
		return ordered && c <= 0, true
	case TokenGt:
		return ordered && c > 0, true
	case TokenGte:
		return ordered && c >= 0, true
	}
	return nil, false
}

// toJSONValue converts an operand's value to a decoded JSON value.
func toJSONValue(v interface{}, kind int) (interface{}, bool) {
	if t, ok := v.(JSONText); ok {
		return decodeJSONForCompare(string(t))
	}
	switch x := v.(type) {
	case jsonTemporal:
		return x, true
	case map[string]interface{}, []interface{}:
		// Decoded documents hold JSON integers as int64 (and doubles as
		// float64): compare numbers as float64, integers past 2^53 exactly.
		return jsonNumbersAsFloats(x), true
	case bool, float64:
		return x, true
	case int64:
		return jsonIntValue(x), true
	case uint64:
		return jsonUintValue(x), true
	case int:
		return jsonIntValue(int64(x)), true
	case time.Time:
		return x.Format("2006-01-02 15:04:05"), true
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	case fmt.Stringer:
		s = x.String()
	default:
		return nil, false
	}
	if kind == 1 {
		return decodeJSONForCompare(s)
	}
	return s, true // a SQL string, or an extracted JSON string
}

// jsonBigInt is a JSON integer a float64 cannot hold exactly (past 2^53):
// compared exactly, so 9007199254740995 is not 9007199254740996, as in
// MySQL's binary JSON. Other numbers are float64.
type jsonBigInt int64

// jsonBigUint keeps unsigned JSON integers past the exact float64 range.
type jsonBigUint uint64

// jsonIntValue is an integer as a comparable JSON number.
func jsonIntValue(i int64) interface{} {
	if i > 1<<53 || i < -(1<<53) {
		return jsonBigInt(i)
	}
	return float64(i)
}

func jsonUintValue(i uint64) interface{} {
	if i > 1<<53 {
		return jsonBigUint(i)
	}
	return float64(i)
}

// decodeJSONForCompare decodes JSON text keeping integers past 2^53
// exact (decodeJSONText reads every number as a float64).
func decodeJSONForCompare(s string) (interface{}, bool) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil || dec.Decode(new(interface{})) != io.EOF {
		return nil, false
	}
	if v == nil {
		return jsonNull{}, true
	}
	return jsonNumbersAsFloats(v), true
}

// compareJSONNumbers orders two JSON numbers (float64 or jsonBigInt).
func compareJSONNumbers(a, b interface{}) int {
	if x, ok := a.(jsonBigInt); ok {
		if y, ok := b.(jsonBigInt); ok {
			return compareInt64s(int64(x), int64(y))
		}
	}
	return jsonNumberBig(a).Cmp(jsonNumberBig(b))
}

func jsonNumberBig(v interface{}) *big.Float {
	switch x := v.(type) {
	case jsonBigInt:
		return new(big.Float).SetInt64(int64(x))
	case jsonBigUint:
		return new(big.Float).SetUint64(uint64(x))
	case float64:
		return big.NewFloat(x)
	}
	return new(big.Float)
}

func compareInt64s(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// jsonNumbersAsFloats is v with its integer numbers as float64 (a copy
// when any is converted).
func jsonNumbersAsFloats(v interface{}) interface{} {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return jsonIntValue(i)
		}
		if u, err := strconv.ParseUint(string(x), 10, 64); err == nil {
			return jsonUintValue(u)
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return string(x)
	case int64:
		return jsonIntValue(x)
	case uint64:
		return jsonUintValue(x)
	case int:
		return jsonIntValue(int64(x))
	case []interface{}:
		out := make([]interface{}, len(x))
		for i, e := range x {
			out[i] = jsonNumbersAsFloats(e)
		}
		return out
	case map[string]interface{}:
		out := make(map[string]interface{}, len(x))
		for k, e := range x {
			out[k] = jsonNumbersAsFloats(e)
		}
		return out
	}
	return v
}

func decodeJSONText(s string) (interface{}, bool) {
	var v interface{}
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return nil, false
	}
	if v == nil {
		return jsonNull{}, true
	}
	return v, true
}

// jsonNull is a JSON null value (distinct from SQL NULL).
type jsonNull struct{}

// jsonTypeRank orders JSON types as MySQL does.
func jsonTypeRank(v interface{}) int {
	switch x := v.(type) {
	case nil, jsonNull:
		return 0
	case float64, jsonBigInt, jsonBigUint:
		return 1
	case string:
		return 2
	case map[string]interface{}:
		return 3
	case []interface{}:
		return 4
	case bool:
		return 5
	case jsonTemporal:
		return x.rank
	}
	return -1
}

// compareJSONValues compares two decoded JSON values (ordered is always
// true: objects are ordered by compareJSONObjects).
func compareJSONValues(a, b interface{}) (int, bool) {
	ra, rb := jsonTypeRank(a), jsonTypeRank(b)
	if ra != rb {
		if ra < rb {
			return -1, true
		}
		return 1, true
	}
	switch x := a.(type) {
	case float64:
		y, isFloat := b.(float64)
		if !isFloat {
			return compareJSONNumbers(a, b), true
		}
		switch {
		case x < y:
			return -1, true
		case x > y:
			return 1, true
		}
		return 0, true
	case jsonBigInt, jsonBigUint:
		return compareJSONNumbers(a, b), true
	case string:
		return strings.Compare(x, b.(string)), true
	case jsonTemporal:
		return strings.Compare(x.text, b.(jsonTemporal).text), true
	case bool:
		y := b.(bool)
		switch {
		case x == y:
			return 0, true
		case !x:
			return -1, true
		}
		return 1, true
	case []interface{}:
		y := b.([]interface{})
		for i := 0; i < len(x) && i < len(y); i++ {
			c, ok := compareJSONValues(x[i], y[i])
			if !ok || c != 0 {
				return c, ok
			}
		}
		return compareInts(len(x), len(y)), true
	case map[string]interface{}:
		return compareJSONObjects(x, b.(map[string]interface{})), true
	}
	return 0, true // two nulls
}

// compareJSONObjects orders two objects as MySQL compares them: the one
// with fewer members first, then member by member in MySQL's key order
// (shorter keys first, then bytes), keys before values. MySQL leaves the
// order of different objects unspecified; this is what 8.4 returns
// ({"a":5} < {"b":1} < {"a":1,"b":2}).
func compareJSONObjects(x, y map[string]interface{}) int {
	if c := compareInts(len(x), len(y)); c != 0 {
		return c
	}
	kx, ky := mysqlJSONKeyOrder(x), mysqlJSONKeyOrder(y)
	for i := range kx {
		if c := compareJSONKeys(kx[i], ky[i]); c != 0 {
			return c
		}
		if c, _ := compareJSONValues(x[kx[i]], y[ky[i]]); c != 0 {
			return c
		}
	}
	return 0
}

// mysqlJSONKeyOrder is the keys of an object in MySQL's storage order.
func mysqlJSONKeyOrder(m map[string]interface{}) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return compareJSONKeys(keys[i], keys[j]) < 0 })
	return keys
}

func compareJSONKeys(a, b string) int {
	if c := compareInts(len(a), len(b)); c != 0 {
		return c
	}
	return strings.Compare(a, b)
}

// sortJSONValues orders two JSON values as MySQL's sort keys do (ORDER
// BY, window ORDER BY): by type, scalars by value, and arrays and objects
// by their number of elements only (the same count is a tie).
func sortJSONValues(a, b interface{}) int {
	ra, rb := jsonTypeRank(a), jsonTypeRank(b)
	if ra != rb {
		return compareInts(ra, rb)
	}
	switch x := a.(type) {
	case []interface{}:
		return compareInts(len(x), len(b.([]interface{})))
	case map[string]interface{}:
		return compareInts(len(x), len(b.(map[string]interface{})))
	}
	c, _ := compareJSONValues(a, b)
	return c
}

func compareInts(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// JSONConditionValue is the truth value of a JSON operand used as a
// condition (WHERE, AND, OR, NOT): MySQL counts every JSON value true
// except the number 0, so JSON false, "", "0" and null are true. ok is
// false when e is not a JSON operand or v is SQL NULL.
func JSONConditionValue(e Expression, v interface{}) (int64, bool) {
	return jsonConditionValueKind(jsonOperandKind(e), v)
}

// jsonColumnsInUse reports whether some table has a JSON column (true when
// the evaluator cannot tell).
func jsonColumnsInUse(ev Evaluator) bool {
	if je, ok := ev.(JSONColumnsInUseEvaluator); ok {
		return je.JSONColumnsInUse()
	}
	return true
}

// jsonColumnKind is 1 when e references a JSON column, 2 when it
// references a derived column of JSON extractions, else 0.
func jsonColumnKind(ev Evaluator, e Expression) int {
	if ke, ok := ev.(JSONColumnKindEvaluator); ok {
		switch x := e.(type) {
		case *Identifier:
			return ke.JSONColumnKind("", x.Name)
		case *QualifiedIdentifier:
			return ke.JSONColumnKind(x.Table, x.Column)
		}
		return 0
	}
	je, ok := ev.(JSONColumnEvaluator)
	if !ok {
		return 0
	}
	switch x := e.(type) {
	case *Identifier:
		if je.IsJSONColumn("", x.Name) {
			return 1
		}
	case *QualifiedIdentifier:
		if je.IsJSONColumn(x.Table, x.Column) {
			return 1
		}
	}
	return 0
}

// jsonLogicalOperand is JSONConditionValue for an operand of NOT, AND or
// OR, where a JSON column reference counts too (looked up only for a bare
// column operand, which logical operators rarely have).
func jsonLogicalOperand(ev Evaluator, e Expression, v interface{}) (int64, bool) {
	kind := jsonOperandKind(e)
	if kind == 0 && v != nil {
		kind = jsonColumnKind(ev, e)
	}
	if kind == 0 && v != nil && jsonChoice(ev, e) {
		kind = 1
	}
	if t, ok := jsonConditionValueKind(kind, v); ok {
		return t, true
	}
	return temporalTruth(ev, e, v)
}

// jsonChoice reports COALESCE/IFNULL whose arguments are all JSON or
// NULL, whose result MySQL types JSON: WHERE COALESCE(j, NULL) holds for
// any document but the number 0.
func jsonChoice(ev Evaluator, e Expression) bool {
	fc, ok := e.(*FunctionCall)
	if !ok {
		return false
	}
	switch strings.ToUpper(fc.Name) {
	case "COALESCE", "IFNULL":
	default:
		return false
	}
	found := false
	for _, a := range fc.Args {
		if _, null := a.(*NullLiteral); null {
			continue
		}
		if jsonOperandKind(a) == 0 && jsonColumnKind(ev, a) == 0 && !jsonChoice(ev, a) {
			return false
		}
		found = true
	}
	return found
}

// temporalTruth reads a DATE/DATETIME/TIME-typed operand of a condition
// as its number, as MySQL does: TIME(3.14159) is 3, true (as text,
// '00:00:03.14159' had no leading number and was false); an ENUM or SET
// column and DAYNAME() too (EnumEvaluator).
func temporalTruth(ev Evaluator, e Expression, v interface{}) (int64, bool) {
	if !isTextValue(v) {
		return 0, false
	}
	ok := false
	var n interface{}
	if te, isTE := ev.(TemporalNumberEvaluator); isTE {
		n, ok = te.TemporalNumber(e, v)
	}
	if !ok {
		// An ENUM or SET column, or DAYNAME(), is its number: IF(e, ...)
		// of ENUM('0', 'b') is true for '0' (position 1).
		ee, isEE := ev.(EnumEvaluator)
		if !isEE {
			return 0, false
		}
		if n, ok = ee.EnumOrdinal(e, v); !ok || n == nil {
			return 0, false
		}
	}
	switch x := n.(type) {
	case int64:
		return boolTruth(x != 0), true
	case float64:
		return boolTruth(x != 0), true
	case Decimal:
		r := x.Rat()
		return boolTruth(r != nil && r.Sign() != 0), true
	}
	return 0, false
}

func boolTruth(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func jsonConditionValueKind(kind int, v interface{}) (int64, bool) {
	if kind == 0 || v == nil {
		return 0, false
	}
	j, ok := toJSONValue(v, kind)
	if !ok {
		return 0, false
	}
	if f, isNumber := j.(float64); isNumber && f == 0 {
		return 0, true
	}
	return 1, true
}

// JSONOperandKind reports whether e is a JSON operand (see
// jsonOperandKind): 0 no, 1 JSON text, 2 an extracted value.
func JSONOperandKind(e Expression) int { return jsonOperandKind(e) }

// CompareJSONOperands orders two non-NULL values of a JSON operand of
// the given kind by MySQL's JSON order (ORDER BY j->'$.k'); ok is false
// when they are not JSON values.
func CompareJSONOperands(a, b interface{}, kind int) (int, bool) {
	ja, ok := toJSONValue(a, kind)
	if !ok {
		return 0, false
	}
	jb, ok := toJSONValue(b, kind)
	if !ok {
		return 0, false
	}
	return sortJSONValues(ja, jb), true
}

// JSONSortPeerKey is a text equal for two values of a JSON operand of
// the given kind exactly when they compare equal (window ORDER BY peers:
// MySQL sorts arrays and objects by their size, but RANK() gives two
// different objects of one size different ranks).
func JSONSortPeerKey(v interface{}, kind int) (string, bool) {
	j, ok := toJSONValue(v, kind)
	if !ok {
		return "", false
	}
	if _, null := j.(jsonNull); null {
		return "\x00JZ", true
	}
	b, err := json.Marshal(j) // map keys sorted, numbers in one form
	if err != nil {
		return "", false
	}
	return "\x00J" + string(b), true
}

// JSONDocumentConditionValue is the truth value of a JSON document (a
// JSON column's value) used as a condition: true unless the number 0.
func JSONDocumentConditionValue(v interface{}) (int64, bool) {
	return jsonConditionValueKind(1, v)
}

// jsonIntCondition is the truth value of a JSON operand as the condition
// of IF or CASE WHEN, where MySQL reads the JSON value as a number: true
// is 1, numbers count by their value, strings by their leading number,
// and false, null, arrays and objects are 0. (WHERE, NOT, AND, OR and
// IS TRUE count every JSON value but the number 0 as true:
// JSONConditionValue.) IF(j, ...) of a JSON true was 0.
func jsonIntCondition(v interface{}, kind int) (int64, bool) {
	j, ok := toJSONValue(v, kind)
	if !ok {
		return 0, false
	}
	switch x := j.(type) {
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	case float64:
		if x != 0 {
			return 1, true
		}
		return 0, true
	case jsonBigInt, jsonBigUint:
		return 1, true // never 0
	case string:
		if f, ok := leadingNumber(x); ok && f != 0 {
			return 1, true
		}
		return 0, true
	}
	return 0, true // null, arrays, objects
}

// leadingNumber reads the number at the start of s (MySQL's string to
// number conversion: "12abc" is 12, "x" none).
func leadingNumber(s string) (float64, bool) {
	s = strings.TrimLeft(s, " \t\n\r")
	end := 0
	for end < len(s) {
		c := s[end]
		if (c >= '0' && c <= '9') || c == '.' || ((c == '-' || c == '+') && end == 0) || ((c == 'e' || c == 'E') && end > 0) {
			end++
			continue
		}
		break
	}
	for end > 0 {
		if f, err := strconv.ParseFloat(s[:end], 64); err == nil {
			return f, true
		}
		end--
	}
	return 0, false
}

// jsonCastNumber is a JSON value cast to a number as MySQL casts it: JSON
// null, arrays and objects are 0 and true/false 1/0 (CAST(j->'$.a' AS
// DECIMAL) of a JSON null was the text 'null'); a JSON number or string
// is its value. Other values are kept.
func jsonCastNumber(v interface{}) interface{} {
	switch x := v.(type) {
	case []interface{}, map[string]interface{}:
		return int64(0)
	case JSONText:
		t := strings.TrimSpace(string(x))
		switch {
		case t == "null" || strings.HasPrefix(t, "[") || strings.HasPrefix(t, "{"):
			return int64(0)
		case t == "true":
			return int64(1)
		case t == "false":
			return int64(0)
		case strings.HasPrefix(t, "\""):
			var s string
			if err := json.Unmarshal([]byte(t), &s); err == nil {
				return s
			}
		}
		return t
	}
	return v
}

// JSONChoice is jsonChoice for the catalog's WHERE.
func JSONChoice(ev Evaluator, e Expression) bool {
	return jsonChoice(ev, e)
}
