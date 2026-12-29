package query

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// JSON_VALUE(doc, path [RETURNING type] [on_empty] [on_error]), where
// on_empty / on_error are {NULL | ERROR | DEFAULT value} ON EMPTY|ERROR.
// A call with any clause is parsed into seven arguments, so every
// expression walker sees it as an ordinary function call and its SQL text
// parses back to the same call:
//
//	JSON_VALUE(doc, path, CAST(NULL AS type) | NULL,
//	           'NULL'|'ERROR'|'DEFAULT', empty default | NULL,
//	           'NULL'|'ERROR'|'DEFAULT', error default | NULL)

// jsonValueClauseArgs is the argument count of a JSON_VALUE with clauses.
const jsonValueClauseArgs = 7

// errJSONValueEmpty is MySQL's 3966 for ERROR ON EMPTY.
var errJSONValueEmpty = errors.New("No value was found by 'json_value' on the specified path.") //nolint:staticcheck // MySQL's message (3966)

// errJSONValueConversion is MySQL's 1690 for ERROR ON ERROR when the value
// does not convert to the RETURNING type.
func errJSONValueConversion(typeName string) error {
	return fmt.Errorf("%s value is out of range in 'json_value'", typeName)
}

// parseJSONValueClauses parses the clauses after JSON_VALUE's path; args
// holds the document and the path.
func (p *Parser) parseJSONValueClauses(args []Expression) ([]Expression, error) {
	var returning Expression = &NullLiteral{}
	if p.current().Type == TokenReturning {
		p.advance()
		cast, err := p.parseCastTarget(&NullLiteral{})
		if err != nil {
			return nil, err
		}
		if err := checkCastDecimal(cast, ""); err != nil {
			return nil, err
		}
		returning = cast
	}
	behavior := [2][2]Expression{
		{&StringLiteral{Value: "NULL"}, &NullLiteral{}},
		{&StringLiteral{Value: "NULL"}, &NullLiteral{}},
	}
	seen := -1
	for p.current().Type != TokenRParen && p.current().Type != TokenEOF {
		mode := strings.ToUpper(p.current().Literal)
		var def Expression = &NullLiteral{}
		switch mode {
		case "NULL", "ERROR":
			p.advance()
		case "DEFAULT":
			p.advance()
			v, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			def = v
		default:
			return nil, fmt.Errorf("expected NULL, ERROR or DEFAULT in JSON_VALUE, got %s", p.current().Literal)
		}
		if p.current().Type != TokenOn {
			return nil, fmt.Errorf("expected ON in JSON_VALUE, got %s", p.current().Literal)
		}
		p.advance()
		which := -1
		switch strings.ToUpper(p.current().Literal) {
		case "EMPTY":
			which = 0
		case "ERROR":
			which = 1
		}
		// ON EMPTY comes before ON ERROR, each at most once.
		if which <= seen {
			return nil, fmt.Errorf("expected EMPTY or ERROR in JSON_VALUE, got %s", p.current().Literal)
		}
		seen = which
		p.advance()
		behavior[which] = [2]Expression{&StringLiteral{Value: mode}, def}
	}
	return []Expression{args[0], args[1], returning,
		behavior[0][0], behavior[0][1], behavior[1][0], behavior[1][1]}, nil
}

// evalJSONValueClauses evaluates a JSON_VALUE call with clauses: the
// value at the path converted to the RETURNING type, with the ON EMPTY
// behavior when the path finds nothing and the ON ERROR one when the value
// does not convert.
func (e *FunctionCall) evalJSONValueClauses(ev Evaluator) (interface{}, error) {
	doc, path := e.Args[0], e.Args[1]
	cast, _ := e.Args[2].(*CastExpr)
	var v interface{}
	var err error
	if cast != nil && strings.EqualFold(cast.TypeName, "JSON") {
		extract := &FunctionCall{Name: "JSON_EXTRACT", Args: []Expression{doc, path}}
		if v, err = extract.Evaluate(ev); err != nil {
			if msg := err.Error(); strings.Contains(msg, "Invalid JSON text in argument") {
				return e.jsonValueBehavior(ev, 5, cast, errors.New(strings.Replace(msg, "function json_extract", "function json_value", 1)))
			}
			return nil, err
		}
		if v != nil {
			v = JSONExtractionText(extract, v)
		}
	} else if v, err = (&FunctionCall{Name: "JSON_VALUE_STRICT", Args: []Expression{doc, path}}).Evaluate(ev); err != nil {
		if strings.Contains(err.Error(), "Invalid JSON text in argument") {
			// A document that is not JSON text is an error ON ERROR
			// handles (NULL by default).
			return e.jsonValueBehavior(ev, 5, cast, err)
		}
		return nil, err
	}
	if v == nil {
		found, err := (&FunctionCall{Name: "JSON_CONTAINS_PATH", Args: []Expression{doc, &StringLiteral{Value: "one"}, path}}).Evaluate(ev)
		if err != nil || found == nil {
			return nil, err
		}
		if n, ok := found.(int64); ok && n == 0 || found == false {
			return e.jsonValueBehavior(ev, 3, cast, errJSONValueEmpty)
		}
		return nil, nil // a JSON null
	}
	if n, ok := v.(json.Number); ok {
		switch {
		case cast == nil || !jsonValueNumericType(cast.TypeName):
			v = JSONNumberValueText(n) // the number's JSON text: 2.0, 100.0
		default:
			if i, err := n.Int64(); err == nil {
				v = i
			} else if u, err := strconv.ParseUint(string(n), 10, 64); err == nil {
				v = u // 12345678901234567890 RETURNING UNSIGNED stays exact
			} else if f, err := n.Float64(); err == nil {
				v = f
			} else {
				v = string(n)
			}
		}
	} else if s, ok := v.(string); ok && cast != nil && jsonValueIntegerType(cast.TypeName) {
		if _, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err != nil && s != "true" && s != "false" {
			if _, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64); err != nil {
				// The JSON string "1.5" or "1e1" is no integer: MySQL's
				// conversion error (ON ERROR), not its leading digits.
				return e.jsonValueBehavior(ev, 5, cast, errJSONValueConversion(cast.TypeName))
			}
		}
	}
	if cast == nil || strings.EqualFold(cast.TypeName, "JSON") {
		return v, nil
	}
	out, ok := jsonValueConvert(ev, cast, v)
	if !ok {
		return e.jsonValueBehavior(ev, 5, cast, errJSONValueConversion(cast.TypeName))
	}
	return out, nil
}

// jsonValueBehavior applies the ON EMPTY (at 3) or ON ERROR (at 5) clause.
func (e *FunctionCall) jsonValueBehavior(ev Evaluator, at int, cast *CastExpr, fail error) (interface{}, error) {
	mode, _ := e.Args[at].(*StringLiteral)
	if mode == nil {
		return nil, nil
	}
	switch mode.Value {
	case "ERROR":
		return nil, fail
	case "DEFAULT":
		v, err := e.Args[at+1].Evaluate(ev)
		if err != nil || v == nil || cast == nil {
			return v, err
		}
		out, ok := jsonValueConvert(ev, cast, v)
		if !ok {
			return nil, fmt.Errorf("Truncated incorrect %s value: '%v'", castTypeWords(cast.TypeName), v) //nolint:staticcheck // MySQL's message (1292)
		}
		return out, nil
	}
	return nil, nil
}

// castTypeWords names a RETURNING type as MySQL's 1292 message does.
func castTypeWords(typeName string) string {
	switch strings.ToUpper(typeName) {
	case "SIGNED", "UNSIGNED", "INT", "INTEGER", "BIGINT":
		return "INTEGER " + strings.ToUpper(typeName)
	}
	return strings.ToUpper(typeName)
}

// jsonValueConvert converts v to the RETURNING type; ok is false when
// MySQL counts the conversion as an error (text that is not a number, a
// negative UNSIGNED, a DECIMAL past its precision, text longer than
// CHAR(n), an impossible date).
func jsonValueConvert(ev Evaluator, cast *CastExpr, v interface{}) (interface{}, bool) {
	typeName := strings.ToUpper(cast.TypeName)
	switch typeName {
	case "SIGNED", "UNSIGNED", "INT", "INTEGER", "BIGINT", "DECIMAL", "NUMERIC", "DEC", "FIXED", "DOUBLE", "FLOAT", "REAL":
		var f float64
		switch x := v.(type) {
		case bool:
			if x {
				f = 1
			}
		case int64:
			f = float64(x)
		case float64:
			f = x
		case string:
			// JSON_VALUE's text of a JSON true/false.
			if x == "true" || x == "false" {
				if x == "true" {
					f = 1
				}
				v = int64(f)
				break
			}
			n, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
			if err != nil || math.IsInf(n, 0) || math.IsNaN(n) {
				return nil, false
			}
			f = n
		default:
			s := strings.TrimSpace(fmt.Sprint(v))
			n, err := strconv.ParseFloat(s, 64)
			if err != nil || math.IsInf(n, 0) || math.IsNaN(n) {
				return nil, false
			}
			f = n
		}
		if typeName == "UNSIGNED" && f < 0 {
			return nil, false
		}
		if (typeName == "SIGNED" || typeName == "UNSIGNED") && (f >= 1<<64 || f < -(1<<63)) {
			return nil, false
		}
		switch typeName {
		case "DECIMAL", "NUMERIC", "DEC", "FIXED":
			precision, scale := cast.Length, cast.Scale
			if precision < 0 {
				precision = 10
			}
			if scale < 0 {
				scale = 0
			}
			if math.Abs(f) >= math.Pow(10, float64(precision-scale)) {
				return nil, false
			}
		}
	case "CHAR", "VARCHAR", "NCHAR":
		if b, ok := v.(bool); ok {
			v = strconv.FormatBool(b)
		}
		if cast.Length >= 0 && utf8.RuneCountInString(fmt.Sprint(v)) > cast.Length {
			return nil, false
		}
		return fmt.Sprint(v), true
	}
	out, err := (&CastExpr{Expr: valueLiteral(v), DataType: cast.DataType, TypeName: cast.TypeName, Length: cast.Length, Scale: cast.Scale}).Evaluate(ev)
	if err != nil {
		return nil, false
	}
	switch typeName {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		if out == nil {
			return nil, false
		}
	}
	return out, true
}

// JSONValueReturning is the RETURNING type of a JSON_VALUE call as a CAST
// of the call (so result typing treats JSON_VALUE(... RETURNING
// DECIMAL(4,2)) as CAST(... AS DECIMAL(4,2))), or nil without one.
func JSONValueReturning(e Expression) *CastExpr {
	fc, ok := e.(*FunctionCall)
	if !ok || len(fc.Args) != jsonValueClauseArgs || !strings.EqualFold(fc.Name, "JSON_VALUE") {
		return nil
	}
	cast, ok := fc.Args[2].(*CastExpr)
	if !ok {
		return nil
	}
	return &CastExpr{Expr: fc, DataType: cast.DataType, TypeName: cast.TypeName, Length: cast.Length, Scale: cast.Scale}
}

// jsonValueNumericType reports RETURNING types that read a JSON number as
// a number.
func jsonValueNumericType(typeName string) bool {
	switch strings.ToUpper(typeName) {
	case "SIGNED", "UNSIGNED", "INT", "INTEGER", "BIGINT", "DECIMAL", "NUMERIC", "DEC", "FIXED", "DOUBLE", "FLOAT", "REAL", "YEAR":
		return true
	}
	return false
}

// jsonValueIntegerType reports RETURNING integer types.
func jsonValueIntegerType(typeName string) bool {
	switch strings.ToUpper(typeName) {
	case "SIGNED", "UNSIGNED", "INT", "INTEGER", "BIGINT":
		return true
	}
	return false
}

// JSONNumberValueText is a JSON number's text as JSON_VALUE returns it: an
// integer exactly, another number as a double in JSON's form (1e2 is
// 100.0).
func JSONNumberValueText(n json.Number) string {
	text := string(n)
	if !strings.ContainsAny(text, ".eE") {
		if _, err := strconv.ParseInt(text, 10, 64); err == nil {
			return text
		}
		if _, err := strconv.ParseUint(text, 10, 64); err == nil {
			return text
		}
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return text
	}
	return MySQLJSONDoubleText(f)
}
