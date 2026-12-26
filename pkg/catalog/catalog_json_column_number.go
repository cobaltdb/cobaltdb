package catalog

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// JSONColumnNumber reads a JSON column's value as a number, as MySQL's
// val_real of a JSON field does (query.JSONColumnNumberEvaluator): j + 1
// of true is 2 and of "5" is 6, where the column's text was read as a
// string ('true' + 1 was 1 with a 1292 warning). Values that are no
// number note 3156 through noteConversion, the error of a strict data
// change.
func (ctx *EvalContext) JSONColumnNumber(e query.Expression, v interface{}, target string) (interface{}, bool) {
	var table, column string
	switch x := e.(type) {
	case *query.Identifier:
		column = x.Name
	case *query.QualifiedIdentifier:
		table, column = x.Table, x.Column
	default:
		return nil, false
	}
	if v == nil {
		return nil, false
	}
	col := ctx.columnNamed(table, column)
	if col == nil || !strings.EqualFold(col.Type, "JSON") || col.jsonExtracted {
		return nil, false // a derived column of extractions holds their values
	}
	var text string
	switch x := v.(type) {
	case string:
		text = x
	case StringBox:
		text = x.String()
	case []byte:
		text = string(x)
	case query.JSONText:
		text = string(x)
	default:
		return nil, false
	}
	return jsonTextNumber(text, column, target)
}

// jsonTextNumber is the JSON document text read as a number (see
// JSONColumnNumber); ok is false for text that is no JSON.
func jsonTextNumber(text, column, target string) (interface{}, bool) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var d interface{}
	if err := dec.Decode(&d); err != nil {
		return nil, false
	}
	invalid := func() {
		noteConversion(fmt.Errorf("Invalid JSON value for CAST to %s from column %s at row %d", target, column, warningRowNumber())) //nolint:staticcheck // MySQL's message (3156)
	}
	switch x := d.(type) {
	case json.Number:
		s := x.String()
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, true
		}
		if f, err := query.ParseDouble(s); err == nil {
			return f, true
		}
		return quietArithmeticOperand(s), true
	case bool:
		return boolInt(x), true
	case string:
		if x == "" || numericPrefixRe.FindString(x) != x {
			invalid() // "x" is 0 and "5x" 5, with the warning
		}
		return quietArithmeticOperand(x), true
	}
	invalid() // null, an array or an object
	return int64(0), true
}
