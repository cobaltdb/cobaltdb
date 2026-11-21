package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// JSON result columns. MySQL prints JSON in a canonical form: ", " and
// ": " separators, object keys ordered by length and then by bytes, and
// strings with only quotes, backslashes and control characters escaped.
// The engine keeps JSON text as written ({"zz":1,"a":2}) and JSON functions
// return Go values, so clients comparing JSON text saw other strings than
// from MySQL. formatJSONValues rewrites the values of JSON columns.

// jsonColumns reports which columns are JSON (nil when none is).
func jsonColumns(defs []mysqlColumnDefinition) []bool {
	var cols []bool
	for i, def := range defs {
		if def.typ != MySQLTypeJSON {
			continue
		}
		if cols == nil {
			cols = make([]bool, len(defs))
		}
		cols[i] = true
	}
	return cols
}

// formatJSONValues writes the JSON values of row in MySQL's form.
func formatJSONValues(row []interface{}, cols, stringCols []bool) {
	for i, isJSON := range cols {
		if !isJSON || i >= len(row) || row[i] == nil {
			continue
		}
		if i < len(stringCols) && stringCols[i] {
			// An extracted JSON string: its Go text is the string itself,
			// even when it reads as JSON ("10", "true").
			if s, ok := extractedJSONString(row[i]); ok {
				var buf bytes.Buffer
				if writeMySQLJSON(&buf, s, 0) {
					row[i] = buf.String()
				}
				continue
			}
		}
		if text, ok := mysqlJSONText(row[i]); ok {
			row[i] = text
		}
	}
}

// extractedJSONString returns v's text when it is a plain string value
// (a string or scanned text), not JSON text built by a JSON function.
func extractedJSONString(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case query.JSONText:
		return "", false
	case fmt.Stringer:
		return x.String(), true
	}
	return "", false
}

// mysqlJSONText returns v as MySQL prints a JSON value. A string that is
// not JSON text is a JSON string value (JSON_EXTRACT of a string).
func mysqlJSONText(v interface{}) (string, bool) {
	var doc interface{}
	switch x := v.(type) {
	case string:
		dec := json.NewDecoder(strings.NewReader(x))
		dec.UseNumber()
		if err := dec.Decode(&doc); err != nil || dec.More() {
			doc = x
		}
	case interface{ String() string }:
		return mysqlJSONText(x.String())
	case []byte:
		return mysqlJSONText(string(x))
	case int64:
		return strconv.FormatInt(x, 10), true
	case uint64:
		return strconv.FormatUint(x, 10), true
	case float64:
		// A JSON double (extractions give integers as int64): 2.0, 1e20.
		return query.MySQLJSONDoubleText(x), true
	default:
		doc = v
	}
	var buf bytes.Buffer
	if !writeMySQLJSON(&buf, doc, 0) {
		return "", false
	}
	return buf.String(), true
}

func writeMySQLJSON(buf *bytes.Buffer, v interface{}, depth int) bool {
	return query.WriteMySQLJSON(buf, v, depth)
}
