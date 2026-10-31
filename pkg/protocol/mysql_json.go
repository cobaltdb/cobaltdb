package protocol

import (
	"bytes"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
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
func formatJSONValues(row []interface{}, cols []bool) {
	for i, isJSON := range cols {
		if !isJSON || i >= len(row) || row[i] == nil {
			continue
		}
		if text, ok := mysqlJSONText(row[i]); ok {
			row[i] = text
		}
	}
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
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), true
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
	if depth > 1000 {
		return false
	}
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		buf.WriteString(strconv.FormatBool(x))
	case json.Number:
		buf.WriteString(string(x))
	case float64:
		buf.WriteString(strconv.FormatFloat(x, 'g', -1, 64))
	case int64:
		buf.WriteString(strconv.FormatInt(x, 10))
	case int:
		buf.WriteString(strconv.Itoa(x))
	case string:
		writeMySQLJSONString(buf, x)
	case []interface{}:
		buf.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				buf.WriteString(", ")
			}
			if !writeMySQLJSON(buf, e, depth+1) {
				return false
			}
		}
		buf.WriteByte(']')
	case map[string]interface{}:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if len(keys[i]) != len(keys[j]) {
				return len(keys[i]) < len(keys[j])
			}
			return keys[i] < keys[j]
		})
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteString(", ")
			}
			writeMySQLJSONString(buf, k)
			buf.WriteString(": ")
			if !writeMySQLJSON(buf, x[k], depth+1) {
				return false
			}
		}
		buf.WriteByte('}')
	default:
		return false
	}
	return true
}

func writeMySQLJSONString(buf *bytes.Buffer, s string) {
	buf.WriteByte('"')
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == '"':
			buf.WriteString(`\"`)
		case r == '\\':
			buf.WriteString(`\\`)
		case r == '\n':
			buf.WriteString(`\n`)
		case r == '\r':
			buf.WriteString(`\r`)
		case r == '\t':
			buf.WriteString(`\t`)
		case r == '\b':
			buf.WriteString(`\b`)
		case r == '\f':
			buf.WriteString(`\f`)
		case r < 0x20:
			buf.WriteString(`\u00`)
			buf.WriteByte("0123456789abcdef"[r>>4])
			buf.WriteByte("0123456789abcdef"[r&0xf])
		default:
			buf.WriteString(s[i : i+size])
		}
		i += size
	}
	buf.WriteByte('"')
}
