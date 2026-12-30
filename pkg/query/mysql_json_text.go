package query

import (
	"bytes"
	"encoding/json"
	"io"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// WriteMySQLJSON writes v (a decoded JSON value) as MySQL prints JSON:
// ", " and ": " separators, object keys ordered by length and then by
// bytes. It reports false for a value that is not JSON.
func WriteMySQLJSON(buf *bytes.Buffer, v interface{}, depth int) bool {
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
		// Decoded JSON numbers are float64 whether written as integers
		// or not (doubles keep ".0" in their stored text, a json.Number):
		// no ".0" here, only MySQL's exponent form (1e20).
		buf.WriteString(MySQLDoubleText(x))
	case int64:
		buf.WriteString(strconv.FormatInt(x, 10))
	case uint64:
		buf.WriteString(strconv.FormatUint(x, 10))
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
			if !WriteMySQLJSON(buf, e, depth+1) {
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
			if !WriteMySQLJSON(buf, x[k], depth+1) {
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

// MySQLJSONText is v as MySQL prints it (ok false when v is not a JSON
// value).
func MySQLJSONText(v interface{}) (string, bool) {
	var buf bytes.Buffer
	if !WriteMySQLJSON(&buf, v, 0) {
		return "", false
	}
	return buf.String(), true
}

// jsonLayoutFunctions return a JSON document the engine writes compactly
// ([1,"a"]); MySQL's text has ", " and ": " separators and ordered keys,
// which LENGTH, CONCAT, MD5 and comparisons of the result see.
var jsonLayoutFunctions = map[string]bool{
	"JSON_ARRAY": true, "JSON_OBJECT": true, "JSON_SET": true, "JSON_INSERT": true,
	"JSON_REPLACE": true, "JSON_REMOVE": true, "JSON_MERGE": true, "JSON_MERGE_PATCH": true,
	"JSON_MERGE_PRESERVE": true, "JSON_ARRAY_APPEND": true, "JSON_ARRAY_INSERT": true,
	"JSON_KEYS": true, "JSON_ARRAYAGG": true, "JSON_OBJECTAGG": true, "JSON_SEARCH": true,
}

// MySQLJSONLayout rewrites JSON text v with MySQL's separators and key
// order, keeping every number as written (JSON_ARRAY(1.50) is [1.50]);
// other values are returned unchanged.
func MySQLJSONLayout(v interface{}) interface{} {
	text, ok := v.(string)
	if !ok || len(text) < 2 || (text[0] != '[' && text[0] != '{') {
		return v
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var doc interface{}
	if err := dec.Decode(&doc); err != nil || dec.Decode(new(interface{})) != io.EOF {
		return v
	}
	var buf bytes.Buffer
	if !WriteMySQLJSON(&buf, doc, 0) {
		return v
	}
	return buf.String()
}
