package catalog

import (
	"github.com/cobaltdb/cobaltdb/pkg/icuregex"
	"github.com/cobaltdb/cobaltdb/pkg/query"

	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// regexpArgText is a regular expression function's argument as text:
// strings as they are, numbers and binary strings by their text.
func regexpArgText(args []interface{}, idx int) string {
	if s, ok := jsonArgString(args, idx); ok {
		return s
	}
	if idx >= len(args) || args[idx] == nil {
		return ""
	}
	switch v := args[idx].(type) {
	case []byte:
		return string(v)
	case float64:
		return query.MySQLDoubleText(v)
	}
	return ValueToStringKey(args[idx])
}

func jsonArgString(args []interface{}, idx int) (string, bool) {
	if idx >= len(args) || args[idx] == nil {
		return "", false
	}
	switch v := args[idx].(type) {
	case string:
		return v, true
	case *string:
		if v == nil {
			return "", false
		}
		return *v, true
	case StringBox:
		return v.String(), true
	case query.JSONText:
		return string(v), true
	default:
		return "", false
	}
}

// jsonDocArg returns the argument as a JSON document string. String-like values
// are returned verbatim (they are already JSON text); a native value produced by
// a nested JSON function (number, bool, array, object from JSON_EXTRACT) is
// re-serialized to its JSON text so composed calls like
// JSON_ARRAY_LENGTH(JSON_EXTRACT(...)) work.
func jsonDocArg(args []interface{}, idx int) (string, bool) {
	if idx >= len(args) || args[idx] == nil {
		return "", false
	}
	switch v := args[idx].(type) {
	case string:
		return v, true
	case *string:
		if v == nil {
			return "", false
		}
		return *v, true
	case StringBox:
		return v.String(), true
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return "", false
		}
		return string(b), true
	}
}

// jsonSetValueArg renders a JSON_SET/JSON_REPLACE value argument as JSON text so
// JSONSet can parse it back: numbers and bools become their JSON literal,
// strings are passed through (JSONSet treats an unparsable string as a JSON
// string), nested composite values are marshaled, and NULL becomes JSON null.
func jsonSetValueArg(args []interface{}, idx int) string {
	if idx >= len(args) || args[idx] == nil {
		return "null"
	}
	switch v := args[idx].(type) {
	case string:
		return v
	case *string:
		if v == nil {
			return "null"
		}
		return *v
	case StringBox:
		return v.String()
	case bool:
		if v {
			return "true"
		}
		return "false"
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32)
	case int:
		return strconv.FormatInt(int64(v), 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint:
		return strconv.FormatUint(uint64(v), 10)
	case uint32:
		return strconv.FormatUint(uint64(v), 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	default:
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
		return fmt.Sprintf("%v", v)
	}
}

func evaluateJSONFunction(funcName string, args []interface{}) (interface{}, error) {
	switch funcName {
	case "JSON_EXTRACT":
		if len(args) < 2 {
			return nil, fmt.Errorf("JSON_EXTRACT requires 2 arguments")
		}
		if args[0] == nil || args[1] == nil {
			return nil, nil // MySQL: NULL for a NULL document or path
		}
		jsonData, _ := jsonDocArg(args, 0)
		var path string

		switch v := args[1].(type) {
		case string:
			path = v
		case *string:
			if v != nil {
				path = *v
			}
		case StringBox:
			path = v.String()
		default:
			if args[1] != nil {
				path = ValueToStringKey(args[1])
			}
		}

		if len(args) == 2 {
			return JSONExtract(jsonData, path)
		}
		// Several paths: an array of the values found, in path order
		// (NULL when none is found), as in MySQL.
		var found []interface{}
		for _, p := range args[1:] {
			if p == nil {
				return nil, nil
			}
			v, err := JSONExtract(jsonData, ValueToStringKey(p))
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if t, ok := v.(query.JSONText); ok && t == "null" {
				v = nil // a JSON null inside the array
			}
			// A wildcard path adds each of its matches, as MySQL lists
			// every value found ([1, 2, 2], not [[1, 2], 2]).
			if jp, perr := getCachedJSONPath(ValueToStringKey(p)); perr == nil && jp.multiMatch() {
				if arr, ok := v.([]interface{}); ok {
					found = append(found, arr...)
					continue
				}
			}
			found = append(found, v)
		}
		if found == nil {
			return nil, nil
		}
		return found, nil

	case "JSON_SET":
		if len(args) < 3 {
			return nil, fmt.Errorf("JSON_SET requires 3 arguments")
		}
		jsonData, _ := jsonArgString(args, 0)
		path, _ := jsonArgString(args, 1)
		value := jsonSetValueArg(args, 2)
		out, err := JSONSet(jsonData, path, value)
		// Further (path, value) pairs apply in order, as in MySQL (only
		// the first pair was applied).
		for i := 3; err == nil && i+1 < len(args); i += 2 {
			path, _ = jsonArgString(args, i)
			out, err = JSONSet(out, path, jsonSetValueArg(args, i+1))
		}
		return out, err

	case "JSON_REMOVE":
		if len(args) < 2 {
			return nil, fmt.Errorf("JSON_REMOVE requires 2 arguments")
		}
		return jsonRemoveHandler(args)

	case "JSON_VALID":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_VALID requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil // JSON_VALID(NULL) is NULL, as in MySQL
		}
		str, ok := jsonArgString(args, 0)
		if !ok {
			return false, nil
		}
		return IsValidJSON(str), nil

	case "JSON_ARRAY_LENGTH":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_ARRAY_LENGTH requires 1 argument")
		}
		if args[0] == nil {
			return 0, nil
		}
		jsonData, ok := jsonDocArg(args, 0)
		if !ok {
			return 0, nil
		}
		length, err := JSONArrayLength(jsonData)
		if err != nil {
			return nil, err
		}
		return float64(length), nil

	case "JSON_TYPE":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_TYPE requires at least 1 argument")
		}
		if args[0] == nil {
			return nil, nil // MySQL: JSON_TYPE(NULL) is NULL
		}
		jsonData, ok := jsonDocArg(args, 0)
		if !ok {
			return "unknown", nil
		}
		var path string
		if len(args) > 1 {
			path, _ = jsonArgString(args, 1)
		}
		return mysqlJSONType(jsonData, path)

	case "JSON_KEYS":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_KEYS requires at least 1 argument")
		}
		if args[0] == nil {
			return nil, nil
		}
		jsonData, ok := jsonArgString(args, 0)
		if !ok {
			return nil, nil
		}
		if len(args) > 1 {
			// JSON_KEYS(doc, path): the keys of the object at path (NULL
			// when there is none); the path was ignored.
			if args[1] == nil {
				return nil, nil
			}
			path, _ := jsonArgString(args, 1)
			var doc interface{}
			if err := unmarshalJSONInput(jsonData, &doc); err != nil {
				return nil, fmt.Errorf("JSON_KEYS: invalid JSON text: %w", err)
			}
			at, found, err := jsonAt(doc, path)
			if err != nil {
				return nil, err
			}
			obj, isObject := at.(map[string]interface{})
			if !found || !isObject {
				return nil, nil
			}
			b, err := json.Marshal(obj)
			if err != nil {
				return nil, err
			}
			jsonData = string(b)
		}
		keys, err := JSONKeys(jsonData)
		if err != nil || keys == nil {
			return nil, err
		}
		// A JSON array, in MySQL's key order (shorter keys first); it was
		// returned as a Go slice and printed as [a b].
		sort.Slice(keys, func(i, j int) bool {
			if len(keys[i]) != len(keys[j]) {
				return len(keys[i]) < len(keys[j])
			}
			return keys[i] < keys[j]
		})
		quoted := make([]string, len(keys))
		for i, k := range keys {
			b, err := json.Marshal(k)
			if err != nil {
				return nil, err
			}
			quoted[i] = string(b)
		}
		return "[" + strings.Join(quoted, ", ") + "]", nil

	case "JSON_PRETTY":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_PRETTY requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil // NULL, as MySQL returns
		}
		_, typed := args[0].(query.JSONText)
		jsonData, ok := jsonArgString(args, 0)
		if !ok {
			return nil, nil
		}
		if !typed {
			// Text is parsed as MySQL parses it: '[2.50]' holds the
			// double 2.5.
			var probe interface{}
			if err := json.Unmarshal([]byte(jsonData), &probe); err != nil {
				return nil, fmt.Errorf("Invalid JSON text in argument 1 to function json_pretty: %q", err.Error()) //nolint:staticcheck // MySQL's message (3141)
			}
			jsonData = canonicalJSONText(jsonData)
		}
		return mysqlPrettyJSON(jsonData)

	case "JSON_MINIFY":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_MINIFY requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil // NULL, as MySQL returns
		}
		jsonData, ok := jsonArgString(args, 0)
		if !ok {
			return nil, nil
		}
		return JSONMinify(jsonData)

	case "JSON_MERGE":
		if len(args) < 2 {
			return nil, fmt.Errorf("JSON_MERGE requires 2 arguments")
		}
		json1, _ := jsonArgString(args, 0)
		json2, _ := jsonArgString(args, 1)
		return JSONMerge(json1, json2)

	case "JSON_QUOTE":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_QUOTE requires 1 argument")
		}
		if args[0] == nil {
			return nil, nil // MySQL: JSON_QUOTE(NULL) is NULL
		}
		str, ok := jsonArgString(args, 0)
		if !ok {
			return nil, nil
		}
		return JSONQuote(str), nil

	case "JSON_UNQUOTE":
		if len(args) < 1 {
			return nil, fmt.Errorf("JSON_UNQUOTE requires 1 argument")
		}
		if args[0] == nil {
			// MySQL: NULL, so JSON_UNQUOTE(JSON_EXTRACT(doc, missing path))
			// stays NULL (Laravel's -> queries read JSON this way).
			return nil, nil
		}
		switch v := args[0].(type) {
		case query.JSONText:
			return JSONUnquote(string(v))
		case bool, float64, int64, map[string]interface{}, []interface{}:
			// A JSON value from JSON_EXTRACT that is not a string: its
			// JSON text, as MySQL prints it (true, {"x": "1"}).
			if text, ok := query.MySQLJSONText(v); ok {
				return text, nil
			}
		}
		str, ok := jsonArgString(args, 0)
		if !ok {
			return nil, nil
		}
		return JSONUnquote(str)

	case "REGEXP_MATCH":
		if len(args) < 2 {
			return nil, fmt.Errorf("REGEXP_MATCH requires 2 arguments")
		}
		str, _ := jsonArgString(args, 0)
		pattern, _ := jsonArgString(args, 1)
		if str == "" || pattern == "" {
			return false, nil
		}
		return RegexMatch(str, pattern)

	case "REGEXP_REPLACE":
		if len(args) < 3 {
			return nil, fmt.Errorf("REGEXP_REPLACE requires 3 arguments")
		}
		if args[0] == nil || args[1] == nil || args[2] == nil {
			return nil, nil // MySQL: NULL for any NULL argument
		}
		// Numbers are read as their text: REGEXP_REPLACE(123, 'a', 'x')
		// is 123 (it was ''), a number pattern or replacement works too.
		str := regexpArgText(args, 0)
		pattern := regexpArgText(args, 1)
		replacement := regexpArgText(args, 2)
		if pattern == "" {
			return nil, errRegexpIllegalArgument
		}
		if str == "" {
			if _, err := compileRegexp(pattern, icuregex.Options{}); err != nil {
				return nil, err
			}
			return str, nil
		}
		if len(args) > 3 {
			return regexpReplaceAt(str, pattern, replacement, args[3:])
		}
		return RegexReplace(str, pattern, replacement)

	case "REGEXP_EXTRACT":
		if len(args) < 2 {
			return nil, fmt.Errorf("REGEXP_EXTRACT requires 2 arguments")
		}
		str, _ := jsonArgString(args, 0)
		pattern, _ := jsonArgString(args, 1)
		if str == "" || pattern == "" {
			return []string{}, nil
		}
		return RegexExtract(str, pattern)

	case "JSON_OBJECT":
		if len(args)%2 != 0 {
			return nil, fmt.Errorf("JSON_OBJECT requires an even number of arguments")
		}
		// Preserve key order using ordered marshaling via a manual builder.
		obj := make([][2]interface{}, 0, len(args)/2)
		for i := 0; i+1 < len(args); i += 2 {
			key := ValueToStringKey(args[i])
			obj = append(obj, [2]interface{}{key, args[i+1]})
		}
		var b strings.Builder
		b.WriteByte('{')
		for i, kv := range obj {
			if i > 0 {
				b.WriteByte(',')
			}
			kb, _ := json.Marshal(kv[0])
			vb, _ := json.Marshal(kv[1])
			b.Write(kb)
			b.WriteByte(':')
			b.Write(vb)
		}
		b.WriteByte('}')
		return b.String(), nil

	case "JSON_ARRAY":
		arr := make([]interface{}, len(args))
		copy(arr, args)
		out, err := json.Marshal(arr)
		if err != nil {
			return nil, fmt.Errorf("JSON_ARRAY: %w", err)
		}
		return string(out), nil

	default:
		return nil, fmt.Errorf("unknown function: %s", funcName)
	}
}

// mysqlJSONType is JSON_TYPE's result: MySQL's upper-case type names,
// with numbers split into INTEGER and DOUBLE.
func mysqlJSONType(jsonData, path string) (interface{}, error) {
	t, err := JSONType(jsonData, path)
	if err != nil {
		return nil, err
	}
	if t != "number" {
		return strings.ToUpper(t), nil
	}
	var v interface{}
	if err := unmarshalJSONInput(jsonData, &v); err == nil && path != "" {
		if jp, err := ParseJSONPath(path); err == nil {
			v, _ = jp.Get(v)
		}
	}
	text := jsonNumberText(jsonData, path)
	if f, ok := v.(float64); ok && f == math.Trunc(f) && !strings.ContainsAny(text, ".eE") {
		if _, err := strconv.ParseInt(text, 10, 64); err != nil {
			if _, err := strconv.ParseUint(text, 10, 64); err == nil {
				return "UNSIGNED INTEGER", nil // past 2^63, as MySQL types it
			}
			return "DOUBLE", nil
		}
		return "INTEGER", nil
	}
	return "DOUBLE", nil
}

// jsonNumberText returns the text of the number a document (at path)
// holds, to tell 1 (INTEGER) from 1.0 (DOUBLE).
func jsonNumberText(jsonData, path string) string {
	if path == "" || path == "$" {
		return strings.TrimSpace(jsonData)
	}
	dec := json.NewDecoder(strings.NewReader(jsonData))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return ""
	}
	if jp, err := ParseJSONPath(path); err == nil {
		v, _ = jp.Get(v)
	}
	if n, ok := v.(json.Number); ok {
		return string(n)
	}
	return ""
}

// evaluateJSONValueArg evaluates expr as a value JSON_ARRAYAGG or
// JSON_OBJECTAGG collects: a JSON-typed expression (JSON column, JSON
// function) is embedded as JSON, other strings as JSON strings.
func evaluateJSONValueArg(c *Catalog, row []interface{}, columns []ColumnDef, expr query.Expression, args []interface{}) (interface{}, error) {
	ctx := NewEvalContext(c, row, columns, args)
	v, err := ctx.evaluate(expr)
	if err != nil {
		return nil, err
	}
	return query.JSONArgument(expr, v, ctx), nil
}
