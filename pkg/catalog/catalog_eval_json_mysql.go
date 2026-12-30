package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL JSON functions that were missing: JSON_CONTAINS,
// JSON_CONTAINS_PATH, JSON_OVERLAPS, MEMBER OF (parsed as MEMBER_OF),
// JSON_SEARCH, JSON_LENGTH, JSON_DEPTH, JSON_VALUE, JSON_INSERT,
// JSON_REPLACE, JSON_ARRAY_APPEND, JSON_ARRAY_INSERT, JSON_MERGE_PATCH and
// JSON_MERGE_PRESERVE. ORMs emit some of them (Laravel's whereJsonContains
// is JSON_CONTAINS). Values to store are read like JSON_SET reads them: text
// that parses as JSON is inserted as that JSON, other text as a string.

func init() {
	for name, h := range map[string]functionHandler{
		"JSON_CONTAINS":       jsonContainsHandler,
		"JSON_CONTAINS_PATH":  jsonContainsPathHandler,
		"JSON_OVERLAPS":       jsonOverlapsHandler,
		"MEMBER_OF":           jsonMemberOfHandler,
		"JSON_SEARCH":         jsonSearchHandler,
		"JSON_LENGTH":         jsonLengthHandler,
		"JSON_DEPTH":          jsonDepthHandler,
		"JSON_VALUE":          jsonValueDefaultHandler,
		"JSON_VALUE_STRICT":   jsonValueStrictHandler,
		"JSON_SET":            jsonModifyHandler("JSON_SET"),
		"JSON_INSERT":         jsonModifyHandler("JSON_INSERT"),
		"JSON_REPLACE":        jsonModifyHandler("JSON_REPLACE"),
		"JSON_ARRAY_APPEND":   jsonModifyHandler("JSON_ARRAY_APPEND"),
		"JSON_ARRAY_INSERT":   jsonModifyHandler("JSON_ARRAY_INSERT"),
		"JSON_MERGE_PATCH":    jsonMergePatchHandler,
		"JSON_MERGE_PRESERVE": jsonMergePreserveHandler,
	} {
		scalarFunctionHandlers[name] = h
	}
}

// errJSONPathWildcard is MySQL's 3149 for a wildcard or range in a path
// that must name one value.
var errJSONPathWildcard = errors.New("In this situation, path expressions may not contain the * and ** tokens or an array range.") //nolint:staticcheck // MySQL's message (3149)

// jsonDoc parses argument i as a JSON document; ok is false for SQL NULL.
func jsonDoc(name string, args []interface{}, i int) (interface{}, bool, error) {
	text, ok := jsonDocArg(args, i)
	if !ok {
		return nil, false, nil
	}
	if len(text) > maxJSONDocumentBytes {
		return nil, false, fmt.Errorf("%s: invalid JSON text in argument %d: %w", name, i+1, errJSONInputTooLarge)
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return nil, false, fmt.Errorf("%s: invalid JSON text in argument %d: %w", name, i+1, err)
	}
	if dec.Decode(new(interface{})) != io.EOF {
		return nil, false, fmt.Errorf("%s: invalid JSON text in argument %d: invalid character after top-level value", name, i+1)
	}
	return jsonIntegersExact(v), true, nil
}

// jsonIntegersExact is a decoded document with its integers as int64 and
// other numbers as float64: JSON_CONTAINS, MEMBER OF and JSON_OVERLAPS
// compared 9007199254740995 with 9007199254740996 through doubles.
func jsonIntegersExact(v interface{}) interface{} {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return string(x)
	case []interface{}:
		for i, e := range x {
			x[i] = jsonIntegersExact(e)
		}
	case map[string]interface{}:
		for k, e := range x {
			x[k] = jsonIntegersExact(e)
		}
	}
	return v
}

// jsonDocNumbers is jsonDoc keeping numbers as json.Number, for the
// functions that change a document and write it back (JSON_SET, JSON_REMOVE,
// ...): numbers they do not touch keep their type, so a DOUBLE 5000.0
// stays 5000.0 (decoding to float64 printed 5000, and a JSON column then
// held the double as an integer).
func jsonDocNumbers(name string, args []interface{}, i int) (interface{}, bool, error) {
	text, ok := jsonDocArg(args, i)
	if !ok {
		return nil, false, nil
	}
	if len(text) > maxJSONDocumentBytes {
		return nil, false, fmt.Errorf("%s: invalid JSON text in argument %d: %w", name, i+1, errJSONInputTooLarge)
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return nil, false, fmt.Errorf("%s: invalid JSON text in argument %d: %w", name, i+1, err)
	}
	if dec.Decode(new(interface{})) != io.EOF {
		return nil, false, fmt.Errorf("%s: invalid JSON text in argument %d: invalid character after top-level value", name, i+1)
	}
	// Numbers as MySQL holds a parsed document: integers, and DOUBLEs
	// written as MySQL writes them (1.50 is 1.5, 5000.0 stays 5000.0).
	return normalizeJSONNumbers(v), true, nil
}

// jsonValueOf reads a value argument the way JSON_SET does.
func jsonValueOf(args []interface{}, i int) interface{} {
	if i < len(args) {
		// A string is a JSON string, as in MySQL: JSON_SET(doc, '$.a',
		// '1') stores "1", not 1 (only JSON-typed arguments, query.JSONText,
		// are documents). It was parsed as JSON text.
		switch v := args[i].(type) {
		case string:
			return v
		case StringBox:
			return v.String()
		case query.JSONText:
			// A number keeps its text: 1.50 of a DECIMAL(3,2), 1e20.
			if n := strings.TrimSpace(string(v)); n != "" && (n[0] == '-' || (n[0] >= '0' && n[0] <= '9')) {
				if _, err := strconv.ParseFloat(n, 64); err == nil {
					return json.Number(n)
				}
			}
		}
	}
	text := jsonSetValueArg(args, i)
	var v interface{}
	if err := unmarshalJSONInput(text, &v); err != nil {
		return text
	}
	return v
}

// jsonAt returns the value at path in doc; found is false when the path
// does not exist.
func jsonAt(doc interface{}, path string) (interface{}, bool, error) {
	jp, err := getCachedJSONPath(path)
	if err != nil {
		return nil, false, fmt.Errorf("invalid JSON path %q: %w", path, err)
	}
	cur := doc
	for _, seg := range jp.Segments {
		switch {
		case seg == "*" || seg == memberWildcard || seg == "**" || isJSONPathRange(seg):
			return nil, false, errJSONPathWildcard
		case strings.HasPrefix(seg, "[") && strings.HasSuffix(seg, "]"):
			arr, ok := cur.([]interface{})
			n := 1 // a scalar is a one-element array
			if ok {
				n = len(arr)
			}
			idx, isIdx := jsonArrayIndex(seg, n)
			if !isIdx {
				return nil, false, fmt.Errorf("invalid array index in path %q", path)
			}
			if !ok {
				// MySQL treats a scalar as a one-element array for [0].
				if idx == 0 {
					continue
				}
				return nil, false, nil
			}
			if idx < 0 || idx >= len(arr) {
				return nil, false, nil
			}
			cur = arr[idx]
		default:
			obj, ok := cur.(map[string]interface{})
			if !ok {
				return nil, false, nil
			}
			v, exists := obj[jsonPathMemberKey(seg)]
			if !exists {
				return nil, false, nil
			}
			cur = v
		}
	}
	return cur, true, nil
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// jsonEqual compares JSON values; numbers compare by value.
func jsonEqual(a, b interface{}) bool {
	switch x := a.(type) {
	case float64, int64:
		// Numbers by value, whether decoded as integers or doubles;
		// integers exactly (past 2^53 doubles merge neighbours).
		if xi, ok := x.(int64); ok {
			if yi, ok := b.(int64); ok {
				return xi == yi
			}
		}
		fx, _ := toFloat64(x)
		switch y := b.(type) {
		case float64, int64:
			if xi, ok := x.(int64); ok {
				return new(big.Float).SetInt64(xi).Cmp(big.NewFloat(y.(float64))) == 0
			}
			if yi, ok := y.(int64); ok {
				return big.NewFloat(fx).Cmp(new(big.Float).SetInt64(yi)) == 0
			}
			fy, _ := toFloat64(y)
			return fx == fy
		}
		return false
	case string:
		y, ok := b.(string)
		return ok && x == y
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case nil:
		return b == nil
	case []interface{}:
		y, ok := b.([]interface{})
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !jsonEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	case map[string]interface{}:
		y, ok := b.(map[string]interface{})
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			w, ok := y[k]
			if !ok || !jsonEqual(v, w) {
				return false
			}
		}
		return true
	}
	return false
}

// jsonContains implements MySQL's containment: an array contains a value
// if some element contains it (or, for an array candidate, every candidate
// element is contained); an object contains an object whose every key it
// has with a contained value; scalars must be equal.
func jsonContains(target, candidate interface{}) bool {
	switch t := target.(type) {
	case []interface{}:
		if c, ok := candidate.([]interface{}); ok {
			for _, ce := range c {
				if !jsonContains(t, ce) {
					return false
				}
			}
			return true
		}
		for _, te := range t {
			if jsonContains(te, candidate) {
				return true
			}
		}
		return false
	case map[string]interface{}:
		c, ok := candidate.(map[string]interface{})
		if !ok {
			return false
		}
		for k, cv := range c {
			tv, ok := t[k]
			if !ok || !jsonContains(tv, cv) {
				return false
			}
		}
		return true
	}
	return jsonEqual(target, candidate)
}

func jsonContainsHandler(args []interface{}) (interface{}, error) {
	if len(args) != 2 && len(args) != 3 {
		return nil, fmt.Errorf("JSON_CONTAINS requires 2 or 3 arguments")
	}
	target, ok, err := jsonDoc("JSON_CONTAINS", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	candidate, ok, err := jsonDoc("JSON_CONTAINS", args, 1)
	if err != nil || !ok {
		return nil, err
	}
	if len(args) == 3 {
		path, ok := jsonArgString(args, 2)
		if !ok {
			return nil, nil
		}
		v, found, err := jsonAt(target, path)
		if err != nil || !found {
			return nil, err
		}
		target = v
	}
	return boolInt(jsonContains(target, candidate)), nil
}

func jsonContainsPathHandler(args []interface{}) (interface{}, error) {
	if len(args) < 3 {
		return nil, fmt.Errorf("JSON_CONTAINS_PATH requires at least 3 arguments")
	}
	doc, ok, err := jsonDoc("JSON_CONTAINS_PATH", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	mode, ok := jsonArgString(args, 1)
	if !ok {
		return nil, nil
	}
	all := strings.EqualFold(mode, "all")
	if !all && !strings.EqualFold(mode, "one") {
		return nil, fmt.Errorf("JSON_CONTAINS_PATH: the mode must be 'one' or 'all'")
	}
	for i := 2; i < len(args); i++ {
		path, ok := jsonArgString(args, i)
		if !ok {
			return nil, nil
		}
		var found bool
		if jp, perr := getCachedJSONPath(path); perr == nil && jp.multiMatch() {
			// A wildcard or range path exists when it matches something
			// (MySQL allows them here; it was 3149).
			v, gerr := jp.Get(doc)
			found = gerr == nil && v != nil
		} else {
			_, found, err = jsonAt(doc, path)
			if err != nil {
				return nil, err
			}
		}
		if found && !all {
			return int64(1), nil
		}
		if !found && all {
			return int64(0), nil
		}
	}
	return boolInt(all), nil
}

// jsonOverlaps reports whether two values share an array element or an
// object key-value pair; scalars overlap when equal.
func jsonOverlaps(a, b interface{}) bool {
	aa, aIsArr := a.([]interface{})
	ba, bIsArr := b.([]interface{})
	switch {
	case aIsArr && bIsArr:
		for _, x := range aa {
			for _, y := range ba {
				if jsonEqual(x, y) {
					return true
				}
			}
		}
		return false
	case aIsArr:
		for _, x := range aa {
			if jsonEqual(x, b) {
				return true
			}
		}
		return false
	case bIsArr:
		return jsonOverlaps(b, a)
	}
	ao, aIsObj := a.(map[string]interface{})
	bo, bIsObj := b.(map[string]interface{})
	if aIsObj && bIsObj {
		for k, v := range ao {
			if w, ok := bo[k]; ok && jsonEqual(v, w) {
				return true
			}
		}
		return false
	}
	return jsonEqual(a, b)
}

func jsonOverlapsHandler(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("JSON_OVERLAPS requires 2 arguments")
	}
	a, ok, err := jsonDoc("JSON_OVERLAPS", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	b, ok, err := jsonDoc("JSON_OVERLAPS", args, 1)
	if err != nil || !ok {
		return nil, err
	}
	return boolInt(jsonOverlaps(a, b)), nil
}

// jsonMemberOfHandler is value MEMBER OF (json_array): the value is a SQL
// value (a string is a JSON string), compared with each element.
func jsonMemberOfHandler(args []interface{}) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("MEMBER OF requires a value and an array")
	}
	if args[0] == nil {
		return nil, nil
	}
	arr, ok, err := jsonDoc("MEMBER OF", args, 1)
	if err != nil || !ok {
		return nil, err
	}
	var value interface{}
	switch v := args[0].(type) {
	case query.JSONText:
		// A JSON-typed value: CAST('[1]' AS JSON) MEMBER OF ('[[1]]') is 1.
		doc, ok, err := jsonDoc("MEMBER OF", []interface{}{string(v)}, 0)
		if err != nil || !ok {
			return nil, err
		}
		value = doc
	case string:
		value = v
	case StringBox:
		value = v.String()
	case bool:
		value = v
	case int64:
		value = v // exactly: 9007199254740996 is no member of [9007199254740995]
	default:
		f, ok := toFloat64(v)
		if !ok {
			return nil, fmt.Errorf("MEMBER OF: unsupported value %v", v)
		}
		value = f
	}
	elems, isArr := arr.([]interface{})
	if !isArr {
		return boolInt(jsonEqual(arr, value)), nil
	}
	for _, e := range elems {
		if jsonEqual(e, value) {
			return int64(1), nil
		}
	}
	return int64(0), nil
}

// jsonLikeMatch matches s against a LIKE pattern (% and _, escape char).
func jsonLikeMatch(s, pattern []rune, escape rune) bool {
	if len(pattern) == 0 {
		return len(s) == 0
	}
	switch p := pattern[0]; {
	case p == escape && len(pattern) > 1:
		return len(s) > 0 && s[0] == pattern[1] && jsonLikeMatch(s[1:], pattern[2:], escape)
	case p == '%':
		for i := 0; i <= len(s); i++ {
			if jsonLikeMatch(s[i:], pattern[1:], escape) {
				return true
			}
		}
		return false
	case p == '_':
		return len(s) > 0 && jsonLikeMatch(s[1:], pattern[1:], escape)
	default:
		return len(s) > 0 && s[0] == p && jsonLikeMatch(s[1:], pattern[1:], escape)
	}
}

// jsonSearchPaths appends the paths of the strings under v matching pattern.
func jsonSearchPaths(v interface{}, path string, pattern []rune, escape rune, out *[]string) {
	switch x := v.(type) {
	case string:
		if jsonLikeMatch([]rune(x), pattern, escape) {
			*out = append(*out, path)
		}
	case []interface{}:
		for i, e := range x {
			jsonSearchPaths(e, path+"["+strconv.Itoa(i)+"]", pattern, escape, out)
		}
	case map[string]interface{}:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sortMySQLJSONKeys(keys) // MySQL's member order: shorter keys first
		for _, k := range keys {
			seg := k
			if !ecmaScriptIdentifier(k) || strings.Contains(k, "$") {
				b, _ := json.Marshal(k)
				seg = string(b)
			}
			jsonSearchPaths(x[k], path+"."+seg, pattern, escape, out)
		}
	}
}

func jsonSearchHandler(args []interface{}) (interface{}, error) {
	if len(args) < 3 {
		return nil, fmt.Errorf("JSON_SEARCH requires at least 3 arguments")
	}
	doc, ok, err := jsonDoc("JSON_SEARCH", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	mode, ok := jsonArgString(args, 1)
	if !ok {
		return nil, nil
	}
	all := strings.EqualFold(mode, "all")
	if !all && !strings.EqualFold(mode, "one") {
		return nil, fmt.Errorf("JSON_SEARCH: the mode must be 'one' or 'all'")
	}
	if args[2] == nil {
		return nil, nil
	}
	pattern := []rune(ValueToStringKey(args[2]))
	escape := '\\'
	if len(args) > 3 && args[3] != nil {
		if e := []rune(ValueToStringKey(args[3])); len(e) == 1 {
			escape = e[0]
		} else if len(e) > 1 {
			return nil, fmt.Errorf("JSON_SEARCH: the escape argument must be one character")
		}
	}
	roots := []string{"$"}
	if len(args) > 4 {
		roots = roots[:0]
		for i := 4; i < len(args); i++ {
			p, ok := jsonArgString(args, i)
			if !ok {
				return nil, nil
			}
			roots = append(roots, p)
		}
	}
	var found []string
	for _, root := range roots {
		v, ok, err := jsonAt(doc, root)
		if err != nil {
			return nil, err
		}
		if ok {
			jsonSearchPaths(v, root, pattern, escape, &found)
		}
	}
	if len(found) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(found))
	unique := found[:0]
	for _, path := range found {
		if _, exists := seen[path]; !exists {
			seen[path] = struct{}{}
			unique = append(unique, path)
		}
	}
	found = unique
	if !all || len(found) == 1 {
		b, _ := json.Marshal(found[0])
		return string(b), nil
	}
	b, _ := json.Marshal(found)
	return string(b), nil
}

func jsonLengthHandler(args []interface{}) (interface{}, error) {
	if len(args) != 1 && len(args) != 2 {
		return nil, fmt.Errorf("JSON_LENGTH requires 1 or 2 arguments")
	}
	doc, ok, err := jsonDoc("JSON_LENGTH", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	if len(args) == 2 {
		path, ok := jsonArgString(args, 1)
		if !ok {
			return nil, nil
		}
		v, found, err := jsonAt(doc, path)
		if err != nil || !found {
			return nil, err
		}
		doc = v
	}
	switch x := doc.(type) {
	case []interface{}:
		return int64(len(x)), nil
	case map[string]interface{}:
		return int64(len(x)), nil
	}
	return int64(1), nil
}

func jsonDepth(v interface{}) int64 {
	var children []interface{}
	switch x := v.(type) {
	case []interface{}:
		children = x
	case map[string]interface{}:
		for _, e := range x {
			children = append(children, e)
		}
	default:
		return 1
	}
	var deepest int64
	for _, e := range children {
		if d := jsonDepth(e); d > deepest {
			deepest = d
		}
	}
	return deepest + 1
}

func jsonDepthHandler(args []interface{}) (interface{}, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("JSON_DEPTH requires 1 argument")
	}
	doc, ok, err := jsonDoc("JSON_DEPTH", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	return jsonDepth(doc), nil
}

// jsonValueHandler is JSON_VALUE(doc, path): the scalar at path, unquoted.
// jsonValueDefaultHandler is JSON_VALUE without clauses: NULL ON ERROR,
// so a document that is not JSON text is NULL, as in MySQL (it was 3141).
// JSON_VALUE_STRICT, which query.FunctionCall's clause evaluation calls,
// reports the error for its ON ERROR clause to handle.
func jsonValueDefaultHandler(args []interface{}) (interface{}, error) {
	v, err := jsonValueHandler(args)
	if err != nil && len(args) > 0 {
		if text, ok := jsonDocArg(args, 0); ok {
			if _, _, bad := jsonSyntaxError(text); bad {
				return nil, nil
			}
		}
	}
	return v, err
}

// jsonValueStrictHandler is jsonValueHandler for the clause form, which
// converts the value itself: a number stays a json.Number, so RETURNING
// SIGNED rounds the JSON number 1.5 while the JSON string "1.5" fails.
func jsonValueStrictHandler(args []interface{}) (interface{}, error) {
	return jsonValueAt(args, true)
}

func jsonValueHandler(args []interface{}) (interface{}, error) {
	return jsonValueAt(args, false)
}

func jsonValueAt(args []interface{}, numbers bool) (interface{}, error) {
	if len(args) != 2 {
		return nil, fmt.Errorf("JSON_VALUE requires 2 arguments")
	}
	doc, ok, err := jsonDocNumbers("JSON_VALUE", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	if t, typed := args[0].(query.JSONText); typed {
		// A JSON-typed document keeps its numbers as written (a
		// DECIMAL's scale: JSON_OBJECT('a', 1.50) holds 1.50).
		dec := json.NewDecoder(strings.NewReader(string(t)))
		dec.UseNumber()
		var raw interface{}
		if dec.Decode(&raw) == nil {
			doc = raw
		}
	}
	path, ok := jsonArgString(args, 1)
	if !ok {
		return nil, nil
	}
	v, found, err := jsonAt(doc, path)
	if err != nil || !found {
		return nil, err
	}
	switch x := v.(type) {
	case bool:
		return strconv.FormatBool(x), nil // MySQL's text: true, not 1
	case string, nil:
		return x, nil
	case json.Number:
		if numbers {
			return x, nil
		}
		_, typed := args[0].(query.JSONText)
		return jsonValueNumberText(x, typed), nil
	}
	// An object or array is its MySQL text ({"b": 1}).
	if t, ok := query.MySQLJSONText(v); ok {
		return t, nil
	}
	b, _ := json.Marshal(v)
	return string(b), nil
}

// jsonValueNumberText is JSON_VALUE's text of a number, a VARCHAR as
// MySQL returns it: an integer exactly, a JSON-typed document's DECIMAL as
// written (JSON_OBJECT('a', 1.50) gives 1.50), any other number as a
// double in JSON's form (1e2 is 100.0, 2.0 stays 2.0, 1.50 is 1.5).
func jsonValueNumberText(n json.Number, typed bool) string {
	if typed && strings.ContainsAny(string(n), ".eE") {
		return string(n)
	}
	return query.JSONNumberValueText(n)
}

// errJSONPathRoot is MySQL's 3153 for JSON_REMOVE of the whole document.
var errJSONPathRoot = errors.New("The path expression '$' is not allowed in this context.") //nolint:staticcheck // MySQL's message (3153)

// jsonRemoveHandler is MySQL's JSON_REMOVE(doc, path, ...): each path is
// removed in turn from the result of the previous ones; a path that does
// not exist changes nothing, a NULL argument makes the result NULL, and
// $, wildcards and ranges are errors.
func jsonRemoveHandler(args []interface{}) (interface{}, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("JSON_REMOVE requires 2 arguments")
	}
	doc, ok, err := jsonDocNumbers("JSON_REMOVE", args, 0)
	if err != nil || !ok {
		return nil, err
	}
	for i := 1; i < len(args); i++ {
		path, ok := jsonArgString(args, i)
		if !ok {
			return nil, nil
		}
		jp, err := getCachedJSONPath(path)
		if err != nil {
			return nil, fmt.Errorf("JSON_REMOVE: invalid JSON path %q: %w", path, err)
		}
		if len(jp.Segments) == 0 {
			return nil, errJSONPathRoot
		}
		for _, seg := range jp.Segments {
			if seg == "*" || seg == memberWildcard || seg == "**" || isJSONPathRange(seg) {
				return nil, errJSONPathWildcard
			}
		}
		parentSegs := jp.Segments[:len(jp.Segments)-1]
		last := jp.Segments[len(jp.Segments)-1]
		parent, found, err := jsonAt(doc, "$"+segmentsPath(parentSegs))
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		switch p := parent.(type) {
		case map[string]interface{}:
			if !strings.HasPrefix(last, "[") {
				delete(p, jsonPathMemberKey(last))
			}
		case []interface{}:
			idx, isIdx := jsonArrayIndex(last, len(p))
			if !isIdx || idx < 0 || idx >= len(p) {
				continue
			}
			out := make([]interface{}, 0, len(p)-1)
			out = append(out, p[:idx]...)
			out = append(out, p[idx+1:]...)
			doc = jsonReplaceAt(doc, parentSegs, out)
		}
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// errJSONArrayInsertPath is MySQL's 3165 for a JSON_ARRAY_INSERT path that
// does not end in an array index.
var errJSONArrayInsertPath = fmt.Errorf("A path expression is not a path to a cell in an array.") //nolint:staticcheck // MySQL's message (3165)

// jsonModifyHandler implements JSON_SET (write the path whether or not it
// exists), JSON_INSERT (add missing paths only),
// JSON_REPLACE (change existing paths only), JSON_ARRAY_APPEND (append to
// the array at path, wrapping a scalar) and JSON_ARRAY_INSERT (insert into
// an array before path's index), with (path, value) pairs applied in order.
func jsonModifyHandler(name string) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 3 || len(args)%2 == 0 {
			return nil, fmt.Errorf("%s requires a document and path/value pairs", name)
		}
		doc, ok, err := jsonDocNumbers(name, args, 0)
		if err != nil || !ok {
			return nil, err
		}
		for i := 1; i < len(args); i += 2 {
			path, ok := jsonArgString(args, i)
			if !ok {
				return nil, nil
			}
			value := jsonValueOf(args, i+1)
			if doc, err = jsonModify(name, doc, path, value); err != nil {
				return nil, err
			}
		}
		b, err := json.Marshal(doc)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
}

func jsonModify(name string, doc interface{}, path string, value interface{}) (interface{}, error) {
	jp, err := getCachedJSONPath(path)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid JSON path %q: %w", name, path, err)
	}
	if jp.multiMatch() {
		return nil, errJSONPathWildcard // JSON_REPLACE(j, '$.*', v): MySQL's 3149
	}
	if len(jp.Segments) == 0 {
		switch name {
		case "JSON_REPLACE", "JSON_SET":
			return value, nil
		case "JSON_ARRAY_APPEND":
			if arr, ok := doc.([]interface{}); ok {
				return append(arr, value), nil
			}
			return []interface{}{doc, value}, nil
		}
		return doc, nil // JSON_INSERT: $ exists; JSON_ARRAY_INSERT needs an index
	}
	parentPath := &JSONPath{Segments: jp.Segments[:len(jp.Segments)-1]}
	last := jp.Segments[len(jp.Segments)-1]
	parent, found, err := jsonAt(doc, "$"+segmentsPath(parentPath.Segments))
	if err != nil || !found {
		if name == "JSON_ARRAY_INSERT" && err == nil && !strings.HasPrefix(last, "[") {
			return nil, errJSONArrayInsertPath
		}
		return doc, err // a missing parent: nothing to change, as in MySQL
	}
	index := -1
	if strings.HasPrefix(last, "[") && strings.HasSuffix(last, "]") {
		n := 1 // a scalar is a one-element array
		if arr, ok := parent.([]interface{}); ok {
			n = len(arr)
		}
		var isIdx bool
		if index, isIdx = jsonArrayIndex(last, n); !isIdx {
			return nil, errJSONPathWildcard
		}
		if index < 0 { // last-N before the first element
			return doc, nil
		}
	}
	var updated interface{}
	switch name {
	case "JSON_SET", "JSON_INSERT", "JSON_REPLACE":
		existing := false
		switch p := parent.(type) {
		case map[string]interface{}:
			if index >= 0 {
				existing = index == 0 // an object is a one-element array
				break
			}
			_, existing = p[jsonPathMemberKey(last)]
		case []interface{}:
			existing = index >= 0 && index < len(p)
		default:
			existing = index == 0
		}
		// JSON_SET writes either way; JSON_INSERT only a new member,
		// JSON_REPLACE only an existing one.
		if name != "JSON_SET" && existing != (name == "JSON_REPLACE") {
			return doc, nil
		}
		switch p := parent.(type) {
		case map[string]interface{}:
			if index >= 0 {
				// $.a[0] of an object is the object, $.a[2] appends to it
				// wrapped in an array, as MySQL reads a non-array.
				if existing {
					updated = value
				} else {
					updated = []interface{}{parent, value}
				}
				break
			}
			p[jsonPathMemberKey(last)] = value
			return doc, nil
		case []interface{}:
			if index < 0 {
				return doc, nil
			}
			if existing {
				p[index] = value
				updated = p
			} else {
				updated = append(p, value) // past the end: appended
			}
		default:
			if index < 0 {
				return doc, nil
			}
			if existing { // $[0] of a scalar is the scalar
				updated = value
			} else {
				updated = []interface{}{parent, value}
			}
		}
	case "JSON_ARRAY_APPEND":
		target, found, err := jsonAt(doc, path)
		if err != nil || !found {
			return doc, err
		}
		if arr, ok := target.([]interface{}); ok {
			updated = append(arr, value)
		} else {
			updated = []interface{}{target, value}
		}
		return jsonReplaceAt(doc, jp.Segments, updated), nil
	case "JSON_ARRAY_INSERT":
		arr, ok := parent.([]interface{})
		if index < 0 && !strings.HasPrefix(last, "[") {
			return nil, errJSONArrayInsertPath
		}
		if index < 0 || !ok {
			return doc, nil // not an array: nothing to insert into, as in MySQL
		}
		if index > len(arr) {
			index = len(arr)
		}
		out := make([]interface{}, 0, len(arr)+1)
		out = append(out, arr[:index]...)
		out = append(out, value)
		updated = append(out, arr[index:]...)
	}
	return jsonReplaceAt(doc, parentPath.Segments, updated), nil
}

// jsonReplaceAt returns doc with the value at segments (which exists)
// replaced by v.
func jsonReplaceAt(doc interface{}, segments []string, v interface{}) interface{} {
	if len(segments) == 0 {
		return v
	}
	seg := segments[0]
	switch x := doc.(type) {
	case map[string]interface{}:
		if strings.HasPrefix(seg, "[") {
			// $[0] of an object is the object: JSON_ARRAY_APPEND(obj,
			// '$[0]', v) stored the wrapped array under the key "[0]",
			// inside the object it wraps (a cycle).
			return jsonReplaceAt(doc, segments[1:], v)
		}
		x[jsonPathMemberKey(seg)] = jsonReplaceAt(x[jsonPathMemberKey(seg)], segments[1:], v)
		return x
	case []interface{}:
		if idx, ok := jsonArrayIndex(seg, len(x)); ok && idx >= 0 && idx < len(x) {
			x[idx] = jsonReplaceAt(x[idx], segments[1:], v)
		}
		return x
	}
	return jsonReplaceAt(doc, segments[1:], v) // $[0] of a scalar
}

func segmentsPath(segments []string) string {
	var b strings.Builder
	for _, s := range segments {
		if strings.HasPrefix(s, "[") {
			b.WriteString(s)
			continue
		}
		s = jsonPathMemberKey(s)
		b.WriteByte('.')
		if !ecmaScriptIdentifier(s) || strings.Contains(s, "$") {
			q, _ := json.Marshal(s)
			b.Write(q)
		} else {
			b.WriteString(s)
		}
	}
	return b.String()
}

// jsonMergePatch applies RFC 7396: object members of patch replace or (when
// null) remove the target's; any non-object patch replaces the target.
func jsonMergePatch(target, patch interface{}) interface{} {
	p, ok := patch.(map[string]interface{})
	if !ok {
		return patch
	}
	t, ok := target.(map[string]interface{})
	if !ok {
		t = map[string]interface{}{}
	}
	for k, v := range p {
		if v == nil {
			delete(t, k)
			continue
		}
		t[k] = jsonMergePatch(t[k], v)
	}
	return t
}

// jsonMergePreserve combines arrays, merges objects key by key and wraps
// scalars into arrays, as JSON_MERGE_PRESERVE does.
func jsonMergePreserve(a, b interface{}) interface{} {
	ao, aObj := a.(map[string]interface{})
	bo, bObj := b.(map[string]interface{})
	if aObj && bObj {
		for k, v := range bo {
			if w, ok := ao[k]; ok {
				ao[k] = jsonMergePreserve(w, v)
			} else {
				ao[k] = v
			}
		}
		return ao
	}
	toArr := func(v interface{}) []interface{} {
		if arr, ok := v.([]interface{}); ok {
			return arr
		}
		return []interface{}{v}
	}
	return append(toArr(a), toArr(b)...)
}

func jsonMergeHandler(name string, merge func(a, b interface{}) interface{}) functionHandler {
	return func(args []interface{}) (interface{}, error) {
		if len(args) < 2 {
			return nil, fmt.Errorf("%s requires at least 2 arguments", name)
		}
		var result interface{}
		null := false
		for i := range args {
			// Numbers keep their type (a DOUBLE 1.0 stays 1.0, as MySQL
			// merges binary JSON), as JSON_SET's do.
			doc, ok, err := jsonDocNumbers(name, args, i)
			if err != nil {
				return nil, err
			}
			if name == "JSON_MERGE_PATCH" {
				// MySQL's merge patch: a NULL makes the result NULL until a
				// patch that is no object replaces it
				// (JSON_MERGE_PATCH(NULL, '[1]') is [1]).
				_, object := doc.(map[string]interface{})
				switch {
				case !ok:
					null = true
				case i == 0:
					result = doc
				case !object:
					result, null = doc, false
				case !null:
					result = merge(result, doc)
				}
				continue
			}
			if !ok {
				return nil, nil
			}
			if i == 0 {
				result = doc
			} else {
				result = merge(result, doc)
			}
		}
		if null {
			return nil, nil
		}
		b, err := json.Marshal(result)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
}

var (
	jsonMergePatchHandler    = jsonMergeHandler("JSON_MERGE_PATCH", jsonMergePatch)
	jsonMergePreserveHandler = jsonMergeHandler("JSON_MERGE_PRESERVE", jsonMergePreserve)
)
