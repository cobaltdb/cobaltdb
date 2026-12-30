package catalog

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// JSON_SCHEMA_VALID(schema, doc) and JSON_SCHEMA_VALIDATION_REPORT(schema,
// doc) validate a document against a JSON Schema as MySQL 8.4 does: draft
// 4 (type, enum, numeric, string, array and object keywords, allOf/anyOf/
// oneOf/not, local $ref to the schema's own parts), with "integer"
// meaning a number written without a fraction or exponent (1.0 is not
// one), and keywords of later drafts (const, format, ...) ignored. They
// were unknown functions, so a CHECK (JSON_SCHEMA_VALID(...)) table could
// not be created.

func init() {
	scalarFunctionHandlers["JSON_SCHEMA_VALID"] = jsonSchemaValidHandler
	scalarFunctionHandlers["JSON_SCHEMA_VALIDATION_REPORT"] = jsonSchemaReportHandler
}

func jsonSchemaValidHandler(args []interface{}) (interface{}, error) {
	failure, ok, err := jsonSchemaValidate("json_schema_valid", args)
	if err != nil || !ok {
		return nil, err
	}
	return failure == nil, nil
}

func jsonSchemaReportHandler(args []interface{}) (interface{}, error) {
	failure, ok, err := jsonSchemaValidate("json_schema_validation_report", args)
	if err != nil || !ok {
		return nil, err
	}
	if failure == nil {
		return `{"valid": true}`, nil
	}
	reason := fmt.Sprintf("The JSON document location '%s' failed requirement '%s' at JSON Schema location '%s'",
		failure.docLoc, failure.keyword, failure.schemaLoc)
	quote := func(s string) string {
		b, _ := json.Marshal(s)
		return string(b)
	}
	return `{"valid": false, "reason": ` + quote(reason) + `, "schema-location": ` + quote(failure.schemaLoc) +
		`, "document-location": ` + quote(failure.docLoc) + `, "schema-failed-keyword": ` + quote(failure.keyword) + `}`, nil
}

// schemaFailure is the first requirement a document failed.
type schemaFailure struct {
	docLoc, schemaLoc, keyword string
}

// jsonSchemaValidate parses both arguments and validates; ok is false for
// a NULL argument (the result is NULL).
func jsonSchemaValidate(fn string, args []interface{}) (*schemaFailure, bool, error) {
	if len(args) != 2 {
		return nil, false, fmt.Errorf("Incorrect parameter count in the call to native function '%s'", fn) //nolint:staticcheck // MySQL's message (1582)
	}
	var parsed [2]interface{}
	for i := range parsed {
		text, ok := jsonDocArg(args, i)
		if !ok {
			return nil, false, nil
		}
		dec := json.NewDecoder(strings.NewReader(text))
		dec.UseNumber()
		if err := dec.Decode(&parsed[i]); err != nil || dec.Decode(new(interface{})) != io.EOF {
			if err == nil {
				err = fmt.Errorf("The document root must not be followed by other values.") //nolint:staticcheck // the parser's words
			}
			return nil, false, fmt.Errorf("Invalid JSON text in argument %d to function %s: %q", i+1, fn, err.Error()) //nolint:staticcheck // MySQL's message (3141)
		}
	}
	schema, ok := parsed[0].(map[string]interface{})
	if !ok {
		return nil, false, fmt.Errorf("Invalid JSON type in argument 1 to function %s; an object is required.", fn) //nolint:staticcheck // MySQL's message (3146)
	}
	v := &schemaValidator{root: schema}
	return v.validate(schema, parsed[1], "#", "#", 0), true, nil
}

type schemaValidator struct {
	root map[string]interface{}
}

// schemaPointer appends a JSON pointer token, URI-fragment encoded as
// MySQL writes locations ('a b' is a%20b).
func schemaPointer(base, token string) string {
	token = strings.ReplaceAll(strings.ReplaceAll(token, "~", "~0"), "/", "~1")
	return base + "/" + strings.ReplaceAll(url.PathEscape(token), "+", "%2B")
}

func (v *schemaValidator) validate(schema map[string]interface{}, doc interface{}, docLoc, schemaLoc string, depth int) *schemaFailure {
	if depth > 64 {
		return nil
	}
	if ref, ok := schema["$ref"].(string); ok {
		// A schema with $ref is that schema (draft 4 ignores its siblings).
		target, loc, found := v.resolve(ref)
		if !found {
			return nil
		}
		return v.validate(target, doc, docLoc, loc, depth+1)
	}
	fail := func(keyword string) *schemaFailure {
		return &schemaFailure{docLoc: docLoc, schemaLoc: schemaLoc, keyword: keyword}
	}
	if t, ok := schema["type"]; ok && !schemaTypeMatches(t, doc) {
		return fail("type")
	}
	if e, ok := schema["enum"].([]interface{}); ok {
		found := false
		for _, item := range e {
			if schemaEqual(item, doc) {
				found = true
				break
			}
		}
		if !found {
			return fail("enum")
		}
	}
	switch d := doc.(type) {
	case json.Number:
		if f := v.number(schema, d); f != "" {
			return fail(f)
		}
	case string:
		n := utf8.RuneCountInString(d)
		if m, ok := schemaInt(schema["maxLength"]); ok && n > m {
			return fail("maxLength")
		}
		if m, ok := schemaInt(schema["minLength"]); ok && n < m {
			return fail("minLength")
		}
		if p, ok := schema["pattern"].(string); ok {
			if re, err := regexp.Compile(p); err == nil && !re.MatchString(d) {
				return fail("pattern")
			}
		}
	case []interface{}:
		if f := v.array(schema, d, docLoc, schemaLoc, depth); f != nil {
			return f
		}
	case map[string]interface{}:
		if f := v.object(schema, d, docLoc, schemaLoc, depth); f != nil {
			return f
		}
	}
	if all, ok := schema["allOf"].([]interface{}); ok {
		for i, s := range all {
			if sub, ok := s.(map[string]interface{}); ok {
				if f := v.validate(sub, doc, docLoc, schemaPointer(schemaPointer(schemaLoc, "allOf"), strconv.Itoa(i)), depth+1); f != nil {
					return f
				}
			}
		}
	}
	if anyOf, ok := schema["anyOf"].([]interface{}); ok {
		matched := false
		for _, s := range anyOf {
			if sub, ok := s.(map[string]interface{}); ok && v.validate(sub, doc, docLoc, schemaLoc, depth+1) == nil {
				matched = true
				break
			}
		}
		if !matched {
			return fail("anyOf")
		}
	}
	if oneOf, ok := schema["oneOf"].([]interface{}); ok {
		n := 0
		for _, s := range oneOf {
			if sub, ok := s.(map[string]interface{}); ok && v.validate(sub, doc, docLoc, schemaLoc, depth+1) == nil {
				n++
			}
		}
		if n != 1 {
			return fail("oneOf")
		}
	}
	if not, ok := schema["not"].(map[string]interface{}); ok && v.validate(not, doc, docLoc, schemaLoc, depth+1) == nil {
		return fail("not")
	}
	return nil
}

// schemaRational bounds decimal expansion before allocating exact arithmetic.
func schemaRational(value interface{}) (*big.Rat, bool) {
	n, ok := value.(json.Number)
	if !ok || len(n) > 4096 {
		return nil, false
	}
	text := string(n)
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		exp, err := strconv.Atoi(text[i+1:])
		if err != nil || exp < -4096 || exp > 4096 {
			return nil, false
		}
	}
	return new(big.Rat).SetString(text)
}

// number checks the numeric keywords, returning the one that fails.
func (v *schemaValidator) number(schema map[string]interface{}, d json.Number) string {
	if value, ok := schemaRational(d); ok {
		if m, ok := schemaRational(schema["multipleOf"]); ok && m.Sign() > 0 {
			if !new(big.Rat).Quo(value, m).IsInt() {
				return "multipleOf"
			}
		} else if m, ok := schemaFloat(schema["multipleOf"]); ok && m > 0 {
			f, _ := d.Float64()
			if q := f / m; q != math.Trunc(q) {
				return "multipleOf"
			}
		}
		for _, key := range []string{"maximum", "minimum"} {
			if m, ok := schemaRational(schema[key]); ok {
				cmp := value.Cmp(m)
				exclusiveKey := "exclusiveMaximum"
				if key == "minimum" {
					cmp = -cmp
					exclusiveKey = "exclusiveMinimum"
				}
				exclusive, _ := schema[exclusiveKey].(bool)
				if cmp > 0 || (exclusive && cmp == 0) {
					return key
				}
			} else if m, ok := schemaFloat(schema[key]); ok {
				f, _ := d.Float64()
				exclusiveKey := "exclusiveMaximum"
				if key == "minimum" {
					f, m = -f, -m
					exclusiveKey = "exclusiveMinimum"
				}
				exclusive, _ := schema[exclusiveKey].(bool)
				if f > m || (exclusive && f == m) {
					return key
				}
			}
		}
		return ""
	}
	f, err := d.Float64()
	if err != nil {
		return ""
	}
	if m, ok := schemaFloat(schema["multipleOf"]); ok && m > 0 {
		if q := f / m; q != math.Trunc(q) {
			return "multipleOf"
		}
	}
	if m, ok := schemaFloat(schema["maximum"]); ok {
		if exclusive, _ := schema["exclusiveMaximum"].(bool); (exclusive && f >= m) || f > m {
			return "maximum"
		}
	}
	if m, ok := schemaFloat(schema["minimum"]); ok {
		if exclusive, _ := schema["exclusiveMinimum"].(bool); (exclusive && f <= m) || f < m {
			return "minimum"
		}
	}
	return ""
}

func (v *schemaValidator) array(schema map[string]interface{}, d []interface{}, docLoc, schemaLoc string, depth int) *schemaFailure {
	fail := func(keyword string) *schemaFailure {
		return &schemaFailure{docLoc: docLoc, schemaLoc: schemaLoc, keyword: keyword}
	}
	switch items := schema["items"].(type) {
	case map[string]interface{}:
		for i, item := range d {
			if f := v.validate(items, item, schemaPointer(docLoc, strconv.Itoa(i)), schemaPointer(schemaLoc, "items"), depth+1); f != nil {
				return f
			}
		}
	case []interface{}:
		for i, item := range d {
			loc := schemaPointer(docLoc, strconv.Itoa(i))
			if i < len(items) {
				if sub, ok := items[i].(map[string]interface{}); ok {
					if f := v.validate(sub, item, loc, schemaPointer(schemaPointer(schemaLoc, "items"), strconv.Itoa(i)), depth+1); f != nil {
						return f
					}
				}
				continue
			}
			switch extra := schema["additionalItems"].(type) {
			case bool:
				if !extra {
					return fail("additionalItems")
				}
			case map[string]interface{}:
				if f := v.validate(extra, item, loc, schemaPointer(schemaLoc, "additionalItems"), depth+1); f != nil {
					return f
				}
			}
		}
	}
	if m, ok := schemaInt(schema["maxItems"]); ok && len(d) > m {
		return fail("maxItems")
	}
	if m, ok := schemaInt(schema["minItems"]); ok && len(d) < m {
		return fail("minItems")
	}
	if unique, _ := schema["uniqueItems"].(bool); unique {
		for i := range d {
			for j := i + 1; j < len(d); j++ {
				if schemaEqual(d[i], d[j]) {
					return fail("uniqueItems")
				}
			}
		}
	}
	return nil
}

func (v *schemaValidator) object(schema map[string]interface{}, d map[string]interface{}, docLoc, schemaLoc string, depth int) *schemaFailure {
	fail := func(keyword string) *schemaFailure {
		return &schemaFailure{docLoc: docLoc, schemaLoc: schemaLoc, keyword: keyword}
	}
	keys := make([]string, 0, len(d))
	for k := range d {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	props, _ := schema["properties"].(map[string]interface{})
	patterns, _ := schema["patternProperties"].(map[string]interface{})
	for _, k := range keys {
		matched := false
		if sub, ok := props[k].(map[string]interface{}); ok {
			matched = true
			if f := v.validate(sub, d[k], schemaPointer(docLoc, k), schemaPointer(schemaPointer(schemaLoc, "properties"), k), depth+1); f != nil {
				return f
			}
		} else if _, ok := props[k]; ok {
			matched = true
		}
		for p, s := range patterns {
			re, err := regexp.Compile(p)
			if err != nil || !re.MatchString(k) {
				continue
			}
			matched = true
			if sub, ok := s.(map[string]interface{}); ok {
				if f := v.validate(sub, d[k], schemaPointer(docLoc, k), schemaPointer(schemaPointer(schemaLoc, "patternProperties"), p), depth+1); f != nil {
					return f
				}
			}
		}
		if matched {
			continue
		}
		switch extra := schema["additionalProperties"].(type) {
		case bool:
			if !extra {
				return &schemaFailure{docLoc: schemaPointer(docLoc, k), schemaLoc: schemaLoc, keyword: "additionalProperties"}
			}
		case map[string]interface{}:
			if f := v.validate(extra, d[k], schemaPointer(docLoc, k), schemaPointer(schemaLoc, "additionalProperties"), depth+1); f != nil {
				return f
			}
		}
	}
	if req, ok := schema["required"].([]interface{}); ok {
		for _, r := range req {
			if name, ok := r.(string); ok {
				if _, present := d[name]; !present {
					return fail("required")
				}
			}
		}
	}
	if m, ok := schemaInt(schema["maxProperties"]); ok && len(d) > m {
		return fail("maxProperties")
	}
	if m, ok := schemaInt(schema["minProperties"]); ok && len(d) < m {
		return fail("minProperties")
	}
	if deps, ok := schema["dependencies"].(map[string]interface{}); ok {
		for _, k := range keys {
			switch dep := deps[k].(type) {
			case []interface{}:
				for _, r := range dep {
					if name, ok := r.(string); ok {
						if _, present := d[name]; !present {
							return fail("dependencies")
						}
					}
				}
			case map[string]interface{}:
				if f := v.validate(dep, d, docLoc, schemaPointer(schemaPointer(schemaLoc, "dependencies"), k), depth+1); f != nil {
					return f
				}
			}
		}
	}
	return nil
}

// resolve finds a local $ref ("#", "#/definitions/x") in the root schema.
func (v *schemaValidator) resolve(ref string) (map[string]interface{}, string, bool) {
	if !strings.HasPrefix(ref, "#") {
		return nil, "", false
	}
	var cur interface{} = v.root
	pointer, err := url.PathUnescape(strings.TrimPrefix(ref, "#"))
	if err != nil || (pointer != "" && !strings.HasPrefix(pointer, "/")) {
		return nil, "", false
	}
	if pointer != "" {
		for _, raw := range strings.Split(strings.TrimPrefix(pointer, "/"), "/") {
			tok := strings.ReplaceAll(strings.ReplaceAll(raw, "~1", "/"), "~0", "~")
			switch c := cur.(type) {
			case map[string]interface{}:
				cur = c[tok]
			case []interface{}:
				i, err := strconv.Atoi(tok)
				if err != nil || i < 0 || i >= len(c) {
					return nil, "", false
				}
				cur = c[i]
			default:
				return nil, "", false
			}
		}
	}
	m, ok := cur.(map[string]interface{})
	if !ok {
		return nil, "", false
	}
	loc := ref
	return m, loc, true
}

// schemaTypeMatches reports whether doc has the type (or one of the types)
// t names; "integer" is a number written without a fraction or exponent.
func schemaTypeMatches(t interface{}, doc interface{}) bool {
	matches := func(name string) bool {
		switch name {
		case "null":
			return doc == nil
		case "boolean":
			_, ok := doc.(bool)
			return ok
		case "string":
			_, ok := doc.(string)
			return ok
		case "array":
			_, ok := doc.([]interface{})
			return ok
		case "object":
			_, ok := doc.(map[string]interface{})
			return ok
		case "number":
			_, ok := doc.(json.Number)
			return ok
		case "integer":
			n, ok := doc.(json.Number)
			return ok && !strings.ContainsAny(string(n), ".eE")
		}
		return false
	}
	switch x := t.(type) {
	case string:
		return matches(x)
	case []interface{}:
		for _, item := range x {
			if name, ok := item.(string); ok && matches(name) {
				return true
			}
		}
		return false
	}
	return true
}

// schemaEqual compares two JSON values, numbers by value.
func schemaEqual(a, b interface{}) bool {
	return bytes.Equal(schemaCanonical(a), schemaCanonical(b))
}

func schemaCanonical(v interface{}) []byte {
	switch x := v.(type) {
	case json.Number:
		if n, ok := schemaRational(x); ok {
			return []byte(n.RatString())
		}
	case []interface{}:
		var buf bytes.Buffer
		buf.WriteByte('[')
		for i, item := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.Write(schemaCanonical(item))
		}
		buf.WriteByte(']')
		return buf.Bytes()
	case map[string]interface{}:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var buf bytes.Buffer
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			buf.Write(kb)
			buf.WriteByte(':')
			buf.Write(schemaCanonical(x[k]))
		}
		buf.WriteByte('}')
		return buf.Bytes()
	}
	b, _ := json.Marshal(v)
	return b
}

func schemaFloat(v interface{}) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil
}

func schemaInt(v interface{}) (int, bool) {
	f, ok := schemaFloat(v)
	if !ok || f < 0 {
		return 0, false
	}
	if f >= float64(math.MaxInt) {
		return math.MaxInt, true
	}
	return int(f), true
}
