package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	maxJSONDocumentBytes    = maxStringResultLen
	maxJSONPathBytes        = 16 << 10
	maxJSONPathSegments     = 256
	maxJSONPathSegmentBytes = 1024
	maxCachedRegexps        = 1024
	maxCachedJSONPaths      = 1024
)

var errJSONInputTooLarge = errors.New("JSON input too large")

// regexpCache caches compiled regexps for GLOB and similar per-row operations.
var regexpCache = newBoundedRegexpCache(maxCachedRegexps)

func getCachedRegexp(pattern string) (*regexp.Regexp, error) {
	if re, ok := regexpCache.get(pattern); ok {
		return re, nil
	}
	if err := icuPatternCheck(pattern); err != nil {
		return nil, err
	}
	re, err := regexp.Compile(icuRegexp(pattern))
	if err != nil {
		return nil, mysqlRegexpError(pattern, err)
	}
	regexpCache.set(pattern, re)
	return re, nil
}

type boundedRegexpCache struct {
	mu    sync.Mutex
	limit int
	order []string
	items map[string]*regexp.Regexp
}

func newBoundedRegexpCache(limit int) *boundedRegexpCache {
	return &boundedRegexpCache{
		limit: limit,
		order: make([]string, 0, limit),
		items: make(map[string]*regexp.Regexp),
	}
}

func (c *boundedRegexpCache) get(key string) (*regexp.Regexp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	re, ok := c.items[key]
	return re, ok
}

func (c *boundedRegexpCache) set(key string, value *regexp.Regexp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.items[key]; exists {
		c.items[key] = value
		return
	}
	c.evictIfFull()
	c.items[key] = value
	c.order = append(c.order, key)
}

func (c *boundedRegexpCache) evictIfFull() {
	if c.limit <= 0 {
		clear(c.items)
		c.order = c.order[:0]
		return
	}
	for len(c.items) >= c.limit && len(c.order) > 0 {
		key := c.order[0]
		copy(c.order, c.order[1:])
		c.order = c.order[:len(c.order)-1]
		delete(c.items, key)
	}
}

func unmarshalJSONInput(input string, target interface{}) error {
	if len(input) > maxJSONDocumentBytes {
		return fmt.Errorf("%w: maximum allowed size is %d bytes", errJSONInputTooLarge, maxJSONDocumentBytes)
	}
	return json.Unmarshal([]byte(input), target)
}

// memberWildcard is the segment of $.* (every member of an object);
// "*" is $[*] (every element of an array).
const memberWildcard = ".*"

// sortMySQLJSONKeys orders object keys as MySQL stores them: shorter keys
// first, then by bytes.
func sortMySQLJSONKeys(keys []string) {
	sort.Slice(keys, func(a, b int) bool {
		if len(keys[a]) != len(keys[b]) {
			return len(keys[a]) < len(keys[b])
		}
		return keys[a] < keys[b]
	})
}

// JSONPath represents a parsed JSON path
type JSONPath struct {
	Segments []string
}

// ParseJSONPath parses a JSON path string like '$.foo.bar[0].baz'
func ParseJSONPath(path string) (*JSONPath, error) {
	path = strings.TrimSpace(path)
	if len(path) > maxJSONPathBytes {
		return nil, fmt.Errorf("JSON path too large: maximum allowed size is %d bytes", maxJSONPathBytes)
	}

	// MySQL's grammar decides what is a path (3143 at MySQL's position),
	// and the whitespace it allows between legs is dropped.
	normalized, err := mysqlJSONPath(path)
	if err != nil {
		return nil, err
	}
	path = normalized[1:]
	if strings.HasPrefix(path, "**") {
		path = "." + path // $**.k: the ** segment
	} else if path != "" && !strings.HasPrefix(path, ".") && !strings.HasPrefix(path, "[") {
		return nil, fmt.Errorf("invalid JSON path expression: expected . or [ after $")
	}

	var segments []string
	remaining := path

	for len(remaining) > 0 {
		if remaining[0] == '.' {
			// Dot notation: .key
			remaining = remaining[1:]
			if len(remaining) == 0 {
				break
			}
			if remaining[0] == '"' {
				// MySQL's quoted member name: $."key" (Django quotes every
				// key; the quotes were taken as part of the name).
				end := 1
				for end < len(remaining) && remaining[end] != '"' {
					if remaining[end] == '\\' {
						end++
					}
					end++
				}
				if end >= len(remaining) {
					return nil, fmt.Errorf("unclosed string in JSON path")
				}
				var key string
				if err := json.Unmarshal([]byte(remaining[:end+1]), &key); err != nil {
					return nil, fmt.Errorf("invalid string in JSON path: %w", err)
				}
				if err := appendJSONPathSegment(&segments, key); err != nil {
					return nil, err
				}
				remaining = remaining[end+1:]
				continue
			}
			// Find the end of the key
			end := 0
			for end < len(remaining) {
				c := remaining[end]
				if c == '.' || c == '[' {
					break
				}
				end++
			}
			if end == 0 {
				return nil, fmt.Errorf("invalid JSON path: empty key")
			}
			seg := remaining[:end]
			if seg == "*" {
				seg = memberWildcard // $.* (a quoted $."*" is the key *)
			}
			if err := appendJSONPathSegment(&segments, seg); err != nil {
				return nil, err
			}
			remaining = remaining[end:]
		} else if remaining[0] == '[' {
			// Bracket notation: [0] or ["key"] or ['key']
			remaining = remaining[1:]
			if len(remaining) == 0 {
				return nil, fmt.Errorf("invalid JSON path: incomplete bracket")
			}

			if remaining[0] == '"' || remaining[0] == '\'' {
				// String key: ["key"] or ['key']
				quote := remaining[0]
				remaining = remaining[1:]
				end := 0
				for end < len(remaining) {
					if quote == '"' && remaining[end] == '\\' {
						end += 2
						continue
					}
					if remaining[end] == quote {
						break
					}
					end++
				}
				if end >= len(remaining) {
					return nil, fmt.Errorf("unclosed string in JSON path")
				}
				key := remaining[:end]
				if quote == '"' {
					if err := json.Unmarshal([]byte(`"`+key+`"`), &key); err != nil {
						return nil, fmt.Errorf("invalid string in JSON path: %w", err)
					}
				}
				if err := appendJSONPathSegment(&segments, key); err != nil {
					return nil, err
				}
				remaining = remaining[end+1:]
				if len(remaining) == 0 || remaining[0] != ']' {
					return nil, fmt.Errorf("expected ] in JSON path")
				}
				remaining = remaining[1:]
			} else {
				// Array index: [0]
				end := 0
				for end < len(remaining) {
					if remaining[end] == ']' {
						break
					}
					end++
				}
				if end >= len(remaining) {
					return nil, fmt.Errorf("unclosed bracket in JSON path")
				}
				indexStr := remaining[:end]
				// Check if it's a wildcard *
				if indexStr == "*" {
					if err := appendJSONPathSegment(&segments, "*"); err != nil {
						return nil, err
					}
				} else {
					seg, ok := normalizeJSONIndex(indexStr)
					if !ok {
						return nil, fmt.Errorf("invalid array index: %s", indexStr)
					}
					if err := appendJSONPathSegment(&segments, seg); err != nil {
						return nil, err
					}
				}
				remaining = remaining[end+1:]
			}
		} else {
			return nil, fmt.Errorf("invalid JSON path: expected . or [ at position %d", len(path)-len(remaining))
		}
	}

	return &JSONPath{Segments: segments}, nil
}

// normalizeJSONIndex parses the inside of a path's brackets: an index
// (3), MySQL's last or last-N, or a range M to N of those; it returns the
// segment ("[3]", "[last-1]", "[0 to last]"). A range whose ends are both
// numbers must not run backwards.
func normalizeJSONIndex(s string) (string, bool) {
	index := func(x string) (string, bool) {
		x = strings.TrimSpace(x)
		if rest, ok := strings.CutPrefix(x, "last"); ok {
			rest = strings.TrimSpace(rest)
			if rest == "" {
				return "last", true
			}
			n, ok := strings.CutPrefix(rest, "-")
			if !ok {
				return "", false
			}
			k, err := strconv.Atoi(strings.TrimSpace(n))
			if err != nil || k < 0 {
				return "", false
			}
			return "last-" + strconv.Itoa(k), true
		}
		k, err := strconv.Atoi(x)
		if err != nil {
			return "", false
		}
		return strconv.Itoa(k), true
	}
	if from, to, isRange := strings.Cut(s, " to "); isRange {
		lo, ok1 := index(from)
		hi, ok2 := index(to)
		if !ok1 || !ok2 {
			return "", false
		}
		l, err1 := strconv.Atoi(lo)
		h, err2 := strconv.Atoi(hi)
		if err1 == nil && err2 == nil && l > h {
			return "", false
		}
		return "[" + lo + " to " + hi + "]", true
	}
	x, ok := index(s)
	if !ok {
		return "", false
	}
	return "[" + x + "]", true
}

// jsonIndexValue resolves an index (3, last, last-N) against an array of
// n elements; the result may be out of range.
func jsonIndexValue(x string, n int) (int, bool) {
	if x == "last" {
		return n - 1, true
	}
	if rest, ok := strings.CutPrefix(x, "last-"); ok {
		k, err := strconv.Atoi(rest)
		if err != nil {
			return 0, false
		}
		return n - 1 - k, true
	}
	k, err := strconv.Atoi(x)
	if err != nil {
		return 0, false
	}
	return k, true
}

// jsonArrayIndex resolves an index segment ("[3]", "[last]", "[last-2]")
// against an array of n elements (a scalar counts as one); ok is false
// for other segments, ranges included. The index may be out of range.
func jsonArrayIndex(seg string, n int) (int, bool) {
	if !strings.HasPrefix(seg, "[") || !strings.HasSuffix(seg, "]") || strings.Contains(seg, " to ") {
		return 0, false
	}
	return jsonIndexValue(seg[1:len(seg)-1], n)
}

// jsonArrayRange resolves a range segment ("[1 to last]") against an
// array of n elements, clipped to it; empty is true when no element is in
// it.
func jsonArrayRange(seg string, n int) (lo, hi int, isRange, empty bool) {
	if !strings.HasPrefix(seg, "[") || !strings.HasSuffix(seg, "]") {
		return 0, 0, false, false
	}
	from, to, ok := strings.Cut(seg[1:len(seg)-1], " to ")
	if !ok {
		return 0, 0, false, false
	}
	lo, _ = jsonIndexValue(from, n)
	hi, _ = jsonIndexValue(to, n)
	if lo < 0 {
		lo = 0
	}
	if hi > n-1 {
		hi = n - 1
	}
	return lo, hi, true, lo > hi
}

// isJSONPathRange reports a range segment ([M to N]).
func isJSONPathRange(seg string) bool {
	return strings.HasPrefix(seg, "[") && strings.Contains(seg, " to ")
}

func appendJSONPathSegment(segments *[]string, segment string) error {
	if len(segment) > maxJSONPathSegmentBytes {
		return fmt.Errorf("JSON path segment too large: maximum allowed size is %d bytes", maxJSONPathSegmentBytes)
	}
	if len(*segments) >= maxJSONPathSegments {
		return fmt.Errorf("JSON path segment count exceeds maximum (%d)", maxJSONPathSegments)
	}
	*segments = append(*segments, segment)
	return nil
}

// appendJSONMatches adds what rest found to the matches of a wildcard or
// range: one value, or, when rest itself has a wildcard or range (its
// result is the array of its matches), each of its matches, so
// $.a[*].c[*] is the flat list of every c's elements, as in MySQL (it
// was an array per element).
func appendJSONMatches(result []interface{}, val interface{}, rest *JSONPath) []interface{} {
	if rest.multiMatch() {
		if arr, ok := val.([]interface{}); ok {
			return append(result, arr...)
		}
	}
	return append(result, val)
}

// multiMatch reports a path with a wildcard, ** or an array range, whose
// result is the array of its matches.
func (jp *JSONPath) multiMatch() bool {
	for _, seg := range jp.Segments {
		if seg == "*" || seg == "**" || seg == memberWildcard || isJSONPathRange(seg) {
			return true
		}
	}
	return false
}

// Get retrieves a value from data using the JSON path
// maxJSONNestingDepth bounds the $** walk (MySQL's documents nest at most
// 100 levels).
const maxJSONNestingDepth = 100

func (jp *JSONPath) Get(data interface{}) (interface{}, error) {
	current := data

	for i, segment := range jp.Segments {
		if current == nil {
			return nil, nil
		}

		// $**.path: every match of the rest of the path at any depth below,
		// as an array (MySQL's recursive wildcard; objects in MySQL's key
		// order, shorter keys first).
		if segment == "**" {
			rest := &JSONPath{Segments: jp.Segments[i+1:]}
			var result []interface{}
			var visit func(v interface{}, depth int)
			visit = func(v interface{}, depth int) {
				if depth > maxJSONNestingDepth {
					return
				}
				// Pre-order, the node itself first ($**.b includes a b
				// at this level), then its members.
				if val, err := rest.Get(v); err == nil && val != nil {
					result = appendJSONMatches(result, val, rest)
				}
				switch x := v.(type) {
				case map[string]interface{}:
					keys := make([]string, 0, len(x))
					for k := range x {
						keys = append(keys, k)
					}
					sortMySQLJSONKeys(keys)
					for _, k := range keys {
						visit(x[k], depth+1)
					}
				case []interface{}:
					for _, e := range x {
						visit(e, depth+1)
					}
				}
			}
			visit(current, 0)
			if len(result) == 0 {
				return nil, nil
			}
			return result, nil
		}

		// $.*: every member's value (objects only), in MySQL's key order,
		// with the rest of the path applied to each.
		if segment == memberWildcard {
			obj, ok := current.(map[string]interface{})
			if !ok || len(obj) == 0 {
				return nil, nil
			}
			keys := make([]string, 0, len(obj))
			for k := range obj {
				keys = append(keys, k)
			}
			sortMySQLJSONKeys(keys)
			rest := &JSONPath{Segments: jp.Segments[i+1:]}
			var result []interface{}
			for _, k := range keys {
				// A member the rest of the path does not reach adds
				// nothing (it is no error), as in MySQL.
				if val, err := rest.Get(obj[k]); err == nil && val != nil {
					result = appendJSONMatches(result, val, rest)
				}
			}
			if len(result) == 0 {
				return nil, nil
			}
			return result, nil
		}

		// Handle wildcard
		if segment == "*" {
			if i == len(jp.Segments)-1 {
				// Return array at final position; nothing matched in an
				// empty one or in a non-array ($[*] of [] or of an object
				// is NULL in MySQL: [*] does not wrap a scalar as [0] does).
				if arr, ok := current.([]interface{}); !ok || len(arr) == 0 {
					return nil, nil
				}
				return current, nil
			}
			// Recursively apply remaining path to each array element
			arr, ok := current.([]interface{})
			if !ok {
				return nil, nil
			}
			if len(arr) == 0 {
				return nil, nil
			}
			remaining := jp.Segments[i+1:]
			result := make([]interface{}, 0, len(arr))
			subPath := &JSONPath{Segments: remaining}
			for _, elem := range arr {
				// An element the rest of the path does not reach (a number
				// or an object without the key in $.a[*].b) adds nothing;
				// its error made the whole extraction NULL.
				if val, err := subPath.Get(elem); err == nil && val != nil {
					result = appendJSONMatches(result, val, subPath)
				}
			}
			if len(result) == 0 {
				return nil, nil
			}
			return result, nil
		}

		// $[M to N]: the elements in the range, with the rest of the path
		// applied to each, as an array (a scalar is a one-element array).
		if isJSONPathRange(segment) {
			arr, ok := current.([]interface{})
			if !ok {
				arr = []interface{}{current}
			}
			lo, hi, _, empty := jsonArrayRange(segment, len(arr))
			if empty {
				return nil, nil
			}
			rest := &JSONPath{Segments: jp.Segments[i+1:]}
			var result []interface{}
			for _, elem := range arr[lo : hi+1] {
				val, err := rest.Get(elem)
				if err == nil && val != nil {
					result = appendJSONMatches(result, val, rest)
				}
			}
			if len(result) == 0 {
				return nil, nil
			}
			return result, nil
		}

		// Check if it's an array index
		if strings.HasPrefix(segment, "[") && strings.HasSuffix(segment, "]") {
			arr, ok := current.([]interface{})
			if !ok {
				// A scalar is a one-element array: $[0] and $[last] of 5 are 5.
				if idx, isIdx := jsonArrayIndex(segment, 1); isIdx && idx == 0 {
					continue
				}
				return nil, nil
			}
			idx, isIdx := jsonArrayIndex(segment, len(arr))
			if !isIdx {
				return nil, fmt.Errorf("invalid array index: %s", segment)
			}
			if idx < 0 || idx >= len(arr) {
				return nil, nil
			}
			current = arr[idx]
		} else {
			// Object key
			obj, ok := current.(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("cannot access property %q on non-object", segment)
			}
			val, exists := obj[segment]
			if !exists {
				return nil, fmt.Errorf("property %q not found", segment)
			}
			current = val
		}
	}

	return current, nil
}

// jsonPathCache caches parsed JSONPath objects for reuse across rows.
var jsonPathCache = newBoundedJSONPathCache(maxCachedJSONPaths)

func getCachedJSONPath(path string) (*JSONPath, error) {
	if jp, ok := jsonPathCache.get(path); ok {
		return jp, nil
	}
	jp, err := ParseJSONPath(path)
	if err != nil {
		return nil, err
	}
	jsonPathCache.set(path, jp)
	return jp, nil
}

type boundedJSONPathCache struct {
	mu    sync.Mutex
	limit int
	order []string
	items map[string]*JSONPath
}

func newBoundedJSONPathCache(limit int) *boundedJSONPathCache {
	return &boundedJSONPathCache{
		limit: limit,
		order: make([]string, 0, limit),
		items: make(map[string]*JSONPath),
	}
}

func (c *boundedJSONPathCache) get(key string) (*JSONPath, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	jp, ok := c.items[key]
	return jp, ok
}

func (c *boundedJSONPathCache) set(key string, value *JSONPath) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.items[key]; exists {
		c.items[key] = value
		return
	}
	c.evictIfFull()
	c.items[key] = value
	c.order = append(c.order, key)
}

func (c *boundedJSONPathCache) evictIfFull() {
	if c.limit <= 0 {
		clear(c.items)
		c.order = c.order[:0]
		return
	}
	for len(c.items) >= c.limit && len(c.order) > 0 {
		key := c.order[0]
		copy(c.order, c.order[1:])
		c.order = c.order[:len(c.order)-1]
		delete(c.items, key)
	}
}

// JSONExtract extracts a value from JSON using a path
// jsonExtractNumberText is the text a number at path is written with in
// jsonData ("5000.00"), or false when path holds no number.
func jsonExtractNumberText(jsonData, path string) (string, bool) {
	jp, err := getCachedJSONPath(path)
	if err != nil {
		return "", false
	}
	if len(jsonData) > maxJSONDocumentBytes {
		return "", false
	}
	dec := json.NewDecoder(strings.NewReader(jsonData))
	dec.UseNumber() // numbers stay json.Number, with their text
	var data interface{}
	if dec.Decode(&data) != nil {
		return "", false
	}
	val, err := jp.Get(data)
	if err != nil {
		return "", false
	}
	num, ok := val.(json.Number)
	return string(num), ok
}

func JSONExtract(jsonData, path string) (interface{}, error) {
	if jsonData == "" {
		return nil, nil
	}

	jp, err := getCachedJSONPath(path)
	if err != nil {
		return nil, fmt.Errorf("invalid JSON path: %w", err)
	}

	data, err := unmarshalJSONExact(jsonData)
	if err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}

	val, err := jp.Get(data)
	if err != nil {
		// A path that does not exist in the document yields SQL NULL (MySQL
		// JSON_EXTRACT semantics), not an error. Previously projection errors
		// were silently converted to NULL, which masked this; with projection
		// errors now propagated, the missing-path case must be NULL here.
		return nil, nil //nolint:nilerr // missing path => SQL NULL by design
	}
	if num, ok := val.(json.Number); ok {
		val = exactJSONScalar(num) // an exact big integer as its number
	}
	if val == nil && jp.holdsNull(data) {
		// A JSON null at the path is a JSON value, not SQL NULL: in MySQL
		// JSON_EXTRACT('{"w":null}', '$.w') IS NULL is false and ->> gives
		// 'null'. Only a missing path is SQL NULL.
		return query.JSONText("null"), nil
	}
	return val, nil
}

// holdsNull reports whether the path, made of object keys and array
// indexes only, exists in data and holds a JSON null (Get returns nil for
// that and for several kinds of missing path alike).
func (jp *JSONPath) holdsNull(data interface{}) bool {
	current := data
	for _, segment := range jp.Segments {
		if strings.HasPrefix(segment, "[") && strings.HasSuffix(segment, "]") {
			arr, ok := current.([]interface{})
			if !ok {
				// A scalar is a one-element array, as in Get:
				// JSON_EXTRACT('null', '$[0]') is a JSON null.
				if idx, isIdx := jsonArrayIndex(segment, 1); isIdx && idx == 0 {
					continue
				}
				return false
			}
			idx, isIdx := jsonArrayIndex(segment, len(arr))
			if !isIdx || idx < 0 || idx >= len(arr) {
				return false
			}
			current = arr[idx]
			continue
		}
		if segment == "*" || segment == memberWildcard {
			return false
		}
		obj, ok := current.(map[string]interface{})
		if !ok {
			return false
		}
		val, exists := obj[segment]
		if !exists {
			return false
		}
		current = val
	}
	return current == nil
}

// JSONSet sets a value in JSON using a path
func JSONSet(jsonData, path, value string) (string, error) {
	var data interface{}
	if jsonData == "" {
		data = make(map[string]interface{})
	} else {
		if err := unmarshalJSONInput(jsonData, &data); err != nil {
			return "", fmt.Errorf("invalid JSON: %w", err)
		}
	}

	jp, err := ParseJSONPath(path)
	if err != nil {
		return "", fmt.Errorf("invalid JSON path: %w", err)
	}

	// Parse the value
	var newValue interface{}
	if err := unmarshalJSONInput(value, &newValue); err != nil {
		if errors.Is(err, errJSONInputTooLarge) {
			return "", fmt.Errorf("invalid JSON value: %w", err)
		}
		// If it fails, treat as string
		newValue = value
	}

	// Set the value
	if err := jp.Set(&data, newValue); err != nil {
		return "", err
	}

	result, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	return string(result), nil
}

// Set sets a value at the JSON path
func (jp *JSONPath) Set(data interface{}, value interface{}) error {
	if len(jp.Segments) == 0 {
		return fmt.Errorf("empty JSON path")
	}

	// Unwrap *interface{} pointer if present
	current := data
	if ptr, ok := current.(*interface{}); ok {
		current = *ptr
	}

	path := jp.Segments[:len(jp.Segments)-1]

	// Navigate to parent
	for _, segment := range path {
		if current == nil {
			return fmt.Errorf("path not found")
		}

		if strings.HasPrefix(segment, "[") && strings.HasSuffix(segment, "]") {
			arr, ok := current.([]interface{})
			if !ok {
				return fmt.Errorf("not an array at segment %s", segment)
			}
			idx, isIdx := jsonArrayIndex(segment, len(arr))
			if !isIdx {
				if isJSONPathRange(segment) {
					return errJSONPathWildcard
				}
				return fmt.Errorf("invalid array index: %s", segment)
			}
			if idx < 0 || idx >= len(arr) {
				return fmt.Errorf("array index out of bounds: %d", idx)
			}
			current = arr[idx]
		} else {
			obj, ok := current.(map[string]interface{})
			if !ok {
				return fmt.Errorf("not an object at segment %s", segment)
			}
			current = obj[segment]
		}
	}

	// Set the final segment
	lastSegment := jp.Segments[len(jp.Segments)-1]
	if strings.HasPrefix(lastSegment, "[") && strings.HasSuffix(lastSegment, "]") {
		arr, ok := current.([]interface{})
		if !ok {
			return fmt.Errorf("not an array at segment %s", lastSegment)
		}
		idx, isIdx := jsonArrayIndex(lastSegment, len(arr))
		if !isIdx {
			if isJSONPathRange(lastSegment) {
				return errJSONPathWildcard
			}
			return fmt.Errorf("invalid array index: %s", lastSegment)
		}
		if idx < 0 || idx >= len(arr) {
			return fmt.Errorf("array index out of bounds: %d", idx)
		}
		arr[idx] = value
	} else {
		obj, ok := current.(map[string]interface{})
		if !ok {
			return fmt.Errorf("not an object at segment %s", lastSegment)
		}
		obj[lastSegment] = value
	}

	return nil
}

// JSONRemove removes a value from JSON using a path
func JSONRemove(jsonData, path string) (string, error) {
	var data interface{}
	if jsonData == "" {
		return "", nil
	}

	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}

	jp, err := ParseJSONPath(path)
	if err != nil {
		return "", fmt.Errorf("invalid JSON path: %w", err)
	}

	if err := jp.Remove(&data); err != nil {
		return "", err
	}

	result, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	return string(result), nil
}

// Remove removes a value at the JSON path
// Note: For array elements, this modifies the slice in place. The caller must ensure
// the modified data is used (via the returned JSON from JSONRemove).
func (jp *JSONPath) Remove(dataPtr *interface{}) error {
	if len(jp.Segments) == 0 {
		return fmt.Errorf("empty JSON path")
	}

	// For root removal (single segment), handle specially
	if len(jp.Segments) == 1 && jp.Segments[0] == "$" {
		*dataPtr = nil
		return nil
	}

	// Use parent tracking to properly update references
	type parentInfo struct {
		obj   map[string]interface{}
		arr   []interface{}
		key   string
		index int
		isArr bool
	}

	current := *dataPtr
	var parents []parentInfo

	// Navigate to target, tracking parents
	for i, segment := range jp.Segments {
		if segment == "$" {
			continue
		}

		if current == nil {
			return fmt.Errorf("path not found at segment %s", segment)
		}

		if strings.HasPrefix(segment, "[") && strings.HasSuffix(segment, "]") {
			idxStr := segment[1 : len(segment)-1]
			idx, err := strconv.Atoi(idxStr)
			if err != nil {
				return fmt.Errorf("invalid array index: %s", idxStr)
			}

			arr, ok := current.([]interface{})
			if !ok {
				return fmt.Errorf("not an array at segment %s", segment)
			}
			if idx < 0 || idx >= len(arr) {
				return fmt.Errorf("array index out of bounds: %d", idx)
			}

			parents = append(parents, parentInfo{arr: arr, index: idx, isArr: true})
			current = arr[idx]
		} else {
			obj, ok := current.(map[string]interface{})
			if !ok {
				return fmt.Errorf("not an object at segment %s", segment)
			}

			// Check if key exists
			if _, exists := obj[segment]; !exists {
				return fmt.Errorf("key not found: %s", segment)
			}

			parents = append(parents, parentInfo{obj: obj, key: segment, isArr: false})
			current = obj[segment]
		}

		_ = i
	}

	// Remove the final segment
	if len(parents) == 0 {
		return fmt.Errorf("no parent found for removal")
	}

	parent := parents[len(parents)-1]
	if parent.isArr {
		// Splice the element out into a genuinely shorter slice and write that
		// shorter slice back into the array's own container (the grandparent, or
		// the document root). Shifting in place and nil-ing the tail (the old
		// behavior) left a spurious trailing null, e.g.
		// JSON_REMOVE('[1,2,3]','$[0]') -> "[2,3,null]".
		arr := parent.arr
		idx := parent.index
		newArr := make([]interface{}, 0, len(arr)-1)
		newArr = append(newArr, arr[:idx]...)
		newArr = append(newArr, arr[idx+1:]...)
		if len(parents) >= 2 {
			gp := parents[len(parents)-2]
			if gp.isArr {
				gp.arr[gp.index] = newArr
			} else {
				gp.obj[gp.key] = newArr
			}
		} else {
			*dataPtr = newArr
		}
	} else {
		delete(parent.obj, parent.key)
	}

	return nil
}

// JSONArrayLength returns the length of a JSON array
func JSONArrayLength(jsonData string) (int, error) {
	if jsonData == "" {
		return 0, nil
	}

	var data interface{}
	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return 0, fmt.Errorf("invalid JSON: %w", err)
	}

	arr, ok := data.([]interface{})
	if !ok {
		return 0, nil
	}

	return len(arr), nil
}

// JSONKeys returns the keys of a JSON object
func JSONKeys(jsonData string) ([]string, error) {
	if jsonData == "" {
		return nil, nil
	}

	var data interface{}
	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}

	obj, ok := data.(map[string]interface{})
	if !ok {
		return nil, nil
	}

	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	return keys, nil
}

// JSONPretty prints JSON in a pretty format
func JSONPretty(jsonData string) (string, error) {
	if jsonData == "" {
		return "", nil
	}

	var data interface{}
	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}

	result, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return "", err
	}
	return string(result), nil
}

// JSONMinify returns minified JSON
func JSONMinify(jsonData string) (string, error) {
	if jsonData == "" {
		return "", nil
	}

	var data interface{}
	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}

	result, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	return string(result), nil
}

// JSONMerge merges two JSON values
func JSONMerge(json1, json2 string) (string, error) {
	var data1, data2 interface{}

	if json1 != "" {
		if err := unmarshalJSONInput(json1, &data1); err != nil {
			return "", fmt.Errorf("invalid JSON: %w", err)
		}
	}

	if json2 != "" {
		if err := unmarshalJSONInput(json2, &data2); err != nil {
			return "", fmt.Errorf("invalid JSON: %w", err)
		}
	}

	merged := mergeJSON(data1, data2)
	result, err := json.Marshal(merged)
	if err != nil {
		return "", err
	}
	return string(result), nil
}

func mergeJSON(a, b interface{}) interface{} {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}

	objA, okA := a.(map[string]interface{})
	objB, okB := b.(map[string]interface{})

	if okA && okB {
		result := make(map[string]interface{})
		for k, v := range objA {
			result[k] = v
		}
		for k, v := range objB {
			result[k] = mergeJSON(result[k], v)
		}
		return result
	}

	arrA, okA := a.([]interface{})
	arrB, okB := b.([]interface{})

	if okA && okB {
		result := make([]interface{}, len(arrA)+len(arrB))
		copy(result, arrA)
		copy(result[len(arrA):], arrB)
		return result
	}

	// If types don't match, b overwrites a
	return b
}

// JSONEach iterates over JSON object key-value pairs
func JSONEach(jsonData string) (map[string]interface{}, error) {
	if jsonData == "" {
		return nil, nil
	}

	var data interface{}
	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}

	obj, ok := data.(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("JSON is not an object")
	}

	return obj, nil
}

// JSONType returns the type of a JSON value
func JSONType(jsonData, path string) (string, error) {
	var data interface{}

	if jsonData == "" {
		return "null", nil
	}

	if err := unmarshalJSONInput(jsonData, &data); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}

	if path != "" {
		jp, err := ParseJSONPath(path)
		if err != nil {
			return "", fmt.Errorf("invalid JSON path: %w", err)
		}
		data, err = jp.Get(data)
		if err != nil {
			return "", err
		}
	}

	if data == nil {
		return "null", nil
	}

	switch data.(type) {
	case string:
		return "string", nil
	case float64, int64:
		return "number", nil
	case bool:
		return "boolean", nil
	case []interface{}:
		return "array", nil
	case map[string]interface{}:
		return "object", nil
	default:
		return "unknown", nil
	}
}

// JSONQuote quotes a string as a JSON string
// Note: json.Marshal for strings rarely fails, but we handle the error just in case
func JSONQuote(value string) string {
	result, err := json.Marshal(value)
	if err != nil {
		// This should never happen for valid strings, but return empty quoted string as fallback
		return `""`
	}
	return string(result)
}

// JSONUnquote unquotes a JSON string
func JSONUnquote(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	// MySQL returns a value that is not a JSON string (an array, a number,
	// text without quotes, or one quote without its closing one: '"abc')
	// unchanged.
	if value[0] != '"' || len(value) < 2 || value[len(value)-1] != '"' {
		return value, nil
	}

	// Check if it's a quoted string
	var result string
	if err := unmarshalJSONInput(value, &result); err != nil {
		reason, pos := "Invalid value.", 0
		for i := 1; i < len(value)-1; i++ {
			if value[i] == '\\' {
				if i+1 < len(value)-1 && strings.IndexByte(`"\\/bfnrtu`, value[i+1]) < 0 {
					reason, pos = "Invalid escape character in string.", i
					break
				}
				i++
			}
		}
		return "", fmt.Errorf("Invalid JSON text in argument 1 to function json_unquote: %q at position %d.", reason, pos) //nolint:staticcheck // MySQL's message (3141)
	}
	return result, nil
}

// IsValidJSON checks if a string is valid JSON
func IsValidJSON(jsonData string) bool {
	if jsonData == "" {
		return false
	}
	var data interface{}
	return unmarshalJSONInput(jsonData, &data) == nil
}

// RegexMatch checks if a string matches a regex pattern (uses package-level cache)
func RegexMatch(str, pattern string) (bool, error) {
	re, err := getCachedRegexp(pattern)
	if err != nil {
		return false, err
	}
	return re.MatchString(str), nil
}

// RegexReplace replaces matches of a regex pattern (uses package-level cache)
func RegexReplace(str, pattern, replacement string) (string, error) {
	re, err := getCachedRegexp(pattern)
	if err != nil {
		return "", err
	}
	if !re.MatchString(str) {
		return str, nil
	}
	template, err := icuReplacement(replacement, re)
	if err != nil {
		return "", err
	}
	return re.ReplaceAllString(str, template), nil
}

// icuReplacement turns a REGEXP_REPLACE replacement, written in ICU's
// syntax, into a Go template: a backslash makes the next character
// literal ('a\\b' is ab, '\\$1' a dollar and 1; a trailing one is
// dropped), $n names the longest group number that exists ($10 with one
// group is group 1 and 0; a group past them is 3686) and ${name} a named
// group; any other $ is 3887, as in MySQL. Go's $1x named group "1x".
func icuReplacement(repl string, re *regexp.Regexp) (string, error) {
	if !strings.ContainsAny(repl, "\\$") {
		return repl, nil
	}
	groups := re.NumSubexp()
	var b strings.Builder
	rs := []rune(repl)
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; {
		case c == '\\':
			if i+1 < len(rs) {
				i++
				if rs[i] == '$' {
					b.WriteString("$$")
				} else {
					b.WriteRune(rs[i])
				}
			}
		case c == '$':
			switch {
			case i+1 < len(rs) && rs[i+1] >= '0' && rs[i+1] <= '9':
				n := int(rs[i+1] - '0')
				i++
				for i+1 < len(rs) && rs[i+1] >= '0' && rs[i+1] <= '9' && n*10+int(rs[i+1]-'0') <= groups {
					n = n*10 + int(rs[i+1]-'0')
					i++
				}
				if n > groups {
					return "", errRegexpIndexOutOfBound
				}
				b.WriteString("${" + strconv.Itoa(n) + "}")
			case i+1 < len(rs) && rs[i+1] == '{':
				end := strings.IndexRune(string(rs[i+2:]), '}')
				if end < 0 {
					return "", errRegexpBadGroupName
				}
				name := string(rs[i+2:])[:end]
				if re.SubexpIndex(name) < 0 {
					return "", errRegexpBadGroupName
				}
				b.WriteString("${" + name + "}")
				i += 2 + len([]rune(name))
			default:
				return "", errRegexpBadGroupName
			}
		default:
			b.WriteRune(c)
		}
	}
	return b.String(), nil
}

// regexpReplaceAt is REGEXP_REPLACE(expr, pat, repl, pos[, occurrence[,
// match_type]]): matching starts at character pos, occurrence 0 replaces
// every match from there and n only the n-th, as in MySQL.
func regexpReplaceAt(str, pattern, replacement string, opt []interface{}) (interface{}, error) {
	pos, occ := 1, 0
	if len(opt) > 0 {
		if opt[0] == nil {
			return nil, nil
		}
		p, ok := toInt(opt[0])
		if !ok || p < 1 {
			return nil, errRegexpParameters("REGEXP_REPLACE")
		}
		pos = p
	}
	if len(opt) > 1 {
		if opt[1] == nil {
			return nil, nil
		}
		if o, ok := toInt(opt[1]); ok && o > 0 {
			occ = o
		}
	}
	if len(opt) > 2 && opt[2] != nil {
		flags := ""
		for _, c := range ValueToStringKey(opt[2]) {
			switch c {
			case 'i':
				flags = strings.ReplaceAll(flags, "-i", "") + "i"
			case 'c':
				flags = strings.ReplaceAll(flags, "i", "")
			case 'm':
				flags += "m"
			case 'n':
				flags += "s"
			case 'u':
			default:
				return nil, errRegexpArguments("REGEXP_REPLACE", "")
			}
		}
		if flags != "" {
			pattern = "(?" + flags + ")" + pattern
		}
	}
	re, err := getCachedRegexp(pattern)
	if err != nil {
		return nil, err
	}
	runes := []rune(str)
	if pos > len(runes)+1 {
		return nil, errRegexpIndexOutOfBound
	}
	head, rest := string(runes[:pos-1]), string(runes[pos-1:])
	matches := re.FindAllStringSubmatchIndex(rest, -1)
	if len(matches) == 0 || occ > len(matches) {
		return str, nil
	}
	replacement, err = icuReplacement(replacement, re)
	if err != nil {
		return nil, err
	}
	if occ == 0 {
		return head + re.ReplaceAllString(rest, replacement), nil
	}
	m := matches[occ-1]
	repl := re.ExpandString(nil, replacement, rest, m)
	return head + rest[:m[0]] + string(repl) + rest[m[1]:], nil
}

// RegexExtract extracts matches from a string using regex (uses package-level cache)
func RegexExtract(str, pattern string) ([]string, error) {
	re, err := getCachedRegexp(pattern)
	if err != nil {
		return nil, err
	}
	return re.FindAllString(str, -1), nil
}

// unmarshalJSONExact decodes a document with its numbers as
// unmarshalJSONInput does (float64), except integers float64 cannot hold
// exactly (past 2^53: 12345678901234567890), which stay exact: an int64 or
// uint64 at the top, json.Number inside arrays and objects (written back
// with every digit). JSON_EXTRACT returned them as doubles.
func unmarshalJSONExact(input string) (interface{}, error) {
	if len(input) > maxJSONDocumentBytes {
		return nil, fmt.Errorf("%w: maximum allowed size is %d bytes", errJSONInputTooLarge, maxJSONDocumentBytes)
	}
	dec := json.NewDecoder(strings.NewReader(input))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("invalid character after top-level value")
	}
	return exactJSONNumbers(v, true), nil
}

// exactJSONScalar is a decoded JSON number as the engine holds it: an
// int64 or uint64 when it is an integer past float64's exact range, else
// a float64.
func exactJSONScalar(x json.Number) interface{} {
	s := string(x)
	if !strings.ContainsAny(s, ".eE") {
		// A number written without a fraction or exponent is a JSON
		// integer (MySQL keeps INTEGER and DOUBLE apart: 2 vs 2.0); a
		// float64 result is a JSON double.
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n
		}
		if u, err := strconv.ParseUint(s, 10, 64); err == nil && len(s) > 15 {
			return u
		}
	}
	f, _ := strconv.ParseFloat(s, 64)
	return f
}

func exactJSONNumbers(v interface{}, top bool) interface{} {
	switch x := v.(type) {
	case json.Number:
		s := string(x)
		if !top {
			// Inside an array or object a number keeps MySQL's type in its
			// text: an integer as written, a double in MySQL's form (2.0,
			// 1.5, 100.0), so extracted documents print as MySQL's do.
			if !strings.ContainsAny(s, ".eE") {
				if _, err := strconv.ParseInt(s, 10, 64); err == nil {
					return x
				}
				if _, err := strconv.ParseUint(s, 10, 64); err == nil {
					return x
				}
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsInf(f, 0) {
				return json.Number(query.MySQLJSONDoubleText(f))
			}
			return x
		}
		if !strings.ContainsAny(s, ".eE") && len(strings.TrimPrefix(s, "-")) <= 15 {
			// A JSON integer stays one (MySQL keeps INTEGER and DOUBLE
			// apart: 3 vs 3.0); a float64 is a JSON double.
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return n
			}
		}
		if !strings.ContainsAny(s, ".eE") && len(strings.TrimPrefix(s, "-")) > 15 {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				if top {
					return n
				}
				return x
			}
			if u, err := strconv.ParseUint(s, 10, 64); err == nil {
				if top {
					return u
				}
				return x
			}
		}
		f, _ := strconv.ParseFloat(s, 64)
		return f
	case []interface{}:
		for i := range x {
			x[i] = exactJSONNumbers(x[i], false)
		}
	case map[string]interface{}:
		for k, e := range x {
			x[k] = exactJSONNumbers(e, false)
		}
	}
	return v
}

// mysqlPrettyJSON is JSON_PRETTY's text: two-space indents, one member
// or element per line, keys in MySQL's order (length, then bytes),
// numbers as written and strings escaped as MySQL writes them (no HTML
// escapes). json.MarshalIndent sorted keys alphabetically, rewrote
// numbers through float64 (146.50 became 146.5) and wrote '<' as \u003c.
func mysqlPrettyJSON(text string) (string, error) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var doc interface{}
	if err := dec.Decode(&doc); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}
	var b strings.Builder
	if !writePrettyJSON(&b, doc, 0) {
		return JSONPretty(text)
	}
	return b.String(), nil
}

func writePrettyJSON(b *strings.Builder, v interface{}, indent int) bool {
	pad := func(n int) { b.WriteString(strings.Repeat(" ", n)) }
	switch x := v.(type) {
	case map[string]interface{}:
		if len(x) == 0 {
			b.WriteString("{}")
			return true
		}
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
		b.WriteString("{\n")
		for i, k := range keys {
			pad(indent + 2)
			kt, ok := query.MySQLJSONText(k)
			if !ok {
				return false
			}
			b.WriteString(kt + ": ")
			if !writePrettyJSON(b, x[k], indent+2) {
				return false
			}
			if i < len(keys)-1 {
				b.WriteByte(',')
			}
			b.WriteByte('\n')
		}
		pad(indent)
		b.WriteByte('}')
		return true
	case []interface{}:
		if len(x) == 0 {
			b.WriteString("[]")
			return true
		}
		b.WriteString("[\n")
		for i, e := range x {
			pad(indent + 2)
			if !writePrettyJSON(b, e, indent+2) {
				return false
			}
			if i < len(x)-1 {
				b.WriteByte(',')
			}
			b.WriteByte('\n')
		}
		pad(indent)
		b.WriteByte(']')
		return true
	}
	t, ok := query.MySQLJSONText(v)
	if !ok {
		return false
	}
	b.WriteString(t)
	return true
}
