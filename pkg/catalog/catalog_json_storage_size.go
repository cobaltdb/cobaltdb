package catalog

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

// JSON_STORAGE_SIZE(doc) is the number of bytes MySQL's binary JSON
// format takes for the document: a type byte, then the value. Containers
// use the small layout (2-byte counts and offsets, 3-byte value entries
// with literals and 16-bit integers inlined) unless their size passes
// 64 KiB, then the large one (4-byte counts and offsets, 5-byte value
// entries that also inline 32-bit integers). Strings carry a
// variable-length length prefix (7 bits a byte); numbers are int16, int32
// or int64 by value, uint64 past int64, else doubles. It was an unknown
// function.

func init() {
	scalarFunctionHandlers["JSON_STORAGE_SIZE"] = jsonStorageSizeHandler
}

func jsonStorageSizeHandler(args []interface{}) (interface{}, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("Incorrect parameter count in the call to native function 'json_storage_size'") //nolint:staticcheck // MySQL's message (1582)
	}
	text, ok := jsonDocArg(args, 0)
	if !ok {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var doc interface{}
	if err := dec.Decode(&doc); err != nil || dec.Decode(new(interface{})) != io.EOF {
		if err == nil {
			err = fmt.Errorf("The document root must not be followed by other values.") //nolint:staticcheck // the parser's words
		}
		return nil, fmt.Errorf("Invalid JSON text in argument 1 to function json_storage_size: %q", err.Error()) //nolint:staticcheck // MySQL's message (3141)
	}
	return int64(1 + jsonBinaryValueSize(doc, false)), nil
}

// jsonBinaryScalarKind classifies a number as MySQL stores it.
type jsonBinaryNumber int

const (
	jsonInt16 jsonBinaryNumber = iota
	jsonInt32
	jsonInt64
	jsonDouble
)

func jsonNumberKind(n json.Number) jsonBinaryNumber {
	s := string(n)
	if !strings.ContainsAny(s, ".eE") {
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			switch {
			case i >= math.MinInt16 && i <= math.MaxInt16:
				return jsonInt16
			case i >= math.MinInt32 && i <= math.MaxInt32:
				return jsonInt32
			}
			return jsonInt64
		}
		if _, err := strconv.ParseUint(s, 10, 64); err == nil {
			return jsonInt64 // uint64: 8 bytes
		}
	}
	return jsonDouble
}

// jsonBinaryInlined reports a value stored in its container's value entry.
func jsonBinaryInlined(v interface{}, large bool) bool {
	switch x := v.(type) {
	case nil, bool:
		return true
	case json.Number:
		k := jsonNumberKind(x)
		return k == jsonInt16 || (large && k == jsonInt32)
	}
	return false
}

// jsonVarLenSize is the bytes of a variable-length length prefix.
func jsonVarLenSize(n int) int {
	size := 1
	for n >= 0x80 {
		n >>= 7
		size++
	}
	return size
}

// jsonBinaryValueSize is the bytes of v without its type byte; large is
// the layout of an enclosing container (it decides nothing for scalars).
func jsonBinaryValueSize(v interface{}, _ bool) int {
	switch x := v.(type) {
	case nil, bool:
		return 1
	case json.Number:
		switch jsonNumberKind(x) {
		case jsonInt16:
			return 2
		case jsonInt32:
			return 4
		}
		return 8
	case string:
		return jsonVarLenSize(len(x)) + len(x)
	case []interface{}:
		if n := jsonBinaryArraySize(x, false); n <= math.MaxUint16 {
			return n
		}
		return jsonBinaryArraySize(x, true)
	case map[string]interface{}:
		if n := jsonBinaryObjectSize(x, false); n <= math.MaxUint16 {
			return n
		}
		return jsonBinaryObjectSize(x, true)
	}
	return 0
}

func jsonBinaryHeader(large bool) (header, valueEntry int) {
	if large {
		return 8, 5
	}
	return 4, 3
}

func jsonBinaryArraySize(arr []interface{}, large bool) int {
	header, entry := jsonBinaryHeader(large)
	size := header + entry*len(arr)
	for _, item := range arr {
		if !jsonBinaryInlined(item, large) {
			size += jsonBinaryValueSize(item, large)
		}
	}
	return size
}

func jsonBinaryObjectSize(obj map[string]interface{}, large bool) int {
	header, entry := jsonBinaryHeader(large)
	keyEntry := 4
	if large {
		keyEntry = 6
	}
	size := header + (keyEntry+entry)*len(obj)
	for k, item := range obj {
		size += len(k)
		if !jsonBinaryInlined(item, large) {
			size += jsonBinaryValueSize(item, large)
		}
	}
	return size
}
