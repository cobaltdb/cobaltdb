package catalog

import (
	"bytes"
	"math"
)

// String functions of binary strings (BLOB, VARBINARY values, held as
// []byte) work on bytes, as MySQL's do: read as UTF-8 text, their
// non-UTF-8 bytes became U+FFFD (REVERSE, LPAD, SUBSTRING_INDEX), byte
// positions were character positions (LOCATE, INSTR), and UPPER/LOWER
// changed case, which MySQL never does for a binary string.

func rawBytes(v interface{}) []byte {
	switch x := v.(type) {
	case []byte:
		return x
	case string:
		return []byte(x)
	}
	return []byte(ValueToStringKey(v))
}

func isBinaryValue(v interface{}) bool {
	_, ok := v.([]byte)
	return ok
}

// binaryStringFunction answers funcName over binary arguments; ok is
// false when no argument it reads as text is binary.
func binaryStringFunction(funcName string, args []interface{}) (funcResult, bool) {
	if len(args) == 0 {
		return funcResult{}, false
	}
	for _, a := range args {
		if a == nil {
			return funcResult{}, false // the text functions answer NULL
		}
	}
	switch funcName {
	case "REVERSE":
		b, ok := args[0].([]byte)
		if !ok {
			return funcResult{}, false
		}
		out := make([]byte, len(b))
		for i := range b {
			out[i] = b[len(b)-1-i]
		}
		return funcResult{out, nil}, true
	case "UPPER", "UCASE", "LOWER", "LCASE":
		b, ok := args[0].([]byte)
		if !ok {
			return funcResult{}, false
		}
		return funcResult{append([]byte(nil), b...), nil}, true
	case "INSTR":
		if len(args) != 2 || !(isBinaryValue(args[0]) || isBinaryValue(args[1])) {
			return funcResult{}, false
		}
		return funcResult{int64(bytes.Index(rawBytes(args[0]), rawBytes(args[1])) + 1), nil}, true
	case "LOCATE", "POSITION":
		if len(args) < 2 || !(isBinaryValue(args[0]) || isBinaryValue(args[1])) {
			return funcResult{}, false
		}
		needle, hay := rawBytes(args[0]), rawBytes(args[1])
		start := 0
		if len(args) >= 3 {
			f, _ := toFloat64(arithmeticOperand(args[2]))
			if f < 1 {
				return funcResult{int64(0), nil}, true
			}
			start = clampSigned(f, len(hay)) - 1
		}
		if start > len(hay) {
			return funcResult{int64(0), nil}, true
		}
		i := bytes.Index(hay[start:], needle)
		if i < 0 {
			return funcResult{int64(0), nil}, true
		}
		return funcResult{int64(start + i + 1), nil}, true
	case "LPAD", "RPAD":
		b, ok := args[0].([]byte)
		if !ok || len(args) != 3 {
			return funcResult{}, false
		}
		f, _ := toFloat64(arithmeticOperand(args[1]))
		if math.IsNaN(f) || f < 0 {
			return funcResult{nil, nil}, true
		}
		n := clampLength(f, len(b)+maxStringResultLen)
		if n > maxStringResultLen {
			packetOverflow(funcName)
			return funcResult{nil, nil}, true
		}
		if n <= len(b) {
			return funcResult{append([]byte(nil), b[:n]...), nil}, true
		}
		pad := rawBytes(args[2])
		if len(pad) == 0 {
			return funcResult{nil, nil}, true
		}
		fill := make([]byte, 0, n-len(b))
		for len(fill) < n-len(b) {
			fill = append(fill, pad...)
		}
		fill = fill[:n-len(b)]
		if funcName == "LPAD" {
			return funcResult{append(fill, b...), nil}, true
		}
		return funcResult{append(append([]byte(nil), b...), fill...), nil}, true
	case "SUBSTRING_INDEX":
		b, ok := args[0].([]byte)
		if !ok || len(args) != 3 {
			return funcResult{}, false
		}
		delim := rawBytes(args[1])
		cf, _ := toFloat64(arithmeticOperand(args[2]))
		count := clampSigned(math.Round(cf), len(b))
		if len(delim) == 0 || count == 0 {
			return funcResult{[]byte{}, nil}, true
		}
		parts := bytes.Split(b, delim)
		if count > 0 {
			if count >= len(parts) {
				return funcResult{append([]byte(nil), b...), nil}, true
			}
			return funcResult{bytes.Join(parts[:count], delim), nil}, true
		}
		if -count >= len(parts) {
			return funcResult{append([]byte(nil), b...), nil}, true
		}
		return funcResult{bytes.Join(parts[len(parts)+count:], delim), nil}, true
	}
	return funcResult{}, false
}
