package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// packetCheckedFunctions are the functions (other than those checking
// their size while they build, REPEAT, LPAD, CONCAT, ...) whose result
// MySQL compares with max_allowed_packet: past it the result is NULL with
// warning 1301. HEX, MAKE_SET and JSON_QUOTE do not check.
var packetCheckedFunctions = map[string]bool{
	"TO_BASE64": true, "QUOTE": true, "INSERT": true,
	"JSON_ARRAY": true, "JSON_OBJECT": true, "JSON_SET": true,
	"JSON_INSERT": true, "JSON_REPLACE": true, "JSON_REMOVE": true,
	"JSON_ARRAY_APPEND": true, "JSON_ARRAY_INSERT": true,
	"JSON_MERGE": true, "JSON_MERGE_PRESERVE": true, "JSON_MERGE_PATCH": true,
}

// packetCappedResult is v, or NULL with warning 1301 when fn's result
// passes max_allowed_packet. EXPORT_SET checks MySQL's estimate (every
// bit as the longer of on and off), not the result.
func packetCappedResult(fn string, args []interface{}, v interface{}) interface{} {
	if fn == "EXPORT_SET" {
		if exportSetEstimate(args) > maxStringResultLen {
			packetOverflow(fn)
			return nil
		}
		return v
	}
	if !packetCheckedFunctions[fn] {
		return v
	}
	n := 0
	switch t := v.(type) {
	case string:
		n = len(t)
	case query.JSONText:
		n = len(t)
	case []byte:
		n = len(t)
	default:
		return v
	}
	if n > maxStringResultLen {
		packetOverflow(fn)
		return nil
	}
	return v
}

// exportSetEstimate is MySQL's length estimate of EXPORT_SET(bits, on,
// off[, separator[, number_of_bits]]).
func exportSetEstimate(args []interface{}) int {
	if len(args) < 3 {
		return 0
	}
	on, off := len(ValueToStringKey(args[1])), len(ValueToStringKey(args[2]))
	sep := 1
	if len(args) > 3 && args[3] != nil {
		sep = len(ValueToStringKey(args[3]))
	}
	bits := 64
	if len(args) > 4 && args[4] != nil {
		if f, ok := toFloat64(arithmeticOperand(args[4])); ok && f >= 0 && f < 64 {
			bits = int(f)
		}
	}
	if bits == 0 {
		return 0
	}
	return bits*max(on, off) + (bits-1)*sep
}

// replacedLen is the length of REPLACE(s, old, new) (old not empty),
// worked out before the result is built.
func replacedLen(s, old, new string) int {
	return len(s) + strings.Count(s, old)*(len(new)-len(old))
}
