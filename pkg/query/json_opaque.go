package query

import (
	"encoding/base64"
	"strconv"
)

// MySQL embeds a binary string in a JSON document as an opaque value,
// written "base64:typeN:<base64 of the bytes>", N the MySQL field type
// of the value: 15 (VARBINARY, hex literals, binary functions), 254
// (BINARY), 249/252/250/251 (TINY/plain/MEDIUM/LONG BLOB), 16 (BIT).
// Such a value is kept here as the JSON string of that text, which reads
// back, unquotes and compares as MySQL's does.

// JSONOpaqueEvaluator reports the MySQL field type of a binary string
// expression (or BIT column) embedded in JSON; ok is false for
// expressions that are no binary string.
type JSONOpaqueEvaluator interface {
	JSONOpaqueType(e Expression) (fieldType int, ok bool)
}

// jsonOpaqueValue is v, the value of e, as MySQL's opaque JSON text when
// e is a binary string.
func jsonOpaqueValue(e Expression, v interface{}, ev Evaluator) (string, bool) {
	oe, ok := ev.(JSONOpaqueEvaluator)
	if !ok {
		return "", false
	}
	typ, ok := oe.JSONOpaqueType(e)
	if !ok {
		return "", false
	}
	var b []byte
	if b == nil && typ == 16 {
		t, isBit := bitColumnBytes(e, v, ev) // a BIT column's number
		if !isBit {
			return "", false
		}
		b = []byte(t)
	}
	if b == nil {
		switch x := v.(type) {
		case string:
			b = []byte(x)
		case []byte:
			b = x
		case interface{ String() string }:
			b = []byte(x.String())
		default:
			return "", false
		}
	}
	return JSONOpaqueText(typ, b), true
}

// JSONOpaqueText is MySQL's text of an opaque JSON value of field type
// typ holding b.
func JSONOpaqueText(typ int, b []byte) string {
	return "base64:type" + strconv.Itoa(typ) + ":" + base64.StdEncoding.EncodeToString(b)
}

// JSONGeometryEvaluator reports a geometry embedded in JSON, which MySQL
// writes as its GeoJSON object (JSON_ARRAY(POINT(1, 2)) is [{"type":
// "Point", "coordinates": [1.0, 2.0]}]).
type JSONGeometryEvaluator interface {
	JSONGeometry(e Expression, v interface{}) (geoJSON string, ok bool)
}

func jsonGeometryValue(e Expression, v interface{}, ev Evaluator) (string, bool) {
	ge, ok := ev.(JSONGeometryEvaluator)
	if !ok {
		return "", false
	}
	return ge.JSONGeometry(e, v)
}
