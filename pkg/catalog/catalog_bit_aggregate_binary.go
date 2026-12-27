package catalog

import (
	"errors"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL 8 runs BIT_AND, BIT_OR and BIT_XOR on binary strings when their
// argument is one by syntax (a BINARY/VARBINARY/BLOB column, CAST AS
// BINARY, ...) and no hex, bit or NULL literal: each byte with the
// others' at its position, every value of one length (3513), an
// argument longer than 511 bytes refused (3514), and over no rows a
// string of the argument's length, all ones for BIT_AND and zeros for
// the others. Other arguments are unsigned 64-bit numbers
// (computeBitAggregate).

// ErrBitAggregateTooLong is MySQL's error 3514.
var ErrBitAggregateTooLong = errors.New("Aggregate bitwise functions cannot accept arguments longer than 511 bytes; consider using the SUBSTRING() function") //nolint:staticcheck // MySQL's message (3514)

// maxBitAggregateBytes is the longest binary argument MySQL's bit
// aggregates take.
const maxBitAggregateBytes = 511

// binaryBitAggregateLen reports whether a BIT_* aggregate's argument e
// makes it work on binary strings, and the argument's length in bytes
// (0 when not known).
func (c *Catalog) binaryBitAggregateLen(e query.Expression, columns []ColumnDef) (int, bool) {
	if e == nil {
		return 0, false
	}
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	if _, hex := query.IsHexLiteral(e); hex {
		return 0, false
	}
	if _, null := e.(*query.NullLiteral); null {
		return 0, false
	}
	ctx := &EvalContext{Catalog: c, Columns: columns}
	if !ctx.IsBinaryString(e) {
		return 0, false
	}
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		var col *ColumnDef
		if id, ok := x.(*query.Identifier); ok {
			col = ctx.columnNamed("", id.Name)
		} else {
			q := x.(*query.QualifiedIdentifier)
			col = ctx.columnNamed(q.Table, q.Column)
		}
		if col != nil {
			return binaryTypeBytes(col.SQLType), true
		}
	case *query.CastExpr:
		if x.Length > 0 {
			return x.Length, true
		}
	}
	return 0, true
}

// binaryTypeBytes is the length in bytes of a declared binary type:
// BINARY(n)/VARBINARY(n) n, the BLOB types their limits; 0 when unknown.
func binaryTypeBytes(sqlType string) int {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	switch {
	case strings.HasPrefix(upper, "TINYBLOB"):
		return 255
	case strings.HasPrefix(upper, "BLOB"):
		return 65535
	case strings.HasPrefix(upper, "MEDIUMBLOB"):
		return 16777215
	case strings.HasPrefix(upper, "LONGBLOB"):
		return 4294967295
	case strings.HasPrefix(upper, "BINARY"), strings.HasPrefix(upper, "VARBINARY"):
		open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')')
		if open < 0 {
			if strings.HasPrefix(upper, "BINARY") {
				return 1 // BINARY is BINARY(1)
			}
			return 0
		}
		if end > open {
			if n, err := strconv.Atoi(strings.TrimSpace(upper[open+1 : end])); err == nil {
				return n
			}
		}
	}
	return 0
}

// binaryBitAggregate computes funcName over binary string values of an
// argument of n bytes (0 unknown). It returns an aggregateFailure for
// MySQL's errors, and ok false when the result is not known (no rows of
// an argument of unknown length, or a value that is no string).
func binaryBitAggregate(values []interface{}, funcName string, n int) (interface{}, bool) {
	if n > maxBitAggregateBytes {
		return aggregateFailure{err: ErrBitAggregateTooLong}, true
	}
	var acc []byte
	for _, v := range values {
		if v == nil {
			continue
		}
		var b string
		switch x := v.(type) {
		case string:
			b = x
		case []byte:
			b = string(x)
		case StringBox:
			b = x.String()
		default:
			return nil, false
		}
		if acc == nil {
			acc = []byte(b)
			continue
		}
		if len(b) != len(acc) {
			return aggregateFailure{err: query.ErrBitwiseOperandsSize}, true
		}
		for i := 0; i < len(acc); i++ {
			switch funcName {
			case "BIT_AND":
				acc[i] &= b[i]
			case "BIT_OR":
				acc[i] |= b[i]
			default:
				acc[i] ^= b[i]
			}
		}
	}
	if acc != nil {
		return string(acc), true
	}
	if n == 0 {
		return nil, false
	}
	fill := byte(0)
	if funcName == "BIT_AND" {
		fill = 0xFF
	}
	return strings.Repeat(string([]byte{fill}), n), true
}

// bitAggregateValue is a BIT_* aggregate over values: bytewise when its
// argument is a binary string of n bytes (binary), else over numbers.
func bitAggregateValue(values []interface{}, funcName string, approx, binary bool, n int) interface{} {
	if binary {
		if v, ok := binaryBitAggregate(values, funcName, n); ok {
			return v
		}
	}
	return computeStdevVar(values, funcName, approx)
}

// isBitAggregate reports BIT_AND, BIT_OR and BIT_XOR.
func isBitAggregate(name string) bool {
	switch name {
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		return true
	}
	return false
}
