package query

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// MySQL 8 runs the bit operators on binary strings when their operands
// are binary strings that are no hex, bit or NULL literals: & | ^ when
// both operands are binary strings and one is no such literal (each byte
// with its pair; operands of different lengths are 3513), << >> and ~
// when the first is one (the string's bits shifted or inverted, its
// length kept), and BIT_COUNT counts the string's bits. Otherwise they
// work on unsigned 64-bit numbers.

// ErrBitwiseOperandsSize is MySQL's error 3513.
var ErrBitwiseOperandsSize = errors.New("Binary operands of bitwise operators must be of equal length") //nolint:staticcheck // MySQL's message (3513)

// binaryBitOperand reports an operand evaluated to v that makes a bit
// operator work on binary strings: a binary string by syntax (hex
// literals, CAST AS BINARY, BINARY x, binary columns and functions) that
// is no hex, bit or NULL literal.
func binaryBitOperand(ev Evaluator, x Expression, v interface{}) bool {
	if v == nil || !isTextValue(v) && !isBytes(v) {
		return false
	}
	if _, hex := IsHexLiteral(x); hex {
		return false
	}
	if _, isDecimal := v.(Decimal); isDecimal {
		return false
	}
	be, ok := ev.(BinaryStringEvaluator)
	return ok && be.IsBinaryString(x)
}

func isBytes(v interface{}) bool {
	_, ok := v.([]byte)
	return ok
}

// binaryBitBytes is a binary string value's bytes.
func binaryBitBytes(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case fmt.Stringer:
		return x.String()
	}
	return ""
}

// binaryStringBitOp evaluates a bit operator whose operands make it work
// on binary strings; ok is false when they do not.
func binaryStringBitOp(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool, error) {
	if left == nil {
		return nil, false, nil
	}
	switch e.Operator {
	case TokenShiftLeft, TokenShiftRight:
		if !binaryBitOperand(ev, e.Left, left) {
			return nil, false, nil
		}
		if right == nil {
			return nil, true, nil
		}
		return shiftBinaryString(binaryBitBytes(left), shiftCount(right), e.Operator == TokenShiftLeft), true, nil
	case TokenBitAnd, TokenBitOr, TokenBitXor:
		if right == nil {
			return nil, false, nil
		}
		be, ok := ev.(BinaryStringEvaluator)
		if !ok || !be.IsBinaryString(e.Left) || !be.IsBinaryString(e.Right) ||
			!isTextValue(left) && !isBytes(left) || !isTextValue(right) && !isBytes(right) ||
			!binaryBitOperand(ev, e.Left, left) && !binaryBitOperand(ev, e.Right, right) {
			return nil, false, nil
		}
		a, b := binaryBitBytes(left), binaryBitBytes(right)
		if len(a) != len(b) {
			return nil, true, ErrBitwiseOperandsSize
		}
		out := make([]byte, len(a))
		for i := range out {
			switch e.Operator {
			case TokenBitAnd:
				out[i] = a[i] & b[i]
			case TokenBitOr:
				out[i] = a[i] | b[i]
			default:
				out[i] = a[i] ^ b[i]
			}
		}
		return string(out), true, nil
	}
	return nil, false, nil
}

// shiftCount is a shift operand as MySQL's val_uint reads it: a negative
// count is a huge one (CHAR(65) << -1 is 0x00).
func shiftCount(v interface{}) uint64 {
	const all = math.MaxUint64
	switch x := v.(type) {
	case int64:
		if x < 0 {
			return all
		}
		return uint64(x)
	case uint64:
		return x
	case bool:
		if x {
			return 1
		}
		return 0
	case float64:
		r := math.RoundToEven(x)
		if r < 0 {
			return all
		}
		if r >= math.MaxUint64 {
			return all
		}
		return uint64(r)
	case Decimal:
		f, err := strconv.ParseFloat(string(x), 64)
		if err != nil {
			return 0
		}
		return shiftCount(math.Round(f))
	case []byte:
		return shiftCount(LeadingInteger(strings.TrimSpace(string(x))))
	case string:
		return shiftCount(LeadingInteger(strings.TrimSpace(x)))
	case fmt.Stringer:
		return shiftCount(LeadingInteger(strings.TrimSpace(x.String())))
	}
	return 0
}

// shiftBinaryString shifts s's bits n places, keeping its length:
// CHAR(1, 128) << 1 is 0x0300.
func shiftBinaryString(s string, n uint64, left bool) string {
	out := make([]byte, len(s))
	if n >= uint64(len(s))*8 {
		return string(out)
	}
	byteShift, bitShift := int(n/8), uint(n%8)
	for i := range out {
		if left {
			src := i + byteShift
			if src >= len(s) {
				continue
			}
			c := s[src] << bitShift
			if bitShift > 0 && src+1 < len(s) {
				c |= s[src+1] >> (8 - bitShift)
			}
			out[i] = c
		} else {
			src := i - byteShift
			if src < 0 {
				continue
			}
			c := s[src] >> bitShift
			if bitShift > 0 && src-1 >= 0 {
				c |= s[src-1] << (8 - bitShift)
			}
			out[i] = c
		}
	}
	return string(out)
}
