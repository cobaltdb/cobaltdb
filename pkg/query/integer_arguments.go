package query

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

// MySQL reads the integer parameters of string and rounding functions
// with val_int: a fractional number is rounded (LEFT('abcd', 1.5) is
// 'ab', ELT(1.5, 'a', 'b') is 'b'), a string is its leading integer
// (LEFT('abcd', '1.5') is 'a'). The handlers truncated numbers, and some
// rounded strings (MID('abcd', '2.5', 1) was 'c').

// integerArgumentPositions are the integer parameters of each function.
var integerArgumentPositions = map[string][]int{
	"LEFT": {1}, "RIGHT": {1}, "SUBSTRING": {1, 2}, "SUBSTR": {1, 2}, "MID": {1, 2},
	"REPEAT": {1}, "LPAD": {1}, "RPAD": {1}, "SPACE": {0}, "INSERT": {1, 2},
	"LOCATE": {2}, "ELT": {0}, "SUBSTRING_INDEX": {2}, "MAKE_SET": {0},
	"ROUND": {1}, "TRUNCATE": {1}, "PERIOD_ADD": {0, 1}, "PERIOD_DIFF": {0, 1},
	// FROM_DAYS(730000.6) is 1998-09-04 and FROM_DAYS(TIME('10:29:59'))
	// reads 102959, as MySQL's val_int does.
	"FROM_DAYS": {0},
	// MAKEDATE(2024.5, 1.5) is 2025-01-02, MAKETIME('1x', 2, 3) 01:02:03.
	"MAKEDATE": {0, 1}, "MAKETIME": {0, 1}, "WEEK": {1}, "YEARWEEK": {1},
	"EXPORT_SET": {0, 4}, "FORMAT": {1},
	// INET_NTOA(1.5) is 0.0.0.2 and INET_NTOA('x') 0.0.0.0, warned.
	"INET_NTOA": {0},
}

// NumericResultFunction reports a builtin that returns a number (or
// NULL) in MySQL whatever its arguments.
func NumericResultFunction(name string) bool {
	n := strings.ToUpper(name)
	switch n {
	case "CHAR", "CHAR_UTF8", "SEC_TO_TIME", "FORMAT":
		return false
	}
	return integerFunctions[n] || hexNumberFunctions[n]
}

// integerArguments rewrites the integer parameters of fn in args; a
// DOUBLE (exprs, ev: ApproximateExpr) rounds half to even, as MySQL's
// rint does (LEFT('abcd', 2.5e0) is 'ab'). Strings are read only when
// text is set: the first pass runs before ENUM values become their
// positions (enumArgsAsNumbers), the second after.
func integerArguments(fn string, exprs []Expression, args []interface{}, ev Evaluator, text bool) {
	positions, ok := integerArgumentPositions[strings.ToUpper(fn)]
	if !ok {
		return
	}
	for _, i := range positions {
		if i >= len(args) || args[i] == nil {
			continue
		}
		if i < len(exprs) {
			if h, hex := IsHexLiteral(exprs[i]); hex {
				// A hex or bit literal is its number: REPEAT('x', 0x03)
				// is 'xxx' (its bytes read as text gave 0).
				args[i] = h.HexNumber()
				continue
			}
		}
		if !text && !isNumberArgument(args[i]) {
			continue
		}
		if i < len(exprs) && isTextValue(args[i]) {
			if te, ok := ev.(TemporalNumberEvaluator); ok {
				// A DATE/DATETIME/TIME value is its number, as MySQL's
				// val_int reads it: LEFT('abcdef', MAKETIME(0, 0, 3)) is
				// 'abc' (its text gave the leading integer 0).
				if v, ok := te.TemporalNumber(exprs[i], args[i]); ok {
					args[i] = v
				}
			}
		}
		if f, isFloat := args[i].(float64); isFloat && i < len(exprs) && ApproximateExpr(exprs[i], ev) &&
			!math.IsNaN(f) && !math.IsInf(f, 0) {
			if r := math.RoundToEven(f); r >= -(1<<63) && r < 1<<63 {
				args[i] = int64(r)
				continue
			}
		}
		if text {
			noteIntegerTruncation(ev, args[i])
		}
		args[i] = integerArgument(args[i])
	}
}

// noteIntegerTextArguments warns for the text arguments MySQL reads with
// val_int that integerArguments leaves to their handlers: CHAR's codes
// and CONV's bases (CHAR('65x') is 'A', warned).
func noteIntegerTextArguments(fn string, exprs []Expression, args []interface{}, ev Evaluator) {
	var positions []int
	switch strings.ToUpper(fn) {
	case "CHAR":
		for i := range args {
			positions = append(positions, i)
		}
	case "CONV":
		positions = []int{1, 2}
	default:
		return
	}
	for _, i := range positions {
		if i >= len(args) || args[i] == nil {
			continue
		}
		if i < len(exprs) {
			if _, hex := IsHexLiteral(exprs[i]); hex {
				continue
			}
		}
		noteIntegerTruncation(ev, args[i])
	}
}

// ConversionNoter is implemented by evaluators that record MySQL's
// conversion warnings, which its strict mode makes the error of a data
// change (the catalog's EvalContext).
type ConversionNoter interface {
	NoteConversion(err error)
}

// noteIntegerTruncation records MySQL's 1292 for a text an integer
// parameter reads only the start of (LEFT('abcd', '2x'), '1.5'); a text
// that is an integer, spaces around it, is read whole.
func noteIntegerTruncation(ev Evaluator, v interface{}) {
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return
	}
	if _, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
		return
	}
	if cn, ok := ev.(ConversionNoter); ok {
		cn.NoteConversion(fmt.Errorf("Truncated incorrect INTEGER value: '%s'", s)) //nolint:staticcheck // MySQL's message (1292)
	}
}

// hexArgumentPositions are number parameters, outside
// integerArgumentPositions, that read a hex or bit literal as its number
// (MAKEDATE(0x07e8, 0x01) is 2024-01-01; its bytes were read as text).
var hexArgumentPositions = map[string][]int{
	"MAKEDATE": {0, 1}, "MAKETIME": {0, 1, 2}, "FROM_UNIXTIME": {0}, "WEEK": {1},
	"YEARWEEK": {1}, "EXPORT_SET": {0, 4}, "FROM_DAYS": {0},
}

// hexNumberArguments gives the parameters in hexArgumentPositions their
// hex literals' numbers. CONV reads a hex or bit literal as its number
// whatever its from_base, as MySQL's Item_func_conv reads a binary
// literal with val_uint: CONV(0x41, 16, 10) is 65.
func hexNumberArguments(fn string, exprs []Expression, args []interface{}) {
	up := strings.ToUpper(fn)
	switch up {
	case "CONV", "BIN", "OCT":
		// The number as decimal text, exact up to 2^64-1 (BIN(0xFF...FF)
		// is 64 ones), read in base 10.
		if len(exprs) == 0 || len(args) == 0 || (up == "CONV" && (len(args) != 3 || args[1] == nil)) {
			return
		}
		if h, hex := IsHexLiteral(exprs[0]); hex && h.Value != "" {
			args[0] = hexDecimalText(h)
			if up == "CONV" {
				args[1] = int64(10)
			}
		}
		return
	}
	for _, i := range hexArgumentPositions[up] {
		if i < len(exprs) && i < len(args) {
			if h, hex := IsHexLiteral(exprs[i]); hex {
				args[i] = h.HexNumber()
			}
		}
	}
}

// hexDecimalText is a hex or bit literal's unsigned value as decimal
// text; past eight bytes it is 0, as MySQL's CONV reads it.
func hexDecimalText(h *StringLiteral) string {
	b := []byte(h.Value)
	if len(b) > 8 {
		return "0"
	}
	var u uint64
	for _, c := range b {
		u = u<<8 | uint64(c)
	}
	return strconv.FormatUint(u, 10)
}

// ConstantIntegerArgument is the value MySQL's val_int gives a constant
// integer parameter written as a number or a string, for typing results.
func ConstantIntegerArgument(e Expression) (int64, bool) {
	neg := false
	if u, ok := e.(*UnaryExpr); ok && u.Operator == TokenMinus {
		neg, e = true, u.Expr
	}
	var v interface{}
	switch x := e.(type) {
	case *NumberLiteral:
		if strings.ContainsAny(x.Raw, "xX") {
			return 0, false
		}
		v = x.Value
		if strings.ContainsAny(x.Raw, "eE") {
			v = math.RoundToEven(x.Value)
		}
	case *StringLiteral:
		if x.Hex {
			n, ok := x.HexNumber().(int64)
			if neg {
				n = -n
			}
			return n, ok // TRUNCATE(1.555, 0x01) has one decimal
		}
		v = x.Value
	case *FunctionCall:
		// IF over a literal condition is the branch it chooses, as MySQL
		// folds the constant: ROUND(1.23456, IF(0, 'x', 2.5)) has three
		// decimals.
		if !strings.EqualFold(x.Name, "IF") || len(x.Args) != 3 || neg {
			return 0, false
		}
		var truth bool
		switch c := x.Args[0].(type) {
		case *NumberLiteral:
			if strings.ContainsAny(c.Raw, "xX") {
				return 0, false
			}
			truth = c.Value != 0
		case *BooleanLiteral:
			truth = c.Value
		case *NullLiteral:
		default:
			return 0, false
		}
		if truth {
			return ConstantIntegerArgument(x.Args[1])
		}
		return ConstantIntegerArgument(x.Args[2])
	default:
		return 0, false
	}
	n, ok := integerArgument(v).(int64)
	if !ok {
		if f, isFloat := v.(float64); isFloat && f == math.Trunc(f) && math.Abs(f) < 1<<62 {
			n, ok = int64(f), true
		}
	}
	if neg {
		n = -n
	}
	return n, ok
}

// integerArgument is v as MySQL's val_int reads it, or v when it is no
// number or string.
func integerArgument(v interface{}) interface{} {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return v
		}
		r := math.Round(x) // half away from zero, as a DECIMAL rounds
		if r >= -(1<<63) && r < 1<<63 {
			return int64(r)
		}
		return v
	case float32:
		return integerArgument(float64(x))
	case Decimal:
		r := RoundRat(x.Rat(), 0)
		if r.IsInt() && r.Num().IsInt64() {
			return r.Num().Int64()
		}
		return v
	case bool:
		if x {
			return int64(1)
		}
		return int64(0)
	case string:
		return leadingIntegerValue(x)
	case []byte:
		return leadingIntegerValue(string(x))
	case JSONText:
		return v
	case fmt.Stringer:
		return leadingIntegerValue(x.String())
	}
	return v
}

// leadingIntegerValue is the integer a string starts with (0 when none),
// clamped to BIGINT.
func leadingIntegerValue(s string) int64 {
	s = strings.TrimLeft(s, " \t\n\r")
	end := 0
	if end < len(s) && (s[end] == '+' || s[end] == '-') {
		end++
	}
	start := end
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	if end == start {
		return 0
	}
	if n, err := strconv.ParseInt(s[:end], 10, 64); err == nil {
		return n
	}
	b, _ := new(big.Int).SetString(strings.TrimPrefix(s[:end], "+"), 10)
	if b != nil && b.Sign() < 0 {
		return math.MinInt64
	}
	return math.MaxInt64
}

// isNumberArgument reports a Go number value (not text).
func isNumberArgument(v interface{}) bool {
	switch v.(type) {
	case float64, float32, Decimal, int64, int, bool:
		return true
	}
	return false
}

// LeadingInteger is the integer text starts with (0 when none), as
// MySQL's val_int reads a string: '2.5' is 2, '1e2' is 1.
func LeadingInteger(s string) int64 { return leadingIntegerValue(s) }

// bitApproximateOperands rounds the DOUBLE operands of a bit operator half
// to even, as MySQL's val_uint does with rint ('2.5e0 | 0' is 2); a DECIMAL
// rounds half away from zero where the operator reads it (2.5 | 0 is 3).
func bitApproximateOperands(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, interface{}) {
	switch e.Operator {
	case TokenBitAnd, TokenBitOr, TokenBitXor, TokenShiftLeft, TokenShiftRight:
	default:
		return left, right
	}
	round := func(expr Expression, v interface{}) interface{} {
		f, ok := v.(float64)
		if !ok || math.IsNaN(f) || math.IsInf(f, 0) || !ApproximateExpr(expr, ev) {
			return v
		}
		if r := math.RoundToEven(f); r >= -(1<<63) && r < 1<<63 {
			return int64(r)
		}
		return v
	}
	return round(e.Left, left), round(e.Right, right)
}

// ZeroDateTextEvaluator is implemented by evaluators that know the
// session's NO_ZERO_DATE (the catalog's EvalContext).
type ZeroDateTextEvaluator interface {
	// RefusedZeroDateText reports (and warns about) a zero date
	// '0000-00-00[ 00:00:00]' given as text, not a DATE/DATETIME value,
	// while the session's sql_mode has NO_ZERO_DATE.
	RefusedZeroDateText(e Expression, v interface{}) bool
}

// zeroDateTextFunctions read a zero date given as text as NULL under
// NO_ZERO_DATE, as MySQL's str_to_datetime refuses it: DAY('0000-00-00')
// is NULL in MySQL's default sql_mode, 0 without it; a DATE column's or a
// number's zero date stays 0.
var zeroDateTextFunctions = map[string]bool{
	"YEAR": true, "MONTH": true, "DAY": true, "DAYOFMONTH": true, "QUARTER": true, "DATE_FORMAT": true,
}

// bitIntegerOperand reads a number past BIGINT as MySQL's val_int does
// for bit operators, BIT_COUNT and HEX: a number literal or an exact
// DECIMAL is clamped to BIGINT (1e19 | 0 is 9223372036854775807,
// BIT_COUNT(1e19) 63), while a computed DOUBLE fails with 1690
// ((1e19 + 0) >> 1, -(1e19) | 0, ('1e19' + 0) & 1). Integers, BIGINT
// UNSIGNED ones past 2^63 included, and text are left alone.
func bitIntegerOperand(ev Evaluator, e Expression, v interface{}) (interface{}, error) {
	switch x := v.(type) {
	case Decimal:
		// MySQL's val_int of a DECIMAL: rounded half away from zero,
		// clamped to BIGINT with 1292 (9223372036854775806.9 | 0 is
		// 9223372036854775807; through a double it was 2^63).
		r := x.Rat()
		n := new(big.Int).Quo(new(big.Int).Add(new(big.Int).Mul(r.Num(), big.NewInt(2)), signOf(r.Num(), r.Denom())), new(big.Int).Mul(r.Denom(), big.NewInt(2)))
		switch {
		case n.Cmp(big.NewInt(math.MaxInt64)) > 0:
			noteDecimalTruncation(ev, x)
			return int64(math.MaxInt64), nil
		case n.Cmp(big.NewInt(math.MinInt64)) < 0:
			noteDecimalTruncation(ev, x)
			return int64(math.MinInt64), nil
		}
		return n.Int64(), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return v, nil
		}
		if r := math.Round(x); r < 1<<63 && r >= -(1<<63) {
			return v, nil
		}
		if repl, err := doubleBigintOverflow(ev, e, x); err != nil || repl != nil {
			return repl, err
		}
		if x > 0 {
			return int64(math.MaxInt64), nil
		}
		return int64(math.MinInt64), nil
	}
	return v, nil
}

// signOf is den with num's sign: added to 2*num before dividing by
// 2*den, it rounds num/den half away from zero.
func signOf(num, den *big.Int) *big.Int {
	if num.Sign() < 0 {
		return new(big.Int).Neg(den)
	}
	return den
}

// noteDecimalTruncation records MySQL's 1292 for a DECIMAL clamped to
// BIGINT ("Truncated incorrect DECIMAL value: '9223372036854775807.6'").
func noteDecimalTruncation(ev Evaluator, d Decimal) {
	if cn, ok := ev.(ConversionNoter); ok {
		cn.NoteConversion(fmt.Errorf("Truncated incorrect DECIMAL value: '%s'", string(d))) //nolint:staticcheck // MySQL's message (1292)
	}
}

// WarningNoter is implemented by evaluators that record a statement's
// plain warnings, which strict mode leaves warnings.
type WarningNoter interface {
	NoteWarning(err error)
}

// noteIntegerCastText records the conditions MySQL's CAST of a text to
// SIGNED or UNSIGNED gives for its leading integer (Item_func_signed and
// Item_func_unsigned read strings themselves): 1105 for a negative one
// cast to UNSIGNED ('-5', '-0') and for one past BIGINT cast to SIGNED
// ('18446744073709551615'), 1292 for one past 64 bits
// ('99999999999999999999', '-9223372036854775809').
func noteIntegerCastText(ev Evaluator, typeName string, v interface{}) {
	if !isTextValue(v) {
		return
	}
	var s string
	if t, isString := v.(string); isString {
		s = t
	} else if st, isStringer := v.(fmt.Stringer); isStringer {
		s = st.String()
	}
	t := strings.TrimLeft(s, " \t\n\r")
	start := 0
	if strings.HasPrefix(t, "-") || strings.HasPrefix(t, "+") {
		start = 1
	}
	end := start
	for end < len(t) && t[end] >= '0' && t[end] <= '9' {
		end++
	}
	if end == start {
		return
	}
	neg := t[0] == '-'
	_, signedErr := strconv.ParseInt(t[:end], 10, 64)
	_, unsignedErr := strconv.ParseUint(strings.TrimPrefix(t[:end], "+"), 10, 64)
	switch {
	case signedErr == nil && neg:
		if typeName == "UNSIGNED" {
			if wn, ok := ev.(WarningNoter); ok {
				wn.NoteWarning(errors.New("Cast to unsigned converted negative integer to its positive complement")) //nolint:staticcheck // MySQL's message (1105)
			}
		}
	case signedErr == nil:
	case !neg && unsignedErr == nil:
		if typeName == "SIGNED" {
			if wn, ok := ev.(WarningNoter); ok {
				wn.NoteWarning(errors.New("Cast to signed converted positive out-of-range integer to its negative complement")) //nolint:staticcheck // MySQL's message (1105)
			}
		}
	case strings.TrimRight(t[end:], " \t\n\r") == "":
		if cn, ok := ev.(ConversionNoter); ok {
			cn.NoteConversion(fmt.Errorf("Truncated incorrect INTEGER value: '%s'", s)) //nolint:staticcheck // MySQL's message (1292)
		}
	}
}

// zeroDateAddTime answers ADDTIME/SUBTIME of a DATE, DATETIME or
// TIMESTAMP value that is the zero date: NULL, as MySQL's get_date
// refuses it (ADDTIME(FROM_DAYS(0), 1) and ADDTIME(d, 1) of a zero DATE
// column; it read the text as a time, 00:00:01), with no warning.
func zeroDateAddTime(e *FunctionCall, args []interface{}, ev Evaluator) (interface{}, bool) {
	if len(e.Args) != 2 || len(args) != 2 || args[0] == nil ||
		!(strings.EqualFold(e.Name, "ADDTIME") || strings.EqualFold(e.Name, "SUBTIME")) {
		return nil, false
	}
	var s string
	switch x := args[0].(type) {
	case string:
		s = x
	case fmt.Stringer:
		s = x.String()
	default:
		return nil, false
	}
	t := strings.TrimSpace(s)
	if !strings.HasPrefix(t, "0000-00-00") || strings.ContainsAny(t, "123456789") {
		return nil, false
	}
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return nil, false
	}
	switch tt.TemporalType(e.Args[0], args[0]) {
	case "DATE", "DATETIME", "TIMESTAMP":
	default:
		return nil, false
	}
	return nil, true
}

// doubleBigintOverflow is MySQL's val_int of a DOUBLE x, read from e, that
// rounds past BIGINT: a computed DOUBLE (an operation, a function, a
// negated literal, a SUM or AVG) fails with 1690 naming e
// (Item_real_func::val_int: CAST(POW(10, 20) AS SIGNED), LEFT(s, 1e20 + 0),
// (1e19 + 0) >> 1), a DOUBLE column saturates with 1292
// (Field_double::val_int) and a literal saturates quietly; both return
// nil, nil for the caller to saturate (a grouped MIN/MAX too, read from a
// temporary table's DOUBLE field). A FLOAT column and a scalar subquery
// convert unchecked (Field_float::val_int,
// Item_cache_real::val_int: (longlong) of the double), which x86 makes
// BIGINT's least value for either sign: repl is that value.
func doubleBigintOverflow(ev Evaluator, e Expression, x float64) (repl interface{}, err error) {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return nil, nil
	}
	if r := math.Round(x); r < 1<<63 && r >= -(1<<63) {
		return nil, nil
	}
	inner := e
	for {
		a, ok := inner.(*AliasExpr)
		if !ok {
			break
		}
		inner = a.Expr
	}
	least := int64(math.MinInt64)
	switch y := inner.(type) {
	case *Identifier, *QualifiedIdentifier:
		if !ApproximateExpr(inner, ev) {
			return nil, nil
		}
		if single, _ := floatColumnText(inner, ev); single {
			return least, nil
		}
		if cn, ok := ev.(ConversionNoter); ok {
			cn.NoteConversion(fmt.Errorf("Truncated incorrect INTEGER value: '%s'", MySQLDoubleText(x))) //nolint:staticcheck // MySQL's message (1292)
		}
		return nil, nil
	case *SubqueryExpr:
		return least, nil
	case *NumberLiteral:
		if fc := y.Source; fc != nil && (strings.EqualFold(fc.Name, "MIN") || strings.EqualFold(fc.Name, "MAX")) {
			// A grouped MIN/MAX is read from its temporary table's field,
			// of its argument's type (an ungrouped one is the cached
			// value, BIGINT's least, which is not followed).
			if len(fc.Args) == 1 {
				if single, _ := floatColumnText(fc.Args[0], ev); single {
					return least, nil
				}
			}
			if cn, ok := ev.(ConversionNoter); ok {
				cn.NoteConversion(fmt.Errorf("Truncated incorrect INTEGER value: '%s'", MySQLDoubleText(x))) //nolint:staticcheck // MySQL's message (1292)
			}
			return nil, nil
		}
		if y.Source == nil && !strings.HasPrefix(y.Raw, "-") {
			return nil, nil
		}
	}
	if !ApproximateExpr(inner, ev) {
		return nil, nil
	}
	text, ok := errorExprText(ev, inner)
	if !ok {
		text = MySQLDoubleText(x)
	}
	return nil, fmt.Errorf("BIGINT value is out of range in '%s'", text) //nolint:staticcheck // MySQL's message (1690)
}

// integerArgumentOverflow is doubleBigintOverflow for fn's integer
// parameters (REPEAT('a', POW(10, 20)) is 1690, REPEAT(NULL, POW(10, 20))
// too: functions that stop at a NULL argument returned before this).
func integerArgumentOverflow(fn string, exprs []Expression, args []interface{}, ev Evaluator) error {
	positions, ok := integerArgumentPositions[strings.ToUpper(fn)]
	if strings.EqualFold(fn, "CHAR") {
		// CHAR reads every argument as an integer: CHAR(POW(10, 20)).
		positions, ok = make([]int, len(args)), true
		for i := range positions {
			positions[i] = i
		}
	}
	if !ok {
		return nil
	}
	for _, i := range positions {
		if i >= len(args) || i >= len(exprs) {
			continue
		}
		if f, ok := args[i].(float64); ok {
			repl, err := doubleBigintOverflow(ev, exprs[i], f)
			if err != nil {
				return err
			}
			if repl != nil {
				args[i] = repl
			}
		}
	}
	return nil
}
