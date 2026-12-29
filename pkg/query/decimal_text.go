package query

import (
	"math"
	"slices"
	"strconv"
	"strings"
)

// MySQL writes a DECIMAL as text with its scale: CONCAT('v=', price) for a
// DECIMAL(8,3) price of 1.5 is 'v=1.500', and CONCAT(1, 2.50) is '12.50'.
// The engine holds DECIMAL values as numbers without their scale, so it
// comes from the argument's expression: a DECIMAL column (through
// DecimalColumnEvaluator) or a literal with a decimal point.

// DecimalColumnEvaluator is implemented by evaluators that know the scale of
// DECIMAL columns.
type DecimalColumnEvaluator interface {
	ColumnDecimalScale(table, column string) (int, bool)
}

// DecimalScale is the DECIMAL scale MySQL gives e (decimalScaleOf).
func DecimalScale(e Expression, ev Evaluator) (int, bool) { return decimalScaleOf(e, ev) }

// decimalScaleOf returns the DECIMAL scale of e, when e is a DECIMAL column
// or a decimal literal.
// maxDecimalScale is MySQL's DECIMAL_MAX_SCALE: a result scale past it
// (d / 1.5 of a DECIMAL(65,30) d) is shown at 30 digits in string
// contexts (DecimalText), while arithmetic keeps the wider value.
const maxDecimalScale = 30

// UserDecimalOperand reports a DECIMAL user variable's value (a literal
// the parser substituted for @v): as an operand its scale is MySQL's
// DECIMAL_MAX_SCALE, since Item_func_get_user_var types a DECIMAL
// variable with 30 decimals (SET @p = 1.50; @p + 1 is
// 2.500000000000000000000000000000), while @p alone keeps its digits.
func UserDecimalOperand(e Expression) bool {
	x, ok := e.(*NumberLiteral)
	return ok && x.UserVar != "" && strings.IndexByte(x.Raw, '.') >= 0 && !strings.ContainsAny(x.Raw, "eE")
}

// operandDecimalScale is decimalScaleOf of an operator's operand.
func operandDecimalScale(e Expression, ev Evaluator) (int, bool) {
	if UserDecimalOperand(e) {
		return maxDecimalScale, true
	}
	return decimalScaleOf(e, ev)
}

func decimalScaleOf(e Expression, ev Evaluator) (int, bool) {
	switch x := e.(type) {
	case *NumberLiteral:
		if x.Source != nil {
			return decimalScaleOf(x.Source, ev)
		}
		raw := x.Raw
		if BigIntegerLiteral(raw) {
			return 0, true // DECIMAL(n,0) in MySQL
		}
		dot := strings.IndexByte(raw, '.')
		if dot < 0 || strings.ContainsAny(raw, "eExX") {
			return 0, false
		}
		return len(raw) - dot - 1, true
	case *BinaryExpr:
		// MySQL's result scale: the larger for + and -, the sum for *, the
		// dividend's plus 4 for /. An
		// integer literal has scale 0; at least one side must be DECIMAL.
		ls, lok := operandDecimalScale(x.Left, ev)
		rs, rok := operandDecimalScale(x.Right, ev)
		// A DATE/DATETIME/TIME column is a DECIMAL of its fractional
		// digits next to a DECIMAL, in a division or with digits of its
		// own: d % b is 1.00 and d / 1 20240131000000.0000 (d + 1 stays
		// an integer).
		if tf, ok := ev.(TemporalFracEvaluator); ok && (x.Operator == TokenPlus || x.Operator == TokenMinus || x.Operator == TokenStar || x.Operator == TokenSlash || x.Operator == TokenPercent) {
			if f, isTemporal := tf.TemporalColumnFrac(x.Left); !lok && isTemporal && (rok || f > 0 || x.Operator == TokenSlash) {
				ls, lok = f, true
			}
			if f, isTemporal := tf.TemporalColumnFrac(x.Right); !rok && isTemporal && (lok || f > 0 || x.Operator == TokenSlash) {
				rs, rok = f, true
			}
		}
		// (rok/lok first: integerOperand walks the operand, and a chain
		// of integer + took cubic time in its length.)
		if !lok && rok && integerOperand(x.Left, ev) {
			ls, lok = 0, true
		}
		if !rok && lok && integerOperand(x.Right, ev) {
			rs, rok = 0, true
		}
		if x.Operator == TokenSlash && (lok || integerOperand(x.Left, ev)) && (rok || integerOperand(x.Right, ev)) {
			return ls + DivPrecisionIncrement(), true // 10/4 is DECIMAL 2.5000, even of integers (columns too)
		}
		if !lok || !rok {
			return 0, false
		}
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenPercent:
			return max(ls, rs), true
		case TokenStar:
			return ls + rs, true
		case TokenSlash:
			return ls + DivPrecisionIncrement(), true
		}
		return 0, false
	case *UnaryExpr:
		if x.Operator == TokenMinus {
			return operandDecimalScale(x.Expr, ev)
		}
	case *CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "DECIMAL", "DEC", "NUMERIC", "FIXED":
			if x.Scale > 0 {
				return x.Scale, true
			}
			return 0, true
		}
	case *FunctionCall:
		// MySQL keeps a DECIMAL argument's scale through these
		// (CAST(MAX(price) AS CHAR) is '2.50'), AVG adds 4, and ROUND /
		// TRUNCATE with a literal digit count use it.
		switch strings.ToUpper(x.Name) {
		case "MIN", "MAX", "SUM", "ABS", "ANY_VALUE":
			if len(x.Args) == 1 {
				return operandDecimalScale(x.Args[0], ev)
			}
		case "AVG":
			if len(x.Args) == 1 {
				if sc, ok := decimalScaleOf(x.Args[0], ev); ok {
					return sc + DivPrecisionIncrement(), true
				}
				if integerOperand(x.Args[0], ev) {
					return DivPrecisionIncrement(), true // AVG of integers is a DECIMAL: AVG(LENGTH(s)) is 0.8636
				}
			}
		case "UNIX_TIMESTAMP":
			// A number argument's decimals (six for a DOUBLE): CONCAT(
			// UNIX_TIMESTAMP(20240101.5)) is '1704067200.0'.
			if len(x.Args) == 1 {
				if ApproximateExpr(x.Args[0], ev) {
					return 6, true
				}
				if sc, ok := decimalScaleOf(x.Args[0], ev); ok && sc > 0 {
					return min(sc, 6), true
				}
				if sc := widestBranchScale(x.Args[0], ev); sc > 0 {
					return min(sc, 6), true // UNIX_TIMESTAMP(IF(c, 1, 2.5)) is 0.0
				}
				if sl, isText := x.Args[0].(*StringLiteral); isText && !sl.Hex {
					// A string constant's digits, six when it names no
					// date-time: CONCAT(UNIX_TIMESTAMP('abc')) is
					// '0.000000'.
					if us, isScaler := ev.(UnixTimestampScaler); isScaler {
						if sc := us.UnixTimestampScale(sl.Value); sc > 0 {
							return sc, true
						}
					}
				}
			}
		case "ROUND", "TRUNCATE":
			if len(x.Args) == 2 {
				if sc, ok := decimalScaleOf(x.Args[0], ev); ok {
					if n, ok := x.Args[1].(*NumberLiteral); ok && n.Value >= 0 && n.Value == float64(int(n.Value)) {
						// No more digits than the argument has:
						// CAST(ROUND(2.5, 2) AS CHAR) is '2.5'.
						return min(int(n.Value), sc), true
					}
				}
			}
		case "GREATEST", "LEAST":
			// The larger scale of DECIMAL and integer arguments:
			// MD5(GREATEST(-0.75, 2.5)) hashes '2.50'.
			best, any := 0, false
			if mixedTemporalExtreme(x.Args, ev) {
				return 0, false // a string of the chosen argument
			}
			for _, a := range x.Args {
				if sl, ok := a.(*StringLiteral); ok && sl.Hex {
					// A hex literal is a binary string here: the
					// arguments compare and return as strings, and 1 %
					// LEAST(0.1, 0x41) is a DOUBLE (0.09999999999999995).
					return 0, false
				}
				if sc, ok := decimalScaleOf(a, ev); ok {
					any = true
					best = max(best, sc)
				} else if sc := widestBranchScale(a, ev); sc > 0 {
					// An IF/CASE of integers and DECIMALs has its widest
					// branch's scale: GREATEST(IF(c, 100, 1.0000), -1) is
					// 100.0000.
					any = true
					best = max(best, sc)
				} else if !integerOperand(a, ev) {
					return 0, false
				}
			}
			return best, any
		case "MOD":
			// MOD(x, y) is x % y: the larger scale (MOD(7, 1.00) is 0.00).
			if len(x.Args) == 2 {
				return decimalScaleOf(&BinaryExpr{Left: x.Args[0], Operator: TokenPercent, Right: x.Args[1]}, ev)
			}
		case "NULLIF":
			// NULLIF(x, y) has x's type.
			if len(x.Args) == 2 {
				return decimalScaleOf(x.Args[0], ev)
			}
		case "IFNULL", "COALESCE":
			best, any := 0, false
			for _, a := range x.Args {
				if sc, ok := decimalScaleOf(a, ev); ok {
					any = true
					best = max(best, sc)
				} else if !integerOperand(a, ev) {
					switch a.(type) {
					case *NullLiteral, *BooleanLiteral:
					default:
						return 0, false
					}
				}
			}
			return best, any
		}
	case *Identifier:
		if de, ok := ev.(DecimalColumnEvaluator); ok {
			return de.ColumnDecimalScale("", x.Name)
		}
	case *QualifiedIdentifier:
		if de, ok := ev.(DecimalColumnEvaluator); ok {
			return de.ColumnDecimalScale(x.Table, x.Column)
		}
	}
	return 0, false
}

// DecimalText returns v, the value of e, as MySQL's text of a DECIMAL when e
// is DECIMAL-typed; other values are returned unchanged.
func DecimalText(e Expression, v interface{}, ev Evaluator) interface{} {
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case int64, int, uint64:
		// An integer is exact at any scale: CONCAT(IFNULL(123456789012345678,
		// 2.5)) is '123456789012345678.0' (through a float64, ...680.0).
		scale, ok := decimalScaleOf(e, ev)
		if !ok {
			return v
		}
		scale = min(scale, maxDecimalScale)
		var text string
		switch n := x.(type) {
		case int64:
			text = strconv.FormatInt(n, 10)
		case int:
			text = strconv.Itoa(n)
		case uint64:
			text = strconv.FormatUint(n, 10)
		}
		if scale > 0 {
			text += "." + strings.Repeat("0", scale)
		}
		return text
	case bool:
		// A truth value branch: QUOTE(IFNULL(FALSE, 3.14159)) is
		// '0.00000'.
		if x {
			f = 1
		}
	case Decimal:
		scale, ok := decimalScaleOf(e, ev)
		if !ok {
			return string(x)
		}
		scale = min(scale, maxDecimalScale)
		if text, ok := FormatDecimalText(string(x), scale); ok {
			return text
		}
		return string(x)
	default:
		return v
	}
	scale, ok := decimalScaleOf(e, ev)
	if !ok {
		return v
	}
	scale = min(scale, maxDecimalScale)
	if text, ok := DecimalFloatText(f, scale); ok {
		return text
	}
	return strconv.FormatFloat(f, 'f', scale, 64)
}

// BitColumnEvaluator reports the width of a BIT(n) column reference.
type BitColumnEvaluator interface {
	ColumnBitWidth(table, column string) (int, bool)
}

// StringContextText is v as a string function, LIKE, CAST AS CHAR or
// GROUP_CONCAT reads it: a BIT(n) column's value is its big-endian bytes,
// (n+7)/8 of them, as MySQL's binary string (CONCAT(b) of b'01000001' is
// 'A', not '65'), and a DECIMAL its text with the scale (DecimalText).
func StringContextText(e Expression, v interface{}, ev Evaluator) interface{} {
	if b, ok := bitColumnBytes(e, v, ev); ok {
		return b
	}
	switch x := v.(type) {
	case float64, int64:
		if n, isInt := x.(int64); isInt && n == 0 && yearColumn(e, ev) {
			return "0000" // the zero year reads as 0000 in strings (CONCAT, CAST AS CHAR)
		}
		if single, decimals := floatColumnText(e, ev); single || decimals >= 0 {
			// A FLOAT column is its six-digit text (CONCAT(f) of 0.1 is
			// '0.1'), a FLOAT(M,D)/DOUBLE(M,D) one has D decimals
			// (CAST(pct AS CHAR) of FLOAT(5,2) is '12.50'); a whole value
			// reads back as an integer.
			f, _ := x.(float64)
			if n, isInt := x.(int64); isInt {
				f = float64(n)
			}
			if decimals >= 0 {
				return strconv.FormatFloat(f, 'f', decimals, 64)
			}
			return MySQLFloatStringText(f)
		}
		if d, ok := FixedDoubleDecimals(e); ok {
			f, _ := x.(float64)
			if n, isInt := x.(int64); isInt {
				f = float64(n)
			}
			return strconv.FormatFloat(f, 'f', d, 64) // CONCAT(PI() * 2) is '6.283185'
		}
	}
	return DecimalText(e, v, ev)
}

// FloatColumnEvaluator describes a FLOAT/DOUBLE column reference's text
// form: single for a single-precision FLOAT (FLOAT, FLOAT(p) with
// p <= 24), decimals >= 0 for FLOAT(M,D)/DOUBLE(M,D).
type FloatColumnEvaluator interface {
	ColumnFloatText(table, column string) (single bool, decimals int)
}

func floatColumnText(e Expression, ev Evaluator) (single bool, decimals int) {
	fe, ok := ev.(FloatColumnEvaluator)
	if !ok {
		return false, -1
	}
	switch x := e.(type) {
	case *Identifier:
		return fe.ColumnFloatText("", x.Name)
	case *QualifiedIdentifier:
		return fe.ColumnFloatText(x.Table, x.Column)
	}
	return false, -1
}

// YearColumnEvaluator reports a YEAR column reference.
type YearColumnEvaluator interface {
	ColumnIsYear(table, column string) bool
}

func yearColumn(e Expression, ev Evaluator) bool {
	ye, ok := ev.(YearColumnEvaluator)
	if !ok {
		return false
	}
	switch x := e.(type) {
	case *Identifier:
		return ye.ColumnIsYear("", x.Name)
	case *QualifiedIdentifier:
		return ye.ColumnIsYear(x.Table, x.Column)
	}
	return false
}

func bitColumnBytes(e Expression, v interface{}, ev Evaluator) (string, bool) {
	be, ok := ev.(BitColumnEvaluator)
	if !ok {
		return "", false
	}
	var n uint64
	switch x := v.(type) {
	case int64:
		n = uint64(x)
	case uint64:
		n = x
	default:
		return "", false
	}
	var width int
	switch x := e.(type) {
	case *Identifier:
		width, ok = be.ColumnBitWidth("", x.Name)
	case *QualifiedIdentifier:
		width, ok = be.ColumnBitWidth(x.Table, x.Column)
	default:
		return "", false
	}
	if !ok || width < 1 || width > 64 {
		return "", false
	}
	out := make([]byte, (width+7)/8)
	for i := len(out) - 1; i >= 0; i-- {
		out[i] = byte(n)
		n >>= 8
	}
	return string(out), true
}

// decimalTextFunctions read their arguments as strings: MySQL gives them
// a DECIMAL as its text with the scale, so LENGTH(1.50) is 4, LPAD(amt, 8,
// '*') of 1.50 is '****1.50' and MD5(amt) hashes '1.50'. They used to see
// the float (1.5).
var decimalTextFunctions = map[string]bool{
	"CONCAT": true, "CONCAT_WS": true, "QUOTE": true,
	"LENGTH": true, "OCTET_LENGTH": true, "CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "BIT_LENGTH": true,
	"LEFT": true, "RIGHT": true, "SUBSTRING": true, "SUBSTR": true, "MID": true, "SUBSTRING_INDEX": true,
	"LPAD": true, "RPAD": true, "REPLACE": true, "REVERSE": true, "REPEAT": true, "INSERT": true,
	"UPPER": true, "LOWER": true, "UCASE": true, "LCASE": true,
	"TRIM": true, "LTRIM": true, "RTRIM": true,
	"INSTR": true, "LOCATE": true, "POSITION": true, "STRCMP": true, "FIND_IN_SET": true,
	"MD5": true, "SHA": true, "SHA1": true, "SHA2": true, "CRC32": true, "TO_BASE64": true,
	"ASCII": true, "ORD": true, "SOUNDEX": true, "ELT": true,
	"REGEXP_LIKE": true, "REGEXP_INSTR": true, "REGEXP_SUBSTR": true, "REGEXP_REPLACE": true,
	"INET_ATON": true, // INET_ATON(1.0000) reads '1.0000': 1.0.0.0
	"UNHEX":     true, // UNHEX(1.0000) reads '1.0000': no hex digits, NULL
}

// textOfDecimalArguments writes the DECIMAL arguments of the string
// functions (decimalTextFunctions) with their scale. Integer arguments
// (lengths, positions) are not DECIMAL-typed and stay numbers.
func textOfDecimalArguments(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	if !decimalTextFunctions[strings.ToUpper(name)] {
		return
	}
	positions := integerArgumentPositions[strings.ToUpper(name)]
	for i := 0; i < len(args) && i < len(exprs); i++ {
		if slices.Contains(positions, i) {
			// An integer parameter already read as its integer: its
			// DECIMAL text (LEFT('abc', 1.6)'s '2.0') warned 1292.
			continue
		}
		args[i] = StringContextText(exprs[i], args[i], ev)
	}
}

func isIntegerLiteral(e Expression) bool {
	n, ok := e.(*NumberLiteral)
	return ok && n.Raw != "" && !strings.ContainsAny(n.Raw, ".eExX")
}

// IntegerColumnEvaluator is implemented by evaluators that know which
// column references hold integer columns.
type IntegerColumnEvaluator interface {
	ColumnIsInteger(table, column string) bool
}

// integerOperand reports an operand of integer type: an integer literal,
// an integer column or COUNT. Next to a DECIMAL it has scale 0
// (MySQL's p * qty of a DECIMAL(10,2) p is DECIMAL with scale 2).
func integerOperand(e Expression, ev Evaluator) bool {
	switch x := e.(type) {
	case *NumberLiteral:
		return isIntegerLiteral(x)
	case *StringLiteral:
		return x.Hex // 0x41 in arithmetic is BIGINT UNSIGNED: 1 / 0x41 is 0.0154
	case *BooleanLiteral, *LikeExpr, *InExpr, *BetweenExpr, *IsNullExpr, *ExistsExpr:
		return true // truth values: (x LIKE y) % 1.0000 is 0.0000
	case *BinaryExpr:
		// Bit operators are BIGINT UNSIGNED, comparisons and AND/OR/XOR
		// integers: (5 & 7) / 1 is the DECIMAL 5.0000, so adding
		// 18446744073709551615 to it is no BIGINT UNSIGNED overflow.
		switch x.Operator {
		case TokenBitAnd, TokenBitOr, TokenBitXor, TokenShiftLeft, TokenShiftRight,
			TokenAnd, TokenOr, TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
			return true
		case TokenPlus, TokenMinus, TokenStar, TokenPercent:
			// Integer arithmetic stays an integer: (100 * 100) % b is an
			// exact DECIMAL remainder, not fmod of doubles.
			return integerOperand(x.Left, ev) && integerOperand(x.Right, ev)
		}
		return false
	case *FunctionCall:
		if integerFunctions[strings.ToUpper(x.Name)] {
			return true // LENGTH('abc') / 2 is the DECIMAL 1.5000
		}
		switch strings.ToUpper(x.Name) {
		case "COUNT":
			return true
		case "ROUND", "TRUNCATE", "ABS":
			// Of an integer, an integer: ROUND(100 * 100, 2) % b is exact.
			return len(x.Args) >= 1 && integerOperand(x.Args[0], ev)
		case "MOD":
			return len(x.Args) == 2 && integerOperand(x.Args[0], ev) && integerOperand(x.Args[1], ev)
		case "FLOOR", "CEIL", "CEILING":
			// FLOOR/CEIL of an exact number is an integer in MySQL
			// (FLOOR(price) / 100 is a DECIMAL of scale 4).
			if len(x.Args) == 1 {
				if _, ok := decimalScaleOf(x.Args[0], ev); ok {
					return true
				}
				return integerOperand(x.Args[0], ev)
			}
		}
		return false
	case *Identifier:
		ie, ok := ev.(IntegerColumnEvaluator)
		return ok && ie.ColumnIsInteger("", x.Name)
	case *QualifiedIdentifier:
		ie, ok := ev.(IntegerColumnEvaluator)
		return ok && ie.ColumnIsInteger(x.Table, x.Column)
	case *CastExpr:
		// CAST(x AS SIGNED/UNSIGNED): IFNULL(CAST(5 AS UNSIGNED), 2.5) is 5.0.
		t := strings.ToUpper(strings.TrimSpace(x.TypeName))
		return !x.Array && (strings.HasPrefix(t, "SIGNED") || strings.HasPrefix(t, "UNSIGNED"))
	case *UnaryExpr:
		// ~x is BIGINT UNSIGNED and NOT x an integer: ~1 * 2.0 is the
		// DECIMAL 36893488147419103228.0, no BIGINT UNSIGNED overflow.
		return x.Operator == TokenBitNot || x.Operator == TokenNot ||
			x.Operator == TokenMinus && integerOperand(x.Expr, ev)
	}
	return false
}

// integerFunctions always return an integer (or NULL) in MySQL, so next
// to a DECIMAL they have scale 0 (the engine's integerFunctionTypes).
var integerFunctions = map[string]bool{
	"LENGTH": true, "CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "OCTET_LENGTH": true,
	"BIT_LENGTH": true, "LOCATE": true, "INSTR": true, "POSITION": true, "FIELD": true,
	"FIND_IN_SET": true, "ASCII": true, "ORD": true, "DATEDIFF": true, "TO_DAYS": true,
	"TO_SECONDS": true, "YEAR": true, "MONTH": true, "DAY": true, "DAYOFMONTH": true,
	"DAYOFWEEK": true, "DAYOFYEAR": true, "WEEKDAY": true, "WEEK": true, "WEEKOFYEAR": true,
	"YEARWEEK": true, "QUARTER": true, "HOUR": true, "MINUTE": true, "SECOND": true,
	"MICROSECOND": true, "STRCMP": true, "CRC32": true, "BIT_COUNT": true, "SIGN": true,
	"JSON_LENGTH": true, "JSON_DEPTH": true, "TIMESTAMPDIFF": true, "PERIOD_DIFF": true,
	"PERIOD_ADD": true, "INET_ATON": true,
}

// BigIntegerLiteral reports an integer literal too large for BIGINT, which
// MySQL reads as a DECIMAL (SELECT 100000000000000000000 prints its digits,
// not 1e20). The engine holds its value as a float64.
func BigIntegerLiteral(raw string) bool {
	digits := strings.TrimPrefix(raw, "-")
	if digits == "" {
		return false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return false
		}
	}
	_, err := strconv.ParseInt(raw, 10, 64)
	return err != nil
}

// stringTypedBranchValue is v, the value of branch (one of branches: the
// results of IF/CASE or the arguments of COALESCE/IFNULL), as MySQL
// returns it when a branch is a string literal: the result is then a
// string, and a DECIMAL branch's value is its text with its scale
// (COALESCE(price, 'n/a') of 11.8 in a DECIMAL(8,2) is '11.80').
func stringTypedBranchValue(branches []Expression, branch Expression, v interface{}, ev Evaluator) interface{} {
	if _, isBool := v.(bool); !isNumberValue(v) && !isBool {
		return v
	}
	stringTyped := false
	for _, b := range branches {
		if stringTypedBranch(b, ev) {
			stringTyped = true
			break
		}
	}
	if !stringTyped {
		return v
	}
	return numberAsText(StringContextText(branch, v, ev))
}

// numberAsText is a number branch of a string-typed IF/CASE/COALESCE as
// the text MySQL returns: HEX(IF(FALSE, 'x', -1)) is 2D31 and
// '-3.5e1' < IF(FALSE, ' 5 ', -1) compares strings (as numbers both were
// wrong).
func numberAsText(v interface{}) interface{} {
	switch x := v.(type) {
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return MySQLDoubleText(x)
	case Decimal:
		return string(x)
	case bool:
		if x {
			return "1" // CASE WHEN 1 THEN TRUE ELSE 'x' END is '1'
		}
		return "0"
	}
	return v
}

// branchValue evaluates the CASE result branch (see stringTypedBranchValue).
func (e *CaseExpr) branchValue(branch Expression, ev Evaluator) (interface{}, error) {
	v, err := branch.Evaluate(ev)
	if _, isBool := v.(bool); err != nil || (!isNumberValue(v) && !isBool) {
		return v, err
	}
	stringTyped := e.Else != nil && stringTypedBranch(e.Else, ev)
	for _, w := range e.Whens {
		stringTyped = stringTyped || stringTypedBranch(w.Result, ev)
	}
	if !stringTyped {
		if e.ScaledResult {
			branches := []Expression{e.Else}
			for _, w := range e.Whens {
				branches = append(branches, w.Result)
			}
			return scaledBranchValue(branches, branch, v, ev, e.BranchText), nil
		}
		return v, nil
	}
	return numberAsText(StringContextText(branch, v, ev)), nil
}

// MySQL prints an IF or CASE select item's value with the scale of the
// branch that produced it: IF(paid, amount, 0) is '10.50' for a
// DECIMAL(8,2) amount and '0' otherwise, CASE WHEN x THEN 1 ELSE 2.50 END
// is '2.50'. The engine holds such DECIMALs as float64s, which lost the
// trailing zeros.

// scaledBranchValue is v, the value of a DECIMAL-typed branch, as a
// Decimal written with the branch's scale; other values are returned
// unchanged. Only select items and string function arguments are marked
// (markScaledResult, markBranchText), so other nested uses (SUM(IF(...)))
// keep their float64s. A string function reads the branch's own text
// (branchText), whatever the other branches' types.
func scaledBranchValue(branches []Expression, branch Expression, v interface{}, ev Evaluator, branchText bool) interface{} {
	for _, b := range branches {
		if b != nil && !branchText && ApproximateExpr(b, ev) {
			return v // a DOUBLE branch makes the result a DOUBLE
		}
	}
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case int64:
		f = float64(x) // a whole DECIMAL value reads back as an integer
	default:
		return v
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || math.Abs(f) >= 1e15 {
		return v
	}
	scale, ok := decimalScaleOf(branch, ev)
	if !ok || scale <= 0 || scale > 30 {
		return v
	}
	return Decimal(FloatAtScale(f, scale))
}

// markBranchText marks an IF or CASE argument of a string function (see
// scaledBranchValue).
func markBranchText(e Expression) {
	switch x := e.(type) {
	case *CaseExpr:
		x.ScaledResult, x.BranchText = true, true
	case *FunctionCall:
		if strings.EqualFold(x.Name, "IF") {
			x.ScaledResult, x.BranchText = true, true
		}
	}
}

// markScaledResult marks a select item that is IF or CASE (see
// scaledBranchValue).
func markScaledResult(e Expression) {
	if a, ok := e.(*AliasExpr); ok {
		e = a.Expr
	}
	switch x := e.(type) {
	case *CaseExpr:
		x.ScaledResult = true
	case *FunctionCall:
		if strings.EqualFold(x.Name, "IF") {
			x.ScaledResult = true
		}
	}
}

// markSetOpBranchItems marks the IFNULL and COALESCE select items of a
// set operation branch (IF and CASE are marked as every select item is):
// MySQL writes such an item's value into a string column as the chosen
// argument's own text (IFNULL(d, 0) is '0' or '-3.50'). The set
// operation turns the values back into numbers for other columns
// (catalog.SetOpScaledItem).
func markSetOpBranchItems(s Statement) {
	sel, ok := s.(*SelectStmt)
	if !ok || sel == nil {
		return
	}
	if len(sel.Columns) == 1 && sel.From != nil && strings.HasPrefix(sel.From.Alias, "__derived_") {
		if star, ok := sel.Columns[0].(*StarExpr); ok && star.Table == "" {
			if sel.From.Subquery != nil {
				markSetOpBranchItems(sel.From.Subquery) // (SELECT ... LIMIT n)
			}
			return
		}
	}
	for _, item := range sel.Columns {
		if a, ok := item.(*AliasExpr); ok {
			item = a.Expr
		}
		switch x := item.(type) {
		case *CaseExpr:
			x.SetOpItem = true
		case *FunctionCall:
			switch strings.ToUpper(x.Name) {
			case "IFNULL", "COALESCE":
				x.ScaledResult, x.SetOpItem = true, true
			case "IF":
				x.SetOpItem = true
			}
		}
	}
}

func isNumberValue(v interface{}) bool {
	switch v.(type) {
	case float64, int64, int, Decimal:
		return true
	}
	return false
}

// textResultFunctions always return a string.
var textResultFunctions = map[string]bool{
	"CONCAT": true, "CONCAT_WS": true, "QUOTE": true, "LEFT": true, "RIGHT": true,
	"SUBSTRING": true, "SUBSTR": true, "MID": true, "SUBSTRING_INDEX": true, "LPAD": true,
	"RPAD": true, "REPLACE": true, "REVERSE": true, "REPEAT": true, "INSERT": true,
	"UPPER": true, "LOWER": true, "UCASE": true, "LCASE": true, "TRIM": true, "LTRIM": true,
	"RTRIM": true, "MD5": true, "SHA": true, "SHA1": true, "SHA2": true, "TO_BASE64": true,
	"SOUNDEX": true, "HEX": true, "SPACE": true, "FORMAT": true, "ELT": true,
	"MAKE_SET": true, "EXPORT_SET": true, "LOAD_FILE": true, "DATE_FORMAT": true,
	"TIME_FORMAT": true, "INET_NTOA": true, "BIN": true, "OCT": true, "CONV": true,
	"CHAR_UTF8": true, "REGEXP_SUBSTR": true, "REGEXP_REPLACE": true, "UUID": true,
}

// TextColumnEvaluator reports a CHAR/VARCHAR/TEXT/ENUM/SET column: a
// branch of IF/CASE/COALESCE/IFNULL reading one makes the result a string
// (COALESCE(i, s) of 5 is '5', IFNULL(d, s) of a DECIMAL(6,2) 2.5 is
// '2.50').
type TextColumnEvaluator interface {
	IsTextColumn(e Expression) bool
}

// stringTypedBranch reports a branch that makes an IF/CASE/COALESCE/
// IFNULL a string: one typed so by its syntax or a text column.
func stringTypedBranch(b Expression, ev Evaluator) bool {
	if b == nil {
		return false
	}
	if textTypedBranch(b, 0) || mixedTimeExtremeBranch(b, ev) {
		return true
	}
	tc, ok := ev.(TextColumnEvaluator)
	return ok && tc.IsTextColumn(b)
}

// timeResultFunctions return a TIME.
var timeResultFunctions = map[string]bool{
	"TIMEDIFF": true, "SEC_TO_TIME": true, "MAKETIME": true, "TIME": true,
	"CURTIME": true, "CURRENT_TIME": true, "UTC_TIME": true,
}

// mixedTimeExtremeBranch reports GREATEST/LEAST of a TIME and other
// values, no DATE/DATETIME/TIMESTAMP among them: MySQL compares them as
// strings and returns a VARCHAR, so COALESCE(1.50, LEAST(0.1, t)) is the
// string '1.50'.
func mixedTimeExtremeBranch(b Expression, ev Evaluator) bool {
	fc, ok := b.(*FunctionCall)
	if !ok || !strings.EqualFold(fc.Name, "GREATEST") && !strings.EqualFold(fc.Name, "LEAST") {
		return false
	}
	st, ok := ev.(StaticTemporalEvaluator)
	if !ok {
		return false
	}
	timeArg, other := false, false
	for _, a := range fc.Args {
		if _, null := a.(*NullLiteral); null {
			continue
		}
		typ := ""
		if kind, _, isCast := temporalCastKind(a); isCast {
			typ = kind
		} else if f, isCall := a.(*FunctionCall); isCall && timeResultFunctions[strings.ToUpper(f.Name)] {
			typ = "TIME"
		} else {
			typ = st.StaticTemporalType(a)
		}
		switch typ {
		case "TIME":
			timeArg = true
		case "DATE", "DATETIME", "TIMESTAMP", "YEAR":
			return false
		default:
			other = true
		}
	}
	return timeArg && other
}

// TextTypedExpression reports an expression MySQL types as a string by
// its syntax: a string literal, a string function, or an IF/IFNULL/
// COALESCE/NULLIF/CASE with such a branch (textTypedBranch).
func TextTypedExpression(e Expression) bool { return textTypedBranch(e, 0) }

// textTypedBranch reports an IF/IFNULL/COALESCE/CASE branch MySQL types as
// a string, which makes the whole expression a string: a string literal,
// a string function (CONCAT(...)), or a nested IF/IFNULL/COALESCE/NULLIF/
// CASE of such a branch (HEX(IFNULL(100, IF(c, 0, ”))) is '313030').
func textTypedBranch(e Expression, depth int) bool {
	if depth > 16 {
		return false
	}
	switch x := e.(type) {
	case *StringLiteral:
		return !x.Hex
	case *FunctionCall:
		up := strings.ToUpper(x.Name)
		if textResultFunctions[up] {
			return true
		}
		args := x.Args
		switch up {
		case "IF":
			if len(args) != 3 {
				return false
			}
			args = args[1:]
		case "IFNULL", "COALESCE":
		case "NULLIF":
			if len(args) == 0 {
				return false
			}
			args = args[:1]
		default:
			return false
		}
		for _, a := range args {
			if textTypedBranch(a, depth+1) {
				return true
			}
		}
	case *CaseExpr:
		if x.Else != nil && textTypedBranch(x.Else, depth+1) {
			return true
		}
		for _, w := range x.Whens {
			if textTypedBranch(w.Result, depth+1) {
				return true
			}
		}
	}
	return false
}

// widestBranchScale is the largest DECIMAL scale of an IF or CASE's
// result branches, the decimals MySQL gives the expression as a whole
// (each row's value keeps its own branch's scale); 0 for other
// expressions or when a branch is neither DECIMAL, integer nor NULL.
func widestBranchScale(e Expression, ev Evaluator) int {
	var branches []Expression
	switch x := e.(type) {
	case *FunctionCall:
		if !strings.EqualFold(x.Name, "IF") || len(x.Args) != 3 {
			return 0
		}
		branches = x.Args[1:]
	case *CaseExpr:
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
	default:
		return 0
	}
	best := 0
	for _, b := range branches {
		if sc, ok := decimalScaleOf(b, ev); ok {
			best = max(best, sc)
			continue
		}
		switch b.(type) {
		case *NullLiteral, *BooleanLiteral:
			continue
		}
		if !integerOperand(b, ev) {
			return 0
		}
	}
	return best
}

// NumberResultExpr reports an expression whose value MySQL types as a
// number by its syntax alone: a number literal, TRUE/FALSE, arithmetic,
// a comparison or a function returning an integer or a DOUBLE (ORD,
// LENGTH, SQRT). A string function of one has the connection's
// collation: LOWER(ORD('a')) REGEXP 0x61 is 3995, as LOWER(5) is.
func NumberResultExpr(e Expression, ev Evaluator) bool {
	switch x := e.(type) {
	case *NumberLiteral:
		return x.Raw == "" || !strings.HasPrefix(strings.ToLower(x.Raw), "0x")
	case *BooleanLiteral:
		return true
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar, TokenSlash, TokenPercent,
			TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
			return true
		}
	case *FunctionCall:
		up := strings.ToUpper(x.Name)
		return integerFunctions[up] || doubleFunctions[up]
	}
	return false
}

// WidestBranchScale is widestBranchScale for the catalog: the DECIMAL
// scale of an IF or CASE as a whole.
func WidestBranchScale(e Expression, ev Evaluator) int {
	return widestBranchScale(e, ev)
}

// UnixTimestampScaler is implemented by evaluators that know the
// fractional digits MySQL gives UNIX_TIMESTAMP of a string constant (six
// for one naming no date-time).
type UnixTimestampScaler interface {
	UnixTimestampScale(text string) int
}
