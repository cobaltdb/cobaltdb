package query

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// ROUND of an approximate (DOUBLE) value rounds half to even, as MySQL's
// rint does: ROUND(2.5e0) is 2 and ROUND(0.125e0, 2) is 0.12, while an
// exact (DECIMAL or integer) value rounds half away from zero (ROUND(2.5)
// is 3). The engine holds DECIMAL values as float64, so the kind comes
// from the expression: a literal with an exponent, a FLOAT/DOUBLE/REAL
// column (ApproximateColumnEvaluator), or a function that returns DOUBLE.

// ApproximateColumnEvaluator is implemented by evaluators that know which
// columns are declared FLOAT, DOUBLE or REAL.
type ApproximateColumnEvaluator interface {
	ColumnIsApproximate(table, column string) bool
}

// doubleFunctions return DOUBLE whatever their arguments.
var doubleFunctions = map[string]bool{
	"SQRT": true, "POW": true, "POWER": true, "EXP": true, "LN": true, "LOG": true,
	"LOG2": true, "LOG10": true, "SIN": true, "COS": true, "TAN": true, "COT": true,
	"ASIN": true, "ACOS": true, "ATAN": true, "ATAN2": true, "RAND": true,
	"RADIANS": true, "DEGREES": true,
	// The statistical aggregates are DOUBLE in MySQL.
	"STD": true, "STDDEV": true, "STDDEV_POP": true, "STDDEV_SAMP": true,
	"VARIANCE": true, "VAR_POP": true, "VAR_SAMP": true,
	// Spatial measurements and coordinates (one-argument ST_X ...).
	"ST_X": true, "ST_Y": true, "ST_LATITUDE": true, "ST_LONGITUDE": true,
	"ST_DISTANCE": true, "ST_DISTANCE_SPHERE": true, "ST_LENGTH": true, "ST_AREA": true,
	"ST_LATFROMGEOHASH": true, "ST_LONGFROMGEOHASH": true,
	"ST_FRECHETDISTANCE": true, "ST_HAUSDORFFDISTANCE": true,
}

// approximateExpr reports whether e has an approximate (DOUBLE) value.
func approximateExpr(e Expression, ev Evaluator, depth int) bool {
	if depth > 32 {
		return false
	}
	if jsonOperandKind(e) != 0 {
		return true // a JSON value in a number context is a DOUBLE
	}
	switch x := e.(type) {
	case *NumberLiteral:
		if x.Source != nil {
			return approximateExpr(x.Source, ev, depth+1) // a substituted aggregate
		}
		return strings.ContainsAny(x.Raw, "eE") && !strings.ContainsAny(x.Raw, "xX")
	case *AliasExpr:
		return approximateExpr(x.Expr, ev, depth+1)
	case *CastExpr:
		return !x.Array && isDoubleCastType(x.TypeName) // CAST(2.5 AS DOUBLE)
	case *UnaryExpr:
		if x.Operator == TokenMinus && (hexLiteral(x.Expr) || TextTypedExpression(x.Expr) || characterColumn(x.Expr, ev) || temporalOperand(x.Expr, ev)) {
			return true // -(0x41), -CONCAT(d), -s and -d are DOUBLEs in MySQL
		}
		return approximateExpr(x.Expr, ev, depth+1)
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar, TokenSlash, TokenPercent:
			// A string operand is read as a DOUBLE ('1' + 1).
			// So is a string function's (LEFT('77', 1) + 0 is 7.0e0).
			return approximateExpr(x.Left, ev, depth+1) || approximateExpr(x.Right, ev, depth+1) ||
				TextTypedExpression(x.Left) || TextTypedExpression(x.Right) ||
				characterColumn(x.Left, ev) || characterColumn(x.Right, ev)
		}
	case *FunctionCall:
		name := strings.ToUpper(x.Name)
		if doubleFunctions[name] && !geometrySetter(name, len(x.Args)) || untypedAddTime(x) {
			return true // ADDTIME(0, 100) is a string, read as a DOUBLE
		}
		if name == "MOD" && len(x.Args) == 2 {
			// MOD is %: a DOUBLE or string argument makes it DOUBLE.
			return approximateExpr(&BinaryExpr{Left: x.Args[0], Operator: TokenPercent, Right: x.Args[1]}, ev, depth+1)
		}
		switch name {
		case "ABS", "CEIL", "CEILING", "FLOOR", "ROUND", "TRUNCATE":
			// These keep a DOUBLE argument's type, and read a string as
			// one: ROUND(ABS('2.5')) is 2, JSON_ARRAY(CEIL('1')) [1.0].
			// A hex literal is a string there too: ROUND(ROUND(0x41), -1)
			// is 60.
			return len(x.Args) > 0 && (approximateExpr(x.Args[0], ev, depth+1) ||
				TextTypedExpression(x.Args[0]) || characterColumn(x.Args[0], ev) || hexLiteral(x.Args[0]))
		case "SUM", "AVG", "MIN", "MAX", "NULLIF":
			// These keep a DOUBLE argument's type.
			return len(x.Args) > 0 && approximateExpr(x.Args[0], ev, depth+1)
		case "IF", "IIF", "COALESCE", "IFNULL", "GREATEST", "LEAST":
			// A DOUBLE branch makes the result DOUBLE: SUM(IF(c, d, f))
			// adds floats (4.7509999999999994, not the DECIMAL 4.751).
			args := x.Args
			if (name == "IF" || name == "IIF") && len(args) == 3 {
				args = args[1:]
			}
			if name != "GREATEST" && name != "LEAST" && stringTypedBranches(args, ev) {
				return true
			}
			if (name == "GREATEST" || name == "LEAST") && mixedTemporalExtreme(args, ev) {
				return true
			}
			for _, a := range args {
				if approximateExpr(a, ev, depth+1) {
					return true
				}
			}
		}
		return false
	case *CaseExpr:
		branches := make([]Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			if w != nil {
				branches = append(branches, w.Result)
			}
			if w != nil && approximateExpr(w.Result, ev, depth+1) {
				return true
			}
		}
		if stringTypedBranches(append(branches, x.Else), ev) {
			return true
		}
		return x.Else != nil && approximateExpr(x.Else, ev, depth+1)
	case *WindowExpr:
		name := strings.ToUpper(x.Function)
		if doubleFunctions[name] {
			return true
		}
		switch name {
		case "SUM", "AVG", "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "LAG", "LEAD":
			return len(x.Args) > 0 && approximateExpr(x.Args[0], ev, depth+1)
		}
		return false
	case *PlaceholderExpr:
		// A parameter bound to a float64 is a DOUBLE (the binary
		// protocol's MYSQL_TYPE_DOUBLE): INTERVAL ? DAY of 2.5 is 2 days.
		if ev == nil {
			return false
		}
		v, err := ev.EvalPlaceholder(x.Index)
		_, isFloat := v.(float64)
		return err == nil && isFloat
	case *Identifier:
		if ae, ok := ev.(ApproximateColumnEvaluator); ok {
			return ae.ColumnIsApproximate("", x.Name)
		}
	case *QualifiedIdentifier:
		if ae, ok := ev.(ApproximateColumnEvaluator); ok {
			return ae.ColumnIsApproximate(x.Table, x.Column)
		}
	}
	return false
}

// ApproximateExpr reports an expression MySQL types DOUBLE (an exponent
// literal, a FLOAT/DOUBLE column, a DOUBLE function, arithmetic with one).
func ApproximateExpr(e Expression, ev Evaluator) bool {
	return approximateExpr(e, ev, 0)
}

// CharacterColumnEvaluator reports a column holding character or binary
// strings (CHAR, VARCHAR, TEXT, ENUM, SET, BINARY, VARBINARY, BLOB): such
// a column in arithmetic is a DOUBLE in MySQL (s + 1 of '3.5' is 4.5e0;
// an ENUM's position plus 0.5 rounds half to even).
type CharacterColumnEvaluator interface {
	IsCharacterColumn(e Expression) bool
}

// characterColumn reports e, a column reference ev knows as a
// CharacterColumnEvaluator character column.
func characterColumn(e Expression, ev Evaluator) bool {
	switch e.(type) {
	case *Identifier, *QualifiedIdentifier:
	default:
		return false
	}
	cc, ok := ev.(CharacterColumnEvaluator)
	return ok && cc.IsCharacterColumn(e)
}

// textLiteral reports a string literal that is not a hex or bit-value
// literal (those are numbers in arithmetic).
// stringTypedBranches reports branches MySQL's IF, CASE, IFNULL and
// COALESCE aggregate to a string type: a hex or bit literal (VARBINARY),
// or a DATE/DATETIME/TIME value next to another kind (IF(1, 1, CURDATE())
// is VARCHAR), so the expression is a DOUBLE in a number context
// (IF(1, 2, 0x41) * 1.5 is 3, ROUND(IF(1, 2.5, CURDATE())) 2).
func stringTypedBranches(branches []Expression, ev Evaluator) bool {
	temporal, other := false, false
	se, _ := ev.(StaticTemporalEvaluator)
	for _, b := range branches {
		if b == nil {
			continue
		}
		if _, hex := IsHexLiteral(b); hex {
			return true
		}
		if _, null := b.(*NullLiteral); null {
			continue
		}
		if se != nil && se.StaticTemporalType(b) != "" {
			temporal = true
		} else {
			other = true
		}
	}
	return temporal && other
}

// stringTypedOperand reports an IF, CASE, IFNULL or COALESCE whose
// branches make it a string (stringTypedBranches): arithmetic over it is
// DOUBLE even when the chosen branch is an integer (IF(1, 1, CURDATE()) *
// 9223372036854775807 is 9.223372036854776e18).
func stringTypedOperand(e Expression, ev Evaluator) bool {
	switch x := e.(type) {
	case *AliasExpr:
		return stringTypedOperand(x.Expr, ev)
	case *FunctionCall:
		args := x.Args
		switch strings.ToUpper(x.Name) {
		case "IF", "IIF":
			if len(args) != 3 {
				return false
			}
			args = args[1:]
		case "IFNULL", "COALESCE":
		case "ADDTIME", "SUBTIME":
			return untypedAddTime(x) // ADDTIME(0, 100) is a string: 9223372036854775807 * it is a DOUBLE
		default:
			return false
		}
		return stringTypedBranches(args, ev)
	case *CaseExpr:
		branches := make([]Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			if w != nil {
				branches = append(branches, w.Result)
			}
		}
		return stringTypedBranches(append(branches, x.Else), ev)
	}
	return false
}

// roundApproximate answers ROUND(x[, d]) for an approximate x, reporting
// false when x is not one (the engine's ROUND then rounds half away from
// zero).
// roundTemporalDouble is ROUND of a temporal argument already read as
// its number: MySQL rounds it as a DOUBLE.
func roundTemporalDouble(exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	var f float64
	switch v := args[0].(type) {
	case float64:
		f = v
	case Decimal:
		p, err := strconv.ParseFloat(string(v), 64)
		if err != nil {
			return nil, false
		}
		f = p
	default:
		return nil, false
	}
	doubles := append([]Expression{&CastExpr{Expr: exprs[0], TypeName: "DOUBLE"}}, exprs[1:]...)
	vals := append([]interface{}{f}, args[1:]...)
	return roundApproximate("ROUND", doubles, vals, ev)
}

func roundApproximate(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	if !strings.EqualFold(name, "ROUND") || len(args) == 0 || len(args) > 2 || len(exprs) != len(args) {
		return nil, false
	}
	var f float64
	if str, ok := stringArgument(args[0]); ok {
		// A string is a DOUBLE in a number context: ROUND('2.5') is 2.
		f = leadingDouble(str)
		goto rounding
	}
	if h, hex := IsHexLiteral(exprs[0]); hex && len(args) == 2 {
		// A hex literal is a string to ROUND, so a DOUBLE: ROUND(0x41, -1)
		// is 60, half to even.
		if d, ok := args[1].(int64); ok && d < 0 {
			switch n := h.HexNumber().(type) {
			case int64:
				f = float64(n)
			case float64:
				f = n
			}
			goto rounding
		}
	}
	if !approximateExpr(exprs[0], ev, 0) {
		return nil, false
	}
	switch v := args[0].(type) {
	case nil:
		return nil, true
	case float64:
		f = v
	case int64:
		if d, ok := args[len(args)-1].(int64); len(args) < 2 || !ok || d >= 0 {
			return v, true
		}
		f = float64(v) // ROUND(ABS(0x41), -1) is 60, half to even
	default:
		return nil, false
	}
rounding:
	d := int64(0)
	if len(args) == 2 {
		switch v := args[1].(type) {
		case nil:
			return nil, true
		case int64:
			d = v
		case float64:
			d = int64(v)
		default:
			return nil, false
		}
	}
	if d < -308 && !math.IsInf(f, 0) && !math.IsNaN(f) {
		return float64(0), true // every digit rounded away (ROUND(1e0, -309) is 0)
	}
	if math.IsInf(f, 0) || math.IsNaN(f) || d > 308 {
		return f, true
	}
	pow := math.Pow(10, math.Abs(float64(d)))
	var r float64
	if d >= 0 {
		scaled := f * pow
		if math.IsInf(scaled, 0) {
			return f, true // too many digits to round: the value itself
		}
		r = math.RoundToEven(scaled) / pow
	} else {
		r = math.RoundToEven(f/pow) * pow
	}
	return r, true // -0 stays -0, as MySQL prints ROUND(-0.5e0)
}

// stringArgument returns v's text when v is a SQL string value.
func stringArgument(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case fmt.Stringer:
		if _, isJSON := v.(JSONText); isJSON {
			return "", false
		}
		return x.String(), true
	}
	return "", false
}

// ParseDouble is strconv.ParseFloat as MySQL reads a double from text: a
// value past the range is the largest double of its sign ('1e400' + 0 is
// 1.7976931348623157e308; it failed as non-numeric) and one below it 0.
func ParseDouble(s string) (float64, error) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil && errors.Is(err, strconv.ErrRange) {
		if math.IsInf(f, 0) {
			return math.Copysign(math.MaxFloat64, f), nil
		}
		return f, nil
	}
	return f, err
}

var leadingDoubleRe = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?`)

// leadingDouble is the number at the start of s (0 when there is none),
// as MySQL reads a string in a number context.
func leadingDouble(s string) float64 {
	f, err := ParseDouble(leadingDoubleRe.FindString(strings.TrimLeft(s, " \t\n\r")))
	if err != nil {
		return 0
	}
	return f
}

// approximateArithmetic computes + - * as DOUBLE arithmetic when an
// operand is approximate (an exponent literal, a FLOAT/DOUBLE column, a
// DOUBLE function): the engine rounds float results to the operands'
// decimals to keep DECIMAL values exact, which made 0.1e0 + 0.2e0 0.3 and
// 0.1e0 + 0.2e0 = 0.3e0 true (MySQL: 0.30000000000000004, false). ok is
// false for other operands.
func approximateArithmetic(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool, error) {
	stringTyped := false
	_, ld := left.(Decimal)
	_, rd := right.(Decimal)
	decimalOperand := ld || rd
	switch e.Operator {
	case TokenPlus, TokenMinus, TokenStar, TokenPercent:
		stringTyped = stringTypedOperand(e.Left, ev) || stringTypedOperand(e.Right, ev)
	case TokenSlash:
		// Only an IF or CASE typed as a string by its branches, or an
		// exact Decimal value next to a DOUBLE (1e0 / d is a DOUBLE, it
		// was DECIMAL division's four digits): other quotients are the
		// evaluator's (DECIMAL division).
		if stringTyped = stringTypedOperand(e.Left, ev) || stringTypedOperand(e.Right, ev); !stringTyped && !decimalOperand {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	l, lok := plainFloat(left)
	r, rok := plainFloat(right)
	if !lok || !rok || ((e.Operator == TokenPercent || e.Operator == TokenSlash) && r == 0) {
		return nil, false, nil // a zero divisor is the evaluator's (NULL or 1365)
	}
	_, lf := left.(float64)
	_, rf := right.(float64)
	jsonOperand := jsonOperandKind(e.Left) != 0 || jsonOperandKind(e.Right) != 0
	if !lf && !rf && !jsonOperand && !stringTyped && !decimalOperand {
		return nil, false, nil // integers: exact either way
	}
	if !approximateExpr(e.Left, ev, 0) && !approximateExpr(e.Right, ev, 0) {
		return nil, false, nil
	}
	var v float64
	switch e.Operator {
	case TokenPlus:
		v = l + r
	case TokenMinus:
		v = l - r
	case TokenPercent:
		// fmod, as MySQL's DOUBLE %: 3.14159 % 1e0 is 0.14158999999999988
		// (the DECIMAL remainder 0.14159 was taken).
		return math.Mod(l, r), true, nil
	case TokenSlash:
		v = l / r
	default:
		v = l * r
	}
	if math.IsInf(v, 0) || math.IsNaN(v) {
		// MySQL's 1690 names the operation: '(1e308 * 10)'.
		sym := map[TokenType]string{TokenPlus: "+", TokenMinus: "-", TokenSlash: "/"}[e.Operator]
		if sym == "" {
			sym = "*"
		}
		neg := func(f float64) string {
			t := MySQLDoubleText(f)
			if strings.HasPrefix(t, "-") {
				return "-(" + t[1:] + ")"
			}
			return t
		}
		return nil, true, fmt.Errorf("DOUBLE value is out of range in '(%s %s %s)'", neg(l), sym, neg(r))
	}
	return v, true, nil
}

// temporalOperand reports a DATE/DATETIME/TIME column or a temporal
// expression MySQL types DATE or DATETIME (CURDATE(), DATE(d)).
func temporalOperand(e Expression, ev Evaluator) bool {
	if tf, ok := ev.(TemporalFracEvaluator); ok {
		if _, ok := tf.TemporalColumnFrac(e); ok {
			return true
		}
	}
	if st, ok := ev.(StaticTemporalEvaluator); ok && !isColumnRef(e) {
		return st.StaticTemporalType(e) != ""
	}
	return false
}

// plainFloat is v as a float64 when it is an int64 or float64.
func plainFloat(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int64:
		return float64(x), true
	case uint64:
		// A BIGINT UNSIGNED value next to a DOUBLE: DOUBLE arithmetic
		// (1e3 - 18446744073709551615 is -1.8446744073709552e19).
		return float64(x), true
	case Decimal:
		// An exact DECIMAL next to a DOUBLE: the result is a DOUBLE
		// (1e300 + DECIMAL 12345678901234.123456 is 1e300).
		return x.Float64(), true
	}
	return 0, false
}

// hexLiteral reports a hex or bit literal (0x41, b'1'): a binary string
// that functions reading a number take as a DOUBLE.
func hexLiteral(e Expression) bool {
	sl, ok := e.(*StringLiteral)
	return ok && sl.Hex
}

// geometrySetter reports the two-argument ST_X, ST_Y, ST_LATITUDE and
// ST_LONGITUDE, which set the coordinate and return the geometry.
func geometrySetter(name string, args int) bool {
	switch name {
	case "ST_X", "ST_Y", "ST_LATITUDE", "ST_LONGITUDE":
		return args == 2
	}
	return false
}
