package query

import (
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
)

// MySQL computes a DECIMAL division with whole words of nine digits and
// truncates (do_div_mod; see json_decimal_exact.go): 1/3 holds
// 0.333333333, shown as 0.3333 at the result's scale but read as is by
// what uses it, so 1/3*3 = 1 is false, FLOOR(1/3*3) is 0 and
// CAST(1/3 AS DECIMAL(20,10)) is 0.3333333330. A float64 quotient made
// all of those 1 and 0.3333333333.

// decimalQuotient is the quotient MySQL's decimal library gives for the
// division e of left by right, when both operands are exact (integers or
// DECIMAL-typed); ok is false otherwise, and for a zero divisor.
func decimalQuotient(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool) {
	fa, ok := internalDecimalFrac(e.Left, ev, 0)
	if !ok {
		return nil, false
	}
	fb, ok := internalDecimalFrac(e.Right, ev, 0)
	if !ok {
		return nil, false
	}
	frac := divisionFrac(fa, fb)
	if q, ok := fastDecimalQuotient(left, right, fa, fb, frac); ok {
		return q, true
	}
	a, ok := exactOperandRat(left, fa)
	if !ok {
		return nil, false
	}
	b, ok := exactOperandRat(right, fb)
	if !ok || b.Sign() == 0 {
		return nil, false
	}
	return ExactFraction(truncateRat(new(big.Rat).Quo(a, b), frac)), true
}

// DecimalAverage is MySQL's AVG of a DECIMAL sum with frac fraction
// digits: sum / count computed as do_div_mod does (divisionFrac(frac, 0)
// digits, truncated), so AVG over DECIMAL(20,5) values shows its ninth
// digit truncated and AVG over DECIMAL(20,6) values keeps eighteen.
func DecimalAverage(sum *big.Rat, count int64, frac int) interface{} {
	q := new(big.Rat).Quo(sum, new(big.Rat).SetInt64(count))
	return ExactFraction(truncateRat(q, divisionFrac(frac, 0)))
}

// divPrecisionIncrement gives the statement's div_precision_increment
// (the catalog binds it per statement; MySQL's default 4 otherwise).
var divPrecisionIncrement = func() int { return 4 }

// SetDivPrecisionIncrementSource sets where DivPrecisionIncrement reads
// the statement's div_precision_increment (the catalog's binding).
func SetDivPrecisionIncrementSource(f func() int) { divPrecisionIncrement = f }

// DivPrecisionIncrement is the statement's div_precision_increment: the
// digits a division and AVG add to their scale.
func DivPrecisionIncrement() int { return divPrecisionIncrement() }

// divisionFrac is the number of fraction digits do_div_mod keeps for
// operands with fa and fb fraction digits.
func divisionFrac(fa, fb int) int {
	f1, f2 := roundUpWords(fa)*9, roundUpWords(fb)*9
	incr := max(0, DivPrecisionIncrement()-(f1-fa)-(f2-fb))
	return roundUpWords(f1+f2+incr) * 9
}

// internalDecimalFrac is the number of fraction digits MySQL's decimal
// value of e holds: the scale of its type, except that a division keeps
// divisionFrac digits (more than the scale it is shown with).
func internalDecimalFrac(e Expression, ev Evaluator, depth int) (int, bool) {
	if depth > maxExactDecimalDepth {
		return 0, false
	}
	switch x := e.(type) {
	case *AliasExpr:
		return internalDecimalFrac(x.Expr, ev, depth+1)
	case *UnaryExpr:
		if x.Operator == TokenMinus {
			return internalDecimalFrac(x.Expr, ev, depth+1)
		}
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar, TokenSlash:
			fa, ok := internalDecimalFrac(x.Left, ev, depth+1)
			if !ok {
				return 0, false
			}
			fb, ok := internalDecimalFrac(x.Right, ev, depth+1)
			if !ok {
				return 0, false
			}
			switch x.Operator {
			case TokenPlus, TokenMinus:
				return max(fa, fb), true
			case TokenStar:
				return fa + fb, true
			}
			return divisionFrac(fa, fb), true
		}
	case *FunctionCall:
		// ABS and the functions returning one of their arguments pass
		// its decimal value on as it is (1/ABS(1/3) divides by
		// 0.333333333, not by the shown 0.3333).
		switch strings.ToUpper(x.Name) {
		case "ABS":
			if len(x.Args) == 1 {
				if f, ok := internalDecimalFrac(x.Args[0], ev, depth+1); ok {
					return f, true
				}
			}
		case "IFNULL", "COALESCE", "GREATEST", "LEAST", "NULLIF":
			args := x.Args
			if strings.EqualFold(x.Name, "NULLIF") && len(args) > 0 {
				args = args[:1]
			}
			if f, ok := maxInternalFrac(args, ev, depth); ok {
				return f, true
			}
		case "IF":
			if len(x.Args) == 3 {
				if f, ok := maxInternalFrac(x.Args[1:], ev, depth); ok {
					return f, true
				}
			}
		}
	case *CaseExpr:
		branches := make([]Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
		if f, ok := maxInternalFrac(branches, ev, depth); ok {
			return f, true
		}
	case *SubqueryExpr:
		if x.Query != nil && len(x.Query.Columns) == 1 && x.Query.From == nil {
			if f, ok := internalDecimalFrac(x.Query.Columns[0], ev, depth+1); ok {
				return f, true
			}
		}
	}
	if s, ok := decimalScaleOf(e, ev); ok {
		return s, true
	}
	if isIntegerLiteral(e) || integerOperand(e, ev) {
		return 0, true
	}
	if tf, ok := ev.(TemporalFracEvaluator); ok {
		// A DATE/DATETIME/TIME column is its number, a DECIMAL of its
		// fractional digits: d / 3 is exact, and 1 / d is 0.000000000.
		if f, ok := tf.TemporalColumnFrac(e); ok {
			return f, true
		}
	}
	return 0, false
}

// TemporalFracEvaluator reports the fractional digits of a DATE,
// DATETIME, TIMESTAMP or TIME column reference, whose number MySQL reads
// as a DECIMAL of that scale in arithmetic.
type TemporalFracEvaluator interface {
	TemporalColumnFrac(e Expression) (int, bool)
}

// maxInternalFrac is the most internal fraction digits of the values a
// function may return (NULL literals aside). MySQL uses the digits of
// the value returned, known per row only; the most digits keep every
// returned value whole (IFNULL(a / b, 0) divides by a / b's digits).
func maxInternalFrac(args []Expression, ev Evaluator, depth int) (int, bool) {
	frac, found := 0, false
	for _, a := range args {
		if _, isNull := a.(*NullLiteral); isNull {
			continue
		}
		f, ok := internalDecimalFrac(a, ev, depth+1)
		if !ok {
			return 0, false
		}
		frac, found = max(frac, f), true
	}
	return frac, found
}

// exactOperandRat is an operand value as an exact number with frac
// fraction digits.
func exactOperandRat(v interface{}, frac int) (*big.Rat, bool) {
	switch n := v.(type) {
	case int64:
		return new(big.Rat).SetInt64(n), true
	case int:
		return new(big.Rat).SetInt64(int64(n)), true
	case uint64:
		return new(big.Rat).SetUint64(n), true
	case Decimal:
		return n.Rat(), true
	case float64:
		// The decimal the float stands for: its shortest text, rounded
		// to frac digits. Printing it at frac digits wrote its binary
		// noise (-75217488.8 at 12 is -75217488.799999997020).
		if math.IsInf(n, 0) || math.IsNaN(n) {
			return nil, false
		}
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(n, 'f', -1, 64))
		if !ok {
			return nil, false
		}
		return RoundRat(r, frac), true
	}
	return nil, false
}

// capDecimalRoundDigits limits the digits ROUND(x, d) and TRUNCATE(x, d)
// keep of a DECIMAL x to its scale, as MySQL does: the result has that
// scale, so TRUNCATE(2/3, 8) is 0.6666 (x holds 0.666666666), not the
// 0.66666666 shown rounded as 0.6667, and TRUNCATE(1.255, 5) is 1.255
// (truncating the float at 5 digits gave 1.25499).
func capDecimalRoundDigits(name string, exprs []Expression, args []interface{}, ev Evaluator) {
	if len(args) != 2 || len(exprs) != 2 || (!strings.EqualFold(name, "ROUND") && !strings.EqualFold(name, "TRUNCATE")) {
		return
	}
	d, ok := args[1].(int64)
	if !ok {
		return
	}
	scale, ok := decimalScaleOf(exprs[0], ev)
	if !ok || d <= int64(scale) {
		return
	}
	args[1] = int64(scale)
}

// truncateDecimalFloat answers TRUNCATE(x, d) of a DECIMAL x held as a
// float64 exactly, on its shortest text: math.Trunc(x * 10^d) cut
// TRUNCATE(4.35, 2) to 4.34 (435 is 434.99999999999994 in floats). A
// DOUBLE x keeps the float method, as MySQL's my_double_round does
// (TRUNCATE(4.35e0, 2) is 4.34 there too).
func truncateDecimalFloat(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	if len(args) != 2 || len(exprs) != 2 || (!strings.EqualFold(name, "TRUNCATE") && !strings.EqualFold(name, "TRUNC")) {
		return nil, false
	}
	f, isFloat := args[0].(float64)
	if !isFloat || math.IsInf(f, 0) || math.IsNaN(f) || approximateExpr(exprs[0], ev, 0) {
		return nil, false
	}
	var d int64
	switch n := args[1].(type) {
	case int64:
		d = n
	case float64:
		d = int64(n)
	default:
		return nil, false
	}
	if d < -30 || d > 30 {
		return nil, false
	}
	r, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'f', -1, 64))
	if !ok {
		return nil, false
	}
	if d >= 0 {
		r = truncateRat(r, int(d))
	} else {
		p := new(big.Int).Exp(big.NewInt(10), big.NewInt(-d), nil)
		n := new(big.Int).Quo(new(big.Int).Quo(r.Num(), r.Denom()), p)
		r = new(big.Rat).SetInt(n.Mul(n, p))
	}
	out, _ := r.Float64()
	return out, true
}

// fastDecimalQuotient is decimalQuotient in 128-bit integers for the
// common case (operands with at most 15 digits, a quotient of at most 15
// significant digits); ok is false when it does not apply. The big.Rat
// path tripled the cost of SUM(price / qty) scans.
func fastDecimalQuotient(left, right interface{}, fa, fb, frac int) (interface{}, bool) {
	if frac > 18 {
		return nil, false
	}
	a, ok := scaledOperand(left, fa)
	if !ok {
		return nil, false
	}
	b, ok := scaledOperand(right, fb)
	if !ok || b == 0 {
		return nil, false
	}
	// a/10^fa / (b/10^fb) to frac digits: a * 10^(frac-fa+fb) / b.
	k := frac - fa + fb
	if k < 0 || k > 19 {
		return nil, false
	}
	neg := (a < 0) != (b < 0)
	ua, ub := absUint(a), absUint(b)
	hi, lo := bits.Mul64(ua, pow10Uint[k])
	if hi >= ub {
		return nil, false
	}
	q, _ := bits.Div64(hi, lo, ub) // truncated, as do_div_mod
	if q >= 1e15 {
		return nil, false // past 15 significant digits: a Decimal
	}
	f := float64(q) / math.Pow10(frac) // both exact: one correct rounding
	if neg && q != 0 {
		f = -f
	}
	return f, true
}

// scaledOperand is v times 10^frac as an integer, when exact.
func scaledOperand(v interface{}, frac int) (int64, bool) {
	if frac > 15 {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		p := int64(pow10Uint[frac]) // #nosec G115 -- at most 10^15
		if n > -1e15/p && n < 1e15/p {
			return n * p, true
		}
	case int:
		return scaledOperand(int64(n), frac)
	case float64:
		x := n * math.Pow10(frac)
		if math.Abs(x) < 1<<53 {
			r := math.Round(x)
			// n must be the float nearest an exact frac-digit decimal.
			if r/math.Pow10(frac) == n {
				return int64(r), true
			}
		}
	}
	return 0, false
}

func absUint(n int64) uint64 {
	if n < 0 {
		return uint64(-n) // #nosec G115 -- |n| < 2^53 here
	}
	return uint64(n) // #nosec G115 -- non-negative
}

var pow10Uint = [20]uint64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19}

// decimalIntegerOverflow computes integer + - * exactly when the result
// overflows BIGINT and an operand is DECIMAL-typed (a DECIMAL column or
// CAST AS DECIMAL), as MySQL does in DECIMAL arithmetic: a DECIMAL(30,0)
// value held as an int64 times 21 failed with 1690. ok is false for
// other operands and for results that fit.
func decimalIntegerOverflow(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool) {
	switch e.Operator {
	case TokenPlus, TokenMinus, TokenStar:
	default:
		return nil, false
	}
	a, aok := left.(int64)
	b, bok := right.(int64)
	if !aok || !bok {
		return nil, false
	}
	x, y := big.NewInt(a), big.NewInt(b)
	r := new(big.Int)
	switch e.Operator {
	case TokenPlus:
		r.Add(x, y)
	case TokenMinus:
		r.Sub(x, y)
	default:
		r.Mul(x, y)
	}
	if r.IsInt64() {
		return nil, false
	}
	// Typed last: decimalScaleOf walks the operands, and every level of a
	// long + chain asked it before.
	_, ldec := decimalScaleOf(e.Left, ev)
	_, rdec := decimalScaleOf(e.Right, ev)
	if !ldec && !rdec {
		return nil, false
	}
	return Decimal(r.String()), true
}

// scaledDecimal is v as an integer count of 10^-d units, when v is an
// int64 or a float64 standing for a decimal of at most 15 decimals and
// the count stays below 2^53.
func scaledDecimal(v interface{}) (int64, int, bool) {
	switch x := v.(type) {
	case int64:
		if x > -(1<<53) && x < 1<<53 {
			return x, 0, true
		}
	case float64:
		if math.IsInf(x, 0) || math.IsNaN(x) {
			return 0, 0, false
		}
		for d := 0; d <= 15; d++ {
			p := pow10Float[d]
			scaled := x * p
			if math.Abs(scaled) >= 1<<53 {
				return 0, 0, false
			}
			r := math.Round(scaled)
			if r/p == x {
				return int64(r), d, true
			}
		}
	}
	return 0, 0, false
}

var pow10Float = func() [23]float64 {
	var t [23]float64
	for i := range t {
		t[i] = math.Pow10(i)
	}
	return t
}()

// fastDecimalArithmetic is decimalArithmeticExact's + - * for operands of
// at most 15 digits whose exact result has at most 15 digits, in scaled
// integers: the big.Rat path cost a third more on SUM(price * 2) scans.
// The result is the float nearest the exact decimal, as there.
func fastDecimalArithmetic(op TokenType, left, right interface{}) (float64, bool) {
	a, da, ok := scaledDecimal(left)
	if !ok {
		return 0, false
	}
	b, db, ok := scaledDecimal(right)
	if !ok {
		return 0, false
	}
	var res int64
	scale := da
	switch op {
	case TokenPlus, TokenMinus:
		if db > scale {
			scale = db
		}
		if scale > 15 {
			return 0, false
		}
		a2, b2 := a, b
		for i := da; i < scale; i++ {
			a2 *= 10
		}
		for i := db; i < scale; i++ {
			b2 *= 10
		}
		if a2 <= -(1<<53) || a2 >= 1<<53 || b2 <= -(1<<53) || b2 >= 1<<53 {
			return 0, false
		}
		if op == TokenPlus {
			res = a2 + b2
		} else {
			res = a2 - b2
		}
	case TokenStar:
		scale = da + db
		if scale > 22 {
			return 0, false
		}
		hi, lo := bits.Mul64(absUint(a), absUint(b))
		if hi != 0 || lo >= 1e15 {
			return 0, false
		}
		res = int64(lo) // #nosec G115 -- below 1e15
		if (a < 0) != (b < 0) {
			res = -res
		}
	default:
		return 0, false
	}
	if res <= -1e15 || res >= 1e15 {
		return 0, false // past 15 digits: the exact path decides
	}
	return float64(res) / pow10Float[scale], true // both exact: one rounding
}

// mulBoundedOperands returns a and b as MySQL's decimal_mul reads them:
// the product has room for nine nine-digit words, and when the operands'
// integer words (from their digits) and fraction words (from their
// declared scales: a column's, a literal's digits) need more, decimal_mul
// drops whole low fraction words, half of the excess from the operand
// with fewer fraction words and the rest from the other, so their digits
// never reach the product (d * 1234567890.000000000000000001 of a
// DECIMAL(65,30) d of 35 integer digits loses the literal's 1e-18).
func mulBoundedOperands(ev Evaluator, e *BinaryExpr, a, b *big.Rat) (*big.Rat, *big.Rat) {
	const words, digits = 9, 9
	roundUp := func(n int) int { return (n + digits - 1) / digits }
	intDigits := func(r *big.Rat) int {
		q := new(big.Int).Quo(new(big.Int).Abs(r.Num()), r.Denom())
		if q.Sign() == 0 {
			return 0
		}
		return len(q.String())
	}
	fracDigits := func(r *big.Rat, x Expression) int {
		n := ratFracDigits(r)
		s, ok := internalDecimalFrac(x, ev, 0)
		if !ok {
			s, ok = decimalScaleOf(x, ev)
		}
		if b, isBin := x.(*BinaryExpr); isBin && b.Operator == TokenStar {
			s = min(s, 31) // decimal_mul's NOT_FIXED_DEC: d * d holds 31 decimals
		}
		if ok && s > n {
			n = s
		}
		return n
	}
	frac1, frac2 := roundUp(fracDigits(a, e.Left)), roundUp(fracDigits(b, e.Right))
	intg0 := roundUp(intDigits(a) + intDigits(b))
	frac0 := frac1 + frac2
	if intg0+frac0 <= words || intg0 > words {
		return a, b // fits, or an integer overflow MySQL reports otherwise
	}
	j := frac0 - (words - intg0)
	i := j / 2
	if frac1 <= frac2 {
		frac1 -= i
		frac2 -= j - i
	} else {
		frac2 -= i
		frac1 -= j - i
	}
	return truncateToWords(a, frac1*digits), truncateToWords(b, frac2*digits)
}

// truncateToWords truncates r toward zero to frac decimals; a negative
// frac drops integer digits (a multiple of 10^-frac).
func truncateToWords(r *big.Rat, frac int) *big.Rat {
	if frac >= 0 {
		if ratFracDigits(r) <= frac {
			return r
		}
		return truncateRat(r, frac)
	}
	unit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-frac)), nil)
	q := new(big.Int).Quo(r.Num(), r.Denom())
	q.Quo(q, unit)
	return new(big.Rat).SetInt(q.Mul(q, unit))
}

// ratFracDigits is the number of decimals of r, a terminating decimal.
func ratFracDigits(r *big.Rat) int {
	if r.IsInt() {
		return 0
	}
	d := string(DecimalFromRat(r))
	if i := strings.IndexByte(d, '.'); i >= 0 {
		return len(d) - i - 1
	}
	return 0
}

// decimalArithmeticExact computes + - * % of DECIMAL-typed operands (and
// integers next to one) exactly when an operand or the result is past
// 2^53, where a float64 drops digits: 2.5 * 9007199254740993 is
// 22517998136852482.5, a BIGINT column minus a DECIMAL(10,2) one keeps
// its cents and 9223372036854775807 % 2.5 is 2.0 (0.5 through float64),
// as in MySQL.
// The result has MySQL's scale (the larger for + - %, the sum for *).
// Smaller results keep the float path, which rounds them to the scale.
func decimalArithmeticExact(ev Evaluator, e *BinaryExpr, left, right interface{}) (interface{}, bool) {
	switch e.Operator {
	case TokenPlus, TokenMinus, TokenStar, TokenPercent:
	default:
		return nil, false
	}
	if left == nil || right == nil {
		return nil, false
	}
	fractional := func(v interface{}) bool {
		switch v.(type) {
		case float64, Decimal:
			return true
		}
		return false
	}
	if !fractional(left) && !fractional(right) {
		return nil, false // integers: exact already, or BIGINT UNSIGNED's 1690
	}
	if isTextValue(left) || isTextValue(right) {
		// A text operand makes the arithmetic DOUBLE in MySQL: b + '0.0001'
		// of a 17-digit DECIMAL is a double, not an exact DECIMAL.
		return nil, false
	}
	scale, ok := decimalScaleOf(e, ev)
	if !ok {
		return nil, false
	}
	if f, ok := fastDecimalArithmetic(e.Operator, left, right); ok {
		return f, true
	}
	toRat := func(v interface{}) (*big.Rat, bool) {
		switch x := v.(type) {
		case int64:
			return new(big.Rat).SetInt64(x), true
		case uint64:
			return new(big.Rat).SetInt(new(big.Int).SetUint64(x)), true
		case float64:
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return nil, false
			}
			// A DECIMAL value held as a float64 has at most 15 digits:
			// its shortest text is the decimal it stands for.
			return new(big.Rat).SetString(strconv.FormatFloat(x, 'f', -1, 64))
		case Decimal:
			return x.Rat(), true
		}
		return nil, false
	}
	a, aok := toRat(left)
	b, bok := toRat(right)
	if !aok || !bok {
		return nil, false
	}
	// The operands' own decimals: a quotient keeps more than its shown
	// scale (1/3 is 0.333333333, shown 0.3333), and 1/3*3 must stay
	// 0.999999999, not round to the product's shown scale.
	da, db := ratFracDigits(a), ratFracDigits(b)
	need := da
	if e.Operator == TokenStar {
		need = da + db
	} else if db > need {
		need = db
	}
	if need > scale {
		scale = need
	}
	r := new(big.Rat)
	switch e.Operator {
	case TokenPlus:
		r.Add(a, b)
	case TokenMinus:
		r.Sub(a, b)
	case TokenPercent:
		if b.Sign() == 0 {
			return nil, false // division by zero is reported by the caller
		}
		// The remainder has the dividend's sign: a - trunc(a/b)*b.
		q := new(big.Rat).Quo(a, b)
		trunc := new(big.Rat).SetInt(new(big.Int).Quo(q.Num(), q.Denom()))
		r.Sub(a, trunc.Mul(trunc, b))
	default:
		ta, tb := mulBoundedOperands(ev, e, a, b)
		r.Mul(ta, tb)
	}
	limit := new(big.Rat).SetInt64(1 << 53)
	big53 := func(x *big.Rat) bool { return new(big.Rat).Abs(x).Cmp(limit) >= 0 }
	var text string
	if scale > 30 {
		// decimal_mul marks a product's fraction as at most 31 digits,
		// and what reads it next takes the whole nine-digit words those
		// cover: the product is kept truncated at 36 decimals (rounding
		// it at 30 drifted from the 25th decimal in chained products).
		text = formatExactDecimal(truncateRat(r, 36), 36)
	} else {
		text = r.FloatString(scale)
	}
	if !big53(r) && !big53(a) && !big53(b) {
		// A result a float64 carries is returned as the float nearest
		// the exact value: float arithmetic rounded each step
		// (-1.916666666667 - -12815.55 came out ...331 for ...333).
		// Others (100000.1 - 0.000000000001 is 100000.099999999999 at
		// DECIMAL(32,12)) stay exact Decimals.
		// Up to maxFloatDigits significant digits, as ExactNumber keeps
		// floats (sums of 17-digit floats lost their last digits).
		if n, ok := SignificantDigits(text); ok && n <= maxFloatDigits {
			if f, err := strconv.ParseFloat(text, 64); err == nil {
				return f, true
			}
		}
	}
	return Decimal(text), true
}
