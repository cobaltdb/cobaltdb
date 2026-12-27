package query

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strings"
)

// MySQL embeds a DECIMAL division in JSON with the digits its decimal
// library computed, not rounded to the result's scale: JSON_ARRAY(1/3) is
// [0.333333333] while SELECT 1/3 is 0.3333. The quotient keeps whole
// words of nine digits (do_div_mod): with operand scales fa and fb rounded
// up to words F1 and F2, the fraction has
// 9*ROUND_UP(F1 + F2 + max(0, 4 - (F1-fa) - (F2-fb))) digits, truncated,
// and arithmetic over it is exact (JSON_ARRAY(2/3*3) is [1.999999998]).
// A float64 cannot hold 18 such digits, so expressions with a division
// are evaluated again over exact decimals here.

// jsonExactDecimal is the JSON number MySQL writes for e, a DECIMAL-typed
// expression containing a division; ok is false for any other shape.
func jsonExactDecimal(e Expression, ev Evaluator) (JSONText, bool) {
	if !hasDecimalDivision(e) {
		return "", false
	}
	r, scale, ok := exactDecimal(e, ev, 0)
	if !ok {
		return "", false
	}
	return JSONText(formatExactDecimal(r, scale)), true
}

// hasDecimalDivision reports whether e has a / outside function calls
// other than ROUND/TRUNCATE.
func hasDecimalDivision(e Expression) bool {
	switch x := e.(type) {
	case *BinaryExpr:
		if x.Operator == TokenSlash {
			return true
		}
		return hasDecimalDivision(x.Left) || hasDecimalDivision(x.Right)
	case *UnaryExpr:
		return hasDecimalDivision(x.Expr)
	case *AliasExpr:
		return hasDecimalDivision(x.Expr)
	}
	return false
}

const maxExactDecimalDepth = 64

// exactDecimal evaluates e over exact decimals: its value and its scale.
func exactDecimal(e Expression, ev Evaluator, depth int) (*big.Rat, int, bool) {
	if depth > maxExactDecimalDepth {
		return nil, 0, false
	}
	switch x := e.(type) {
	case *AliasExpr:
		return exactDecimal(x.Expr, ev, depth+1)
	case *NumberLiteral:
		if x.Source != nil {
			// An aggregate's result substituted into its expression: the
			// value is the literal's, the type the aggregate's.
			if scale, ok := decimalScaleOf(x.Source, ev); ok {
				text := x.Raw
				if text == "" {
					text = FloatAtScale(x.Value, scale)
				}
				r, ok := new(big.Rat).SetString(text)
				return r, scale, ok
			}
			if x.Value == float64(int64(x.Value)) && (isIntegerLiteral(x) || integerOperand(x.Source, ev)) {
				return new(big.Rat).SetInt64(int64(x.Value)), 0, true
			}
			return nil, 0, false
		}
		raw := x.Raw
		if raw == "" || strings.ContainsAny(raw, "eExX") {
			return nil, 0, false
		}
		r, ok := new(big.Rat).SetString(raw)
		if !ok {
			return nil, 0, false
		}
		scale := 0
		if dot := strings.IndexByte(raw, '.'); dot >= 0 {
			scale = len(raw) - dot - 1
		}
		return r, scale, true
	case *UnaryExpr:
		if x.Operator != TokenMinus {
			return nil, 0, false
		}
		r, scale, ok := exactDecimal(x.Expr, ev, depth+1)
		if !ok {
			return nil, 0, false
		}
		return new(big.Rat).Neg(r), scale, true
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar, TokenSlash:
		default:
			return nil, 0, false
		}
		a, fa, ok := exactDecimal(x.Left, ev, depth+1)
		if !ok {
			return nil, 0, false
		}
		b, fb, ok := exactDecimal(x.Right, ev, depth+1)
		if !ok {
			return nil, 0, false
		}
		switch x.Operator {
		case TokenPlus:
			return new(big.Rat).Add(a, b), max(fa, fb), true
		case TokenMinus:
			return new(big.Rat).Sub(a, b), max(fa, fb), true
		case TokenStar:
			return new(big.Rat).Mul(a, b), fa + fb, true
		}
		if b.Sign() == 0 {
			return nil, 0, false
		}
		f1, f2 := roundUpWords(fa)*9, roundUpWords(fb)*9
		incr := max(0, 4-(f1-fa)-(f2-fb))
		frac := roundUpWords(f1+f2+incr) * 9
		return truncateRat(new(big.Rat).Quo(a, b), frac), frac, true
	}
	// Anything else (columns, aggregates, ROUND, ...) is its value, which
	// must be an integer or have a DECIMAL scale the expression shows.
	v, err := e.Evaluate(ev)
	if err != nil {
		return nil, 0, false
	}
	switch n := v.(type) {
	case int64:
		if scale, ok := decimalScaleOf(e, ev); ok {
			return new(big.Rat).SetInt64(n), scale, true // CAST(1 AS DECIMAL(10,2))
		}
		return new(big.Rat).SetInt64(n), 0, true
	case int:
		return new(big.Rat).SetInt64(int64(n)), 0, true
	case Decimal:
		scale, ok := decimalScaleOf(e, ev)
		if !ok {
			return nil, 0, false
		}
		r, ok := new(big.Rat).SetString(string(n))
		return r, scale, ok
	case float64:
		scale, ok := decimalScaleOf(e, ev)
		if !ok {
			if n == float64(int64(n)) && integerOperand(e, ev) {
				return new(big.Rat).SetInt64(int64(n)), 0, true
			}
			return nil, 0, false
		}
		r, ok := new(big.Rat).SetString(FloatAtScale(n, scale))
		return r, scale, ok
	}
	return nil, 0, false
}

func roundUpWords(digits int) int { return (digits + 8) / 9 }

// truncateRat cuts r to frac fractional digits, toward zero.
func truncateRat(r *big.Rat, frac int) *big.Rat {
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(frac)), nil)
	num := new(big.Int).Mul(r.Num(), scale)
	num.Quo(num, r.Denom()) // Quo truncates toward zero
	return new(big.Rat).SetFrac(num, scale)
}

// formatExactDecimal writes r with scale fractional digits (r already has
// at most that many).
func formatExactDecimal(r *big.Rat, scale int) string {
	text := r.FloatString(scale)
	if strings.HasPrefix(text, "-") && strings.Trim(text, "-0.") == "" {
		text = text[1:]
	}
	return text
}

// evalArray evaluates CAST(expr AS type ARRAY): the elements of the JSON
// array expr names (a scalar is one element), cast to type, as a JSON
// array. MySQL allows it only as the key part of a multi-valued index,
// whose hidden column this computes; lookups (MEMBER OF, JSON_CONTAINS,
// JSON_OVERLAPS) evaluate the document itself.
func (e *CastExpr) evalArray(ev Evaluator, val interface{}) (interface{}, error) {
	if val == nil {
		return nil, nil
	}
	kind := jsonOperandKind(e.Expr)
	if kind == 0 {
		kind = 1
	}
	doc, ok := toJSONValue(val, kind)
	if !ok {
		return nil, nil
	}
	items, isArray := doc.([]interface{})
	if !isArray {
		items = []interface{}{doc}
	}
	out := make([]interface{}, 0, len(items))
	for _, it := range items {
		switch strings.ToUpper(e.TypeName) {
		case "UNSIGNED", "SIGNED":
			if f, ok := it.(float64); ok {
				out = append(out, int64(f))
				continue
			}
			if i, ok := it.(jsonBigInt); ok {
				out = append(out, int64(i))
				continue
			}
		case "CHAR", "VARCHAR":
			if s, ok := it.(string); ok {
				out = append(out, s)
				continue
			}
			out = append(out, fmt.Sprint(it))
			continue
		}
		out = append(out, it)
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	return JSONText(b), nil
}

// exactDecimalToInteger rounds d half away from zero to an integer, as
// CAST(d AS SIGNED|UNSIGNED) does, clamped as MySQL clamps: SIGNED to the
// BIGINT range, UNSIGNED to BIGINT UNSIGNED above zero (a uint64) and to
// the BIGINT minimum below it (reinterpreted by the caller).
func exactDecimalToInteger(d Decimal, unsigned bool) (interface{}, bool) {
	r := d.Rat()
	if r == nil {
		return nil, false
	}
	num, den := new(big.Int).Set(r.Num()), r.Denom()
	q, m := new(big.Int).QuoRem(num, den, new(big.Int))
	// Round half away from zero: |2m| >= den.
	twice := new(big.Int).Mul(new(big.Int).Abs(m), big.NewInt(2))
	if twice.Cmp(den) >= 0 {
		if num.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return clampedInteger(q, unsigned), true
}

// noteDecimalIntegerClamp warns, as MySQL's CAST does, for a DECIMAL
// that CAST AS SIGNED/UNSIGNED clamps (past BIGINT, or past BIGINT
// UNSIGNED; a negative one cast UNSIGNED wraps quietly).
func noteDecimalIntegerClamp(ev Evaluator, d Decimal, unsigned bool) {
	r := d.Rat()
	if r == nil {
		return
	}
	v, ok := exactDecimalToInteger(d, unsigned)
	if !ok {
		return
	}
	num, den := r.Num(), r.Denom()
	q := new(big.Int).Quo(num, den)
	clamped := false
	switch x := v.(type) {
	case int64:
		clamped = (x == math.MaxInt64 || x == math.MinInt64) && !q.IsInt64()
	case uint64:
		clamped = x == math.MaxUint64 && !q.IsUint64()
	}
	if clamped {
		if cn, ok := ev.(ConversionNoter); ok {
			cn.NoteConversion(fmt.Errorf("Truncated incorrect DECIMAL value: '%s'", string(d))) //nolint:staticcheck // MySQL's message (1292)
		}
	}
}

// clampedInteger is q as CAST AS SIGNED/UNSIGNED holds it (see
// exactDecimalToInteger).
func clampedInteger(q *big.Int, unsigned bool) interface{} {
	switch {
	case q.IsInt64():
		return q.Int64()
	case q.Sign() < 0:
		return int64(math.MinInt64)
	case !unsigned:
		return int64(math.MaxInt64)
	case q.IsUint64():
		return q.Uint64()
	}
	return uint64(math.MaxUint64)
}

// bigIntegerText parses s, an integer string past BIGINT, as MySQL's CAST
// reads it: a positive one as BIGINT UNSIGNED (clamped; CAST AS SIGNED
// then reinterprets it), a negative one clamped to the BIGINT minimum.
func bigIntegerText(s string) (interface{}, bool) {
	s = strings.TrimSpace(s)
	digits := strings.TrimLeft(s, "+-")
	if digits == "" || len(digits) < 19 || strings.Trim(digits, "0123456789") != "" {
		return nil, false
	}
	q, ok := new(big.Int).SetString(s, 10)
	if !ok || q.IsInt64() {
		return nil, false
	}
	if q.Sign() < 0 {
		return int64(math.MinInt64), true
	}
	if q.IsUint64() {
		return q.Uint64(), true
	}
	return uint64(math.MaxUint64), true
}
