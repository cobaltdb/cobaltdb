package catalog

import (
	"math"
	"math/big"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// DECIMAL values are stored as float64, so 0.1 + 0.2 was
// 0.30000000000000004 and 0.1 + 0.2 = 0.3 was false; MySQL computes
// DECIMAL arithmetic exactly. A sum or difference of decimal values has at
// most as many decimals as its operands (a product their total), so +, -,
// * and SUM round a float result to that many decimals, which recovers the
// exact decimal result whenever float64 can hold it. Operands whose
// shortest form has more than 15 decimals are computed DOUBLEs and leave
// the result alone.

const maxExactDecimals = 15

// decimalPlaces returns the decimals of v's shortest decimal form; ok is
// false for a value with more than maxExactDecimals of them (or not a
// finite number).
func decimalPlaces(v interface{}) (int, bool) {
	f, isFloat := v.(float64)
	if !isFloat {
		return 0, isIntegerType(v)
	}
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return 0, false
	}
	if f == math.Trunc(f) {
		return 0, true
	}
	// The shortest form has k decimals when the k-decimal value nearest f,
	// r / 10^k, converts back to f. r and 10^k are exact, so the division
	// is correctly rounded. (Cheaper than formatting the float.)
	for k := 1; k <= maxExactDecimals; k++ {
		p := pow10Table[k]
		scaled := f * p
		if math.Abs(scaled) >= 1<<53 {
			return 0, false
		}
		// f * 10^k may be a unit off the integer near 2^53, so the
		// neighbors of the rounded value are candidates too.
		r := math.Round(scaled)
		if r/p == f || (r-1)/p == f || (r+1)/p == f {
			return k, true
		}
	}
	return 0, false
}

var pow10Table = func() [maxExactDecimals + 1]float64 {
	var t [maxExactDecimals + 1]float64
	for i := range t {
		t[i] = math.Pow10(i)
	}
	return t
}()

// roundToDecimals rounds f to scale decimals when f * 10^scale is within
// float64's exact integer range; otherwise f is returned unchanged.
func roundToDecimals(f float64, scale int) float64 {
	if scale < 0 || scale > maxExactDecimals || math.IsInf(f, 0) || math.IsNaN(f) {
		return f
	}
	p := pow10Table[scale]
	scaled := f * p
	if math.Abs(scaled) >= 1<<53 {
		return f
	}
	if r := math.Round(scaled); r/p == f {
		return f // already at the scale
	}
	if k, ok := decimalPlaces(f); ok && k <= scale {
		return f
	}
	// f * 10^scale carries f's binary error times 10^scale, enough to
	// move the rounding by a unit (4288.1 at scale 12 became
	// 4288.100000000001): round f's shortest text exactly.
	return query.RoundFloatDecimal(f, scale)
}

// decimalResult rounds the float result of a op b, where op is '+', '-'
// or '*', to the decimals exact decimal arithmetic would give.
func decimalResult(result float64, a, b interface{}, op byte) float64 {
	da, okA := decimalPlaces(a)
	if !okA {
		return result
	}
	db, okB := decimalPlaces(b)
	if !okB {
		return result
	}
	scale := da
	if op == '*' {
		scale = da + db
	} else if db > scale {
		scale = db
	}
	return roundToDecimals(result, scale)
}

// average is AVG over the accumulated values: the (exact decimal) sum
// divided by count, or nil when nothing was added.
func (a *sumAccumulator) average(count int64) interface{} {
	if !a.has || count == 0 {
		return nil
	}
	if a.exact != nil {
		// MySQL's AVG of DECIMAL: the sum's decimals + 4.
		q := new(big.Rat).Quo(a.exact, new(big.Rat).SetInt64(count))
		return query.ExactFraction(query.RoundRat(q, a.scale+4))
	}
	if !a.isFloat && (a.isum >= 1<<53 || a.isum <= -(1<<53)) {
		// An integer sum past 2^53: divided exactly (MySQL's AVG of
		// integers has scale 4), as a float64 loses its digits.
		q := new(big.Rat).Quo(new(big.Rat).SetInt64(a.isum), new(big.Rat).SetInt64(count))
		return query.ExactFraction(query.RoundRat(q, 4))
	}
	sum, _ := toFloat64(a.result())
	if a.isFloat && !a.inexact && !a.approx {
		// Divide the sum as an integer count of 10^-scale units, so the
		// quotient is the float nearest the exact decimal one (299.9 / 2999
		// is 0.09999999999999999 in floats, 29990 / 299900 is 0.1).
		p := math.Pow10(a.scale)
		units, den := math.Round(sum*p), float64(count)*p
		if math.Abs(units) < 1<<53 && den < 1<<53 {
			q := units / den
			if integerDigits(q)+a.scale+4 <= 15 {
				return q
			}
			// More digits than a double holds (AVG of DECIMAL(15,2)
			// values near 10^13 is 2808641972530.882500 in MySQL; the
			// float quotient printed ...882300): divide exactly, at
			// MySQL's scale of the sum's decimals + 4.
			r := new(big.Rat).SetFrac(big.NewInt(int64(units)), big.NewInt(int64(den)))
			return query.ExactFraction(query.RoundRat(r, a.scale+4))
		}
	}
	return sum / float64(count)
}

// decimalModulo is a % b computed exactly for decimal operands (MOD(2.5,
// 0.1) is 0, while math.Mod of the floats gives 0.0999...): both are
// scaled to integers of their larger number of decimals. ok is false when
// an operand is no such decimal or the scaled values pass 2^53.
func decimalModulo(a, b interface{}, af, bf float64) (float64, bool) {
	da, okA := decimalPlaces(a)
	db, okB := decimalPlaces(b)
	if !okA || !okB {
		return 0, false
	}
	scale := max(da, db)
	p := pow10Table[scale]
	ai, bi := math.Round(af*p), math.Round(bf*p)
	if math.Abs(ai) >= 1<<53 || math.Abs(bi) >= 1<<53 || bi == 0 {
		return 0, false
	}
	return float64(int64(ai)%int64(bi)) / p, true
}

// integerDigits is the number of digits of f's integer part (1 for |f| < 1).
func integerDigits(f float64) int {
	f = math.Abs(f)
	n := 1
	for f >= 10 && n < 400 {
		f /= 10
		n++
	}
	return n
}
