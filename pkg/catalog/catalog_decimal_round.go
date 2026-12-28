package catalog

import (
	"math"
	"math/big"
	"strings"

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
// divided by count, or nil when nothing was added. A DECIMAL average is
// MySQL's (query.DecimalAverage): its digits follow the sum's scale, the
// declared one when known, and are truncated as do_div_mod truncates.
func (a *sumAccumulator) average(count int64) interface{} {
	if !a.has || count == 0 {
		return nil
	}
	if a.exact != nil || (a.isFloat && !a.inexact && !a.approx) {
		frac := a.scale
		if a.hasDecl && a.declScale > frac {
			frac = a.declScale
		}
		// A declared scale past MySQL's 30 (DECIMAL(65,30) * 1.43) is
		// 30, as the type of the product is.
		frac = min(frac, 30)
		if frac > 0 { // integers keep the float quotient
			sum := a.exact
			if sum == nil {
				sum, _ = exactRat(roundToDecimals(a.fsum, a.scale))
			}
			if sum != nil {
				return query.DecimalAverage(sum, count, frac)
			}
		}
	}
	if a.exact != nil {
		// An exact integer sum (past BIGINT, or a Decimal with no
		// decimals): MySQL's AVG of it has scale 4.
		q := new(big.Rat).Quo(a.exact, new(big.Rat).SetInt64(count))
		return query.ExactFraction(query.RoundRat(q, a.scale+DivPrecisionIncrement()))
	}
	if !a.isFloat && (a.isum >= 1<<53 || a.isum <= -(1<<53)) {
		// An integer sum past 2^53: divided exactly (MySQL's AVG of
		// integers has scale 4), as a float64 loses its digits.
		q := new(big.Rat).Quo(new(big.Rat).SetInt64(a.isum), new(big.Rat).SetInt64(count))
		return query.ExactFraction(query.RoundRat(q, DivPrecisionIncrement()))
	}
	if !a.isFloat && !a.approx {
		// An integer sum: MySQL's quotient of a DECIMAL with nine
		// fraction digits, truncated (AVG of 1, 2, 2 is 1.666666666;
		// the float 1.6666666666666667 wrote other digits to TEXT,
		// DECIMAL(30,10) and JSON).
		return query.DecimalAverage(new(big.Rat).SetInt64(a.isum), count, 0)
	}
	sum, _ := toFloat64(a.result())
	return sum / float64(count)
}

// aggregateArgScale is the declared DECIMAL scale of an aggregate's
// argument over columns (query.DecimalScale); ok is false when unknown.
func (c *Catalog) aggregateArgScale(expr query.Expression, columns []ColumnDef) (int, bool) {
	if expr == nil {
		return 0, false
	}
	return query.DecimalScale(expr, &EvalContext{Catalog: c, Columns: columns})
}

// windowAccumulator is a fresh SUM/AVG accumulator for a window's
// argument (windowArgApprox, aggregateArgScale).
func (c *Catalog) windowAccumulator(we *query.WindowExpr, table *TableDef) sumAccumulator {
	acc := sumAccumulator{approx: c.windowArgApprox(we, table)}
	if table != nil && len(we.Args) > 0 {
		acc.declScale, acc.hasDecl = c.aggregateArgScale(we.Args[0], table.Columns)
		acc.quiet = c.quietAggregateArg(we.Args[0], table.Columns)
		// MySQL stores a window argument that reads columns in its
		// window table at its scale; a constant one is evaluated as is:
		// SUM(CAST(1/3 AS DECIMAL(30,12)) / 7) OVER () adds full quotients.
		acc.roundArg = !c.constantArgument(we.Args[0])
		acc.roundResult = true
	}
	return acc
}

// constantArgument reports an expression of literals, casts, operators
// and deterministic builtin functions of them only (no columns, stored
// functions or subqueries): MySQL's constant items, which a window
// evaluates as they are (AVG(0.1 / TRUNCATE(1.5, 5)) OVER () adds full
// quotients).
func (c *Catalog) constantArgument(e query.Expression) bool {
	switch x := e.(type) {
	case *query.CastExpr:
		return c.constantArgument(x.Expr)
	case *query.UnaryExpr:
		return c.constantArgument(x.Expr)
	case *query.BinaryExpr:
		return c.constantArgument(x.Left) && c.constantArgument(x.Right)
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if isAggregateFuncName(name) || c.storedFunction(x.Name) != nil || query.HasNonDeterministicFunction(x) || x.Filter != nil || len(x.OrderBy) > 0 {
			return false
		}
		for _, arg := range x.Args {
			if !c.constantArgument(arg) {
				return false
			}
		}
		return true
	}
	return constantExpr(e)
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
