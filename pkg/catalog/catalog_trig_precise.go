package catalog

import (
	"math"
	"math/big"
	"sync"
)

// Correctly rounded SIN, COS, TAN and COT, as glibc (MySQL's libm) gives
// them: Go's math.Tan and math.Sin/Cos are off by a unit in the last
// place for some arguments (TAN(1) was 1.557407724654902, MySQL's
// 1.5574077246549023; COT(1) 0.6420926159343308 against 0.6420926159343306).
// The argument is reduced by pi/2 and the Taylor series summed in
// double-double arithmetic (about 106 bits), then rounded once. Arguments
// past maxPreciseTrigArg (where a three-part pi/2 no longer reduces
// exactly) use the math package.

// dd is an unevaluated sum hi + lo with |lo| <= ulp(hi)/2.
type dd struct{ hi, lo float64 }

func twoSum(a, b float64) (float64, float64) {
	s := a + b
	bb := s - a
	return s, (a - (s - bb)) + (b - bb)
}

func quickTwoSum(a, b float64) dd {
	s := a + b
	return dd{s, b - (s - a)}
}

func ddAdd(a, b dd) dd {
	s, e := twoSum(a.hi, b.hi)
	t, f := twoSum(a.lo, b.lo)
	e += t
	r := quickTwoSum(s, e)
	r.lo += f
	return quickTwoSum(r.hi, r.lo)
}

func ddMul(a, b dd) dd {
	p := a.hi * b.hi
	e := math.FMA(a.hi, b.hi, -p)
	e += a.hi*b.lo + a.lo*b.hi
	return quickTwoSum(p, e)
}

func ddMulFloat(a dd, b float64) dd {
	p := a.hi * b
	e := math.FMA(a.hi, b, -p)
	e += a.lo * b
	return quickTwoSum(p, e)
}

func ddNeg(a dd) dd { return dd{-a.hi, -a.lo} }

func ddDiv(a, b dd) dd {
	q1 := a.hi / b.hi
	r := ddAdd(a, ddNeg(ddMulFloat(b, q1)))
	q2 := r.hi / b.hi
	r = ddAdd(r, ddNeg(ddMulFloat(b, q2)))
	q3 := r.hi / b.hi
	q := quickTwoSum(q1, q2)
	return ddAdd(q, dd{q3, 0})
}

// maxPreciseTrigArg bounds the arguments reduced in double-double.
const maxPreciseTrigArg = 1 << 20

var (
	// pio2 is pi/2 split into three doubles.
	pio2Parts [3]float64
	// sinCoef[n] = (-1)^n / (2n+1)!, cosCoef[n] = (-1)^n / (2n)!.
	sinCoef, cosCoef [16]dd
)

func init() {
	const prec = 256
	pi, _ := new(big.Float).SetPrec(prec).SetString("3.14159265358979323846264338327950288419716939937510582097494459230781640628620899862803")
	rest := new(big.Float).SetPrec(prec).Quo(pi, big.NewFloat(2))
	for i := range pio2Parts {
		pio2Parts[i], _ = rest.Float64()
		rest.Sub(rest, new(big.Float).SetPrec(prec).SetFloat64(pio2Parts[i]))
	}
	toDD := func(x *big.Float) dd {
		hi, _ := x.Float64()
		lo, _ := new(big.Float).SetPrec(prec).Sub(x, new(big.Float).SetPrec(prec).SetFloat64(hi)).Float64()
		return dd{hi, lo}
	}
	fact := new(big.Float).SetPrec(prec).SetInt64(1)
	for k := 0; k < 2*len(sinCoef)+2; k++ {
		if k > 0 {
			fact.Mul(fact, new(big.Float).SetPrec(prec).SetInt64(int64(k)))
		}
		c := new(big.Float).SetPrec(prec).Quo(big.NewFloat(1).SetPrec(prec), fact)
		if (k/2)%2 == 1 {
			c.Neg(c)
		}
		if k%2 == 0 && k/2 < len(cosCoef) {
			cosCoef[k/2] = toDD(c)
		} else if k%2 == 1 && k/2 < len(sinCoef) {
			sinCoef[k/2] = toDD(c)
		}
	}
}

// preciseSinCos returns sin and cos of a in double-double, and ok false
// for arguments it does not reduce (NaN, Inf, huge).
func preciseSinCos(a float64) (dd, dd, bool) {
	if math.IsNaN(a) || math.IsInf(a, 0) {
		return dd{}, dd{}, false
	}
	var r dd
	var quadrant int64
	if math.Abs(a) > maxPreciseTrigArg {
		// A huge argument is reduced exactly with pi to enough bits
		// (Go's math.Cos was off by a few units in the last place:
		// COS(-9223372036854775808) was 0.0118000765128003, glibc's
		// 0.011800076512800236).
		r, quadrant = reduceHugeTrigArg(a)
	} else {
		k := math.Round(a / pio2Parts[0])
		// r = a - k*pi/2, each product exact through FMA.
		r = dd{a, 0}
		for _, p := range pio2Parts {
			prod := k * p
			r = ddAdd(r, dd{-prod, -math.FMA(k, p, -prod)})
		}
		quadrant = int64(k)
	}
	k := float64(quadrant % 4)
	r2 := ddMul(r, r)
	s, c := sinCoef[len(sinCoef)-1], cosCoef[len(cosCoef)-1]
	for i := len(sinCoef) - 2; i >= 0; i-- {
		s = ddAdd(ddMul(s, r2), sinCoef[i])
		c = ddAdd(ddMul(c, r2), cosCoef[i])
	}
	s = ddMul(s, r)
	switch ((int64(k) % 4) + 4) % 4 {
	case 1:
		s, c = c, ddNeg(s)
	case 2:
		s, c = ddNeg(s), ddNeg(c)
	case 3:
		s, c = ddNeg(c), s
	}
	return s, c, true
}

func preciseSin(a float64) float64 {
	if s, _, ok := preciseSinCos(a); ok {
		return s.hi + s.lo
	}
	return math.Sin(a)
}

func preciseCos(a float64) float64 {
	if _, c, ok := preciseSinCos(a); ok {
		return c.hi + c.lo
	}
	return math.Cos(a)
}

func preciseTan(a float64) float64 {
	if s, c, ok := preciseSinCos(a); ok && c.hi != 0 {
		t := ddDiv(s, c)
		return t.hi + t.lo
	}
	return math.Tan(a)
}

// The other transcendental functions are refined the same way: Go's
// math result is off by a unit in the last place for a good share of
// arguments (EXP(0.251441) was 1.2858770310809555, MySQL's
// 1.2858770310809553), so one Newton step in double-double from it
// gives about 106 bits, rounded once.

var (
	ln2DD, pio2DD, piDD dd
	// expCoef[n] = 1/n!
	expCoef [20]dd
)

func init() {
	const prec = 256
	bigDD := func(x *big.Float) dd {
		hi, _ := x.Float64()
		lo, _ := new(big.Float).SetPrec(prec).Sub(x, new(big.Float).SetPrec(prec).SetFloat64(hi)).Float64()
		return dd{hi, lo}
	}
	ln2, _ := new(big.Float).SetPrec(prec).SetString("0.693147180559945309417232121458176568075500134360255254120680009493393621969694715605863")
	pi, _ := new(big.Float).SetPrec(prec).SetString("3.14159265358979323846264338327950288419716939937510582097494459230781640628620899862803")
	ln2DD, piDD = bigDD(ln2), bigDD(pi)
	pio2DD = bigDD(new(big.Float).SetPrec(prec).Quo(pi, big.NewFloat(2)))
	fact := new(big.Float).SetPrec(prec).SetInt64(1)
	for n := range expCoef {
		if n > 0 {
			fact.Mul(fact, new(big.Float).SetPrec(prec).SetInt64(int64(n)))
		}
		expCoef[n] = bigDD(new(big.Float).SetPrec(prec).Quo(new(big.Float).SetPrec(prec).SetInt64(1), fact))
	}
}

func (a dd) float() float64 { return a.hi + a.lo }

func ddSub(a, b dd) dd { return ddAdd(a, ddNeg(b)) }

// ddExp is e^x for a double-double x with |x| < 709, as a scaled pair:
// e^x = m * 2^k.
func ddExp(x dd) (dd, int) {
	k := math.Round(x.hi / ln2DD.hi)
	r := ddSub(x, ddMulFloat(ln2DD, k)) // |r| <= ln2/2
	// e^r = (e^(r/256))^256.
	r = dd{r.hi / 256, r.lo / 256}
	s := expCoef[len(expCoef)-1]
	for i := len(expCoef) - 2; i >= 0; i-- {
		s = ddAdd(ddMul(s, r), expCoef[i])
	}
	for i := 0; i < 8; i++ {
		s = ddMul(s, s)
	}
	return s, int(k)
}

func scaleDD(m dd, k int) float64 {
	return math.Ldexp(m.hi, k) + math.Ldexp(m.lo, k)
}

func preciseExp(x float64) float64 {
	if math.IsNaN(x) || x > 709 || x < -708 {
		return math.Exp(x)
	}
	m, k := ddExp(dd{x, 0})
	return scaleDD(m, k)
}

// ddLog is ln x in double-double for a finite x > 0.
func ddLog(x float64) dd {
	frac, e := math.Frexp(x) // x = frac * 2^e, frac in [0.5, 1)
	if frac < math.Sqrt2/2 {
		frac *= 2
		e--
	}
	// Newton on e^y = frac: y1 = y0 + frac*e^-y0 - 1.
	y := dd{math.Log(frac), 0}
	for i := 0; i < 2; i++ {
		m, k := ddExp(ddNeg(y))
		t := ddMulFloat(dd{math.Ldexp(m.hi, k), math.Ldexp(m.lo, k)}, frac)
		y = ddAdd(y, ddSub(t, dd{1, 0}))
	}
	return ddAdd(ddMulFloat(ln2DD, float64(e)), y)
}

func preciseLog(x float64) float64 {
	if !(x > 0) || math.IsInf(x, 1) {
		return math.Log(x)
	}
	return ddLog(x).float()
}

// preciseLog10 is glibc's __ieee754_log10 (fdlibm's e_log10.c, which
// glibc still uses): x = 2^k * m, log10 x = k*log10(2) + log(m)/ln 10 in
// plain double arithmetic over a correctly rounded log, so it is not
// itself correctly rounded, and MySQL returns exactly these values.
func preciseLog10(x float64) float64 {
	if !(x > 0) || math.IsInf(x, 1) {
		return math.Log10(x)
	}
	const (
		two54     = 1.80143985094819840000e+16
		ivln10    = 4.34294481903251816668e-01
		log10_2hi = 3.01029995663611771306e-01
		log10_2lo = 3.69423907715893078616e-13
	)
	bits := math.Float64bits(x)
	hx := int32(bits >> 32)
	k := int32(0)
	if hx < 0x00100000 { // subnormal
		k -= 54
		x *= two54
		bits = math.Float64bits(x)
		hx = int32(bits >> 32)
	}
	k += (hx >> 20) - 1023
	i := int32(uint32(k) >> 31)
	hx = (hx & 0x000fffff) | ((0x3ff - i) << 20)
	y := float64(k + i)
	x = math.Float64frombits(uint64(uint32(hx))<<32 | bits&0xffffffff)
	z := float64(y*log10_2lo) + float64(ivln10*preciseLog(x))
	return z + float64(y*log10_2hi)
}

func preciseLog2(x float64) float64 {
	if !(x > 0) || math.IsInf(x, 1) {
		return math.Log2(x)
	}
	if frac, e := math.Frexp(x); frac == 0.5 {
		return float64(e - 1) // exact powers of two
	}
	return ddDiv(ddLog(x), ln2DD).float()
}

// precisePow is x^y; special cases (non-positive or infinite bases,
// results out of range) are the math package's.
func precisePow(x, y float64) float64 {
	if math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) || x == 0 || y == 0 || x == 1 {
		return math.Pow(x, y)
	}
	neg := false
	if x < 0 {
		if y != math.Trunc(y) {
			return math.Pow(x, y)
		}
		neg = math.Mod(y, 2) != 0
		x = -x
	}
	// Small integer powers are exact products when they fit.
	if y == math.Trunc(y) && math.Abs(y) <= 64 {
		if v := math.Pow(x, y); v == math.Trunc(v) && math.Abs(v) < 1<<53 {
			if neg {
				return -v
			}
			return v
		}
	}
	l := ddMulFloat(ddLog(x), y)
	if l.hi > 709 || l.hi < -708 {
		v := math.Pow(x, y)
		if neg {
			return -v
		}
		return v
	}
	m, k := ddExp(l)
	v := scaleDD(m, k)
	if neg {
		return -v
	}
	return v
}

// ddAtanOf is atan(q) for a double-double q, refined from math.Atan by
// Newton on tan: y1 = y0 - (sin y0 - q cos y0) * cos y0.
func ddAtanOf(q dd) (dd, bool) {
	if math.Abs(q.hi) > 1 {
		// atan q = ±pi/2 - atan(1/q): Newton from near pi/2 diverges
		// for a large q (ATAN(7e19) came out 1.5708012351845497).
		inv, ok := ddAtanOf(ddDiv(dd{1, 0}, q))
		if !ok {
			return dd{}, false
		}
		if q.hi > 0 {
			return ddSub(pio2DD, inv), true
		}
		return ddSub(ddNeg(pio2DD), inv), true
	}
	y := dd{math.Atan(q.hi), 0}
	for i := 0; i < 2; i++ {
		s, c, ok := preciseSinCos(y.hi)
		if !ok {
			return dd{}, false
		}
		if y.lo != 0 {
			// sin/cos of y.hi + y.lo: first order in y.lo.
			s, c = ddAdd(s, ddMulFloat(c, y.lo)), ddSub(c, ddMulFloat(s, y.lo))
		}
		y = ddSub(y, ddMul(ddSub(s, ddMul(q, c)), c))
	}
	return y, true
}

func preciseAtan(x float64) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) || x == 0 {
		return math.Atan(x)
	}
	if y, ok := ddAtanOf(dd{x, 0}); ok {
		return y.float()
	}
	return math.Atan(x)
}

func preciseAtan2(y, x float64) float64 {
	if math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) || x == 0 || y == 0 {
		return math.Atan2(y, x)
	}
	a, ok := ddAtanOf(ddDiv(dd{y, 0}, dd{x, 0}))
	if !ok {
		return math.Atan2(y, x)
	}
	if x < 0 {
		if y >= 0 {
			a = ddAdd(a, piDD)
		} else {
			a = ddSub(a, piDD)
		}
	}
	return a.float()
}

// ddAsin is asin x for |x| < 1, by Newton on sin from math.Asin.
func ddAsin(x float64) (dd, bool) {
	y := dd{math.Asin(x), 0}
	for i := 0; i < 2; i++ {
		s, c, ok := preciseSinCos(y.hi)
		if !ok || c.hi == 0 {
			return dd{}, false
		}
		if y.lo != 0 {
			s, c = ddAdd(s, ddMulFloat(c, y.lo)), ddSub(c, ddMulFloat(s, y.lo))
		}
		y = ddSub(y, ddDiv(ddSub(s, dd{x, 0}), c))
	}
	return y, true
}

func preciseAsin(x float64) float64 {
	if math.IsNaN(x) || x == 0 || math.Abs(x) >= 1 {
		return math.Asin(x)
	}
	if y, ok := ddAsin(x); ok {
		return y.float()
	}
	return math.Asin(x)
}

func preciseAcos(x float64) float64 {
	if math.IsNaN(x) || math.Abs(x) >= 1 {
		return math.Acos(x)
	}
	if x == 0 {
		return pio2DD.float()
	}
	if y, ok := ddAsin(x); ok {
		return ddSub(pio2DD, y).float()
	}
	return math.Acos(x)
}

// hugeTrigPrec is the precision huge arguments are reduced at: a float64
// is below 2^1024, so pi/2 to about 1024 + 2*53 bits leaves the remainder
// exact to double-double precision.
const hugeTrigPrec = 1300

var (
	halfPiBig     *big.Float
	halfPiBigOnce sync.Once
)

// bigHalfPi is pi/2 to hugeTrigPrec bits (Machin's formula).
func bigHalfPi() *big.Float {
	halfPiBigOnce.Do(func() {
		atanInv := func(n int64) *big.Float {
			// atan(1/n) = sum (-1)^k / ((2k+1) n^(2k+1))
			x := new(big.Float).SetPrec(hugeTrigPrec+64).Quo(big.NewFloat(1), new(big.Float).SetInt64(n))
			x2 := new(big.Float).SetPrec(hugeTrigPrec+64).Mul(x, x)
			sum := new(big.Float).SetPrec(hugeTrigPrec + 64).Set(x)
			term := new(big.Float).SetPrec(hugeTrigPrec + 64).Set(x)
			eps := new(big.Float).SetMantExp(big.NewFloat(1), -(hugeTrigPrec + 60))
			for k := int64(1); ; k++ {
				term.Mul(term, x2)
				t := new(big.Float).SetPrec(hugeTrigPrec+64).Quo(term, new(big.Float).SetInt64(2*k+1))
				if k%2 == 1 {
					sum.Sub(sum, t)
				} else {
					sum.Add(sum, t)
				}
				if t.Cmp(eps) < 0 {
					break
				}
			}
			return sum
		}
		pi := new(big.Float).SetPrec(hugeTrigPrec+64).Mul(big.NewFloat(16), atanInv(5))
		pi.Sub(pi, new(big.Float).SetPrec(hugeTrigPrec+64).Mul(big.NewFloat(4), atanInv(239)))
		halfPiBig = pi.Quo(pi, big.NewFloat(2))
	})
	return halfPiBig
}

// reduceHugeTrigArg returns a - k*pi/2 in double-double and k mod 4
// (as a non-negative quadrant), reducing with big floats.
func reduceHugeTrigArg(a float64) (dd, int64) {
	hp := bigHalfPi()
	x := new(big.Float).SetPrec(hugeTrigPrec + 64).SetFloat64(a)
	q := new(big.Float).SetPrec(hugeTrigPrec+64).Quo(x, hp)
	// k = round(q)
	half := big.NewFloat(0.5)
	if q.Sign() < 0 {
		q.Sub(q, half)
	} else {
		q.Add(q, half)
	}
	kInt, _ := q.Int(nil)
	k := new(big.Float).SetPrec(hugeTrigPrec + 64).SetInt(kInt)
	r := new(big.Float).SetPrec(hugeTrigPrec+64).Sub(x, k.Mul(k, hp))
	hi, _ := r.Float64()
	lo, _ := new(big.Float).SetPrec(hugeTrigPrec+64).Sub(r, new(big.Float).SetFloat64(hi)).Float64()
	quadrant := new(big.Int).Mod(kInt, big.NewInt(4)).Int64()
	return dd{hi, lo}, quadrant
}
