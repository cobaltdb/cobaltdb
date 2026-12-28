package query

import (
	"math"
	"math/big"
	"strconv"
	"strings"
)

// Decimal is an exact decimal number with more significant digits than
// float64 holds (DECIMAL(30,10) values, 12345678901234567.89): MySQL keeps
// DECIMAL exact, and float64 silently changed such values. Its text is
// canonical (optional '-', no leading zeros, no trailing fraction zeros),
// so equal values have equal texts. Values that float64 holds exactly
// enough (15 significant digits or fewer) stay float64; ExactNumber picks
// the representation. Rows store a Decimal as a JSON number with all its
// digits, and the row decoder reads such numbers back as Decimals.
type Decimal string

// maxFloatDigits is the number of significant decimal digits float64
// always holds exactly.
const maxFloatDigits = 15

// Decimal deliberately has no String method: the engine reads
// fmt.Stringer values (catalog.StringBox) as text.

// MarshalJSON writes the number with all its digits (rows store
// StorageText instead).
func (d Decimal) MarshalJSON() ([]byte, error) { return []byte(d), nil }

// storageDigits is the digit count that tells a stored Decimal from a
// float64: the shortest form of a float64 has at most 17 significant
// digits and no trailing fraction zeros.
const storageDigits = 18

// StorageText is the text rows store: the decimal with a fraction and
// trailing fraction zeros added up to 18 digits, so the row decoder reads it back as a
// Decimal (IsStoredDecimal) and never a float64 as one.
func (d Decimal) StorageText() string {
	s := string(d)
	if !strings.Contains(s, ".") {
		// Always a fraction: integer digits are a BIGINT UNSIGNED or a
		// large float64 that encoding/json wrote out.
		s += ".0"
	}
	if n := rawDigits(s); n < storageDigits {
		s += strings.Repeat("0", storageDigits-n)
	}
	return s
}

// rawDigits counts the digits of number text after its leading zeros.
func rawDigits(s string) int {
	n, leading := 0, true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			continue
		}
		if leading && c == '0' {
			continue
		}
		leading = false
		n++
	}
	return n
}

// IsStoredDecimal reports stored number text written by StorageText (a
// fraction, 18 or more digits after leading zeros, no exponent).
func IsStoredDecimal(text string) bool {
	return len(text) > storageDigits && strings.Contains(text, ".") && !strings.ContainsAny(text, "eE") && rawDigits(text) >= storageDigits
}

// Float64 is the nearest float64.
func (d Decimal) Float64() float64 {
	f, _ := strconv.ParseFloat(string(d), 64)
	return f
}

// Rat is the exact value.
func (d Decimal) Rat() *big.Rat {
	r, ok := new(big.Rat).SetString(string(d))
	if !ok {
		return new(big.Rat)
	}
	return r
}

// SignificantDigits counts the significant digits of a plain decimal text
// (sign, leading zeros and trailing fraction zeros excluded); ok is false
// for text that is not [+-]digits[.digits].
func SignificantDigits(s string) (int, bool) {
	s = strings.TrimLeft(s, "+-")
	if s == "" {
		return 0, false
	}
	intPart, frac, hasDot := strings.Cut(s, ".")
	if intPart == "" && (!hasDot || frac == "") {
		return 0, false
	}
	for _, part := range []string{intPart, frac} {
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return 0, false
			}
		}
	}
	digits := strings.TrimLeft(intPart, "0") + frac
	if strings.TrimLeft(intPart, "0") == "" {
		digits = strings.TrimLeft(frac, "0")
	}
	if hasDot {
		digits = strings.TrimRight(digits, "0")
	}
	return len(digits), true
}

// ParseExactDecimal reads plain decimal text that float64 cannot hold
// exactly (more than 15 significant digits) as a Decimal; ok is false for
// other text.
func ParseExactDecimal(s string) (Decimal, bool) {
	n, ok := SignificantDigits(s)
	if !ok || n <= maxFloatDigits {
		return "", false
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return "", false
	}
	return DecimalFromRat(r), true
}

// DecimalFromRat is the canonical text of r, which must be a terminating
// decimal (any value with a power-of-ten denominator).
func DecimalFromRat(r *big.Rat) Decimal {
	if r.IsInt() {
		return Decimal(r.Num().String())
	}
	// Enough digits for a denominator of 2^a * 5^b.
	scale := 0
	for den := new(big.Int).Set(r.Denom()); den.Cmp(big.NewInt(1)) > 0 && scale < 200; scale++ {
		den.Quo(den, big.NewInt(gcdTen(den)))
	}
	text := r.FloatString(scale)
	if strings.Contains(text, ".") {
		text = strings.TrimRight(strings.TrimRight(text, "0"), ".")
	}
	if text == "-0" {
		text = "0"
	}
	return Decimal(text)
}

// gcdTen is the factor (2, 5 or 10) dividing d that brings it closer to 1.
func gcdTen(d *big.Int) int64 {
	m := new(big.Int)
	if m.Mod(d, big.NewInt(10)).Sign() == 0 {
		return 10
	}
	if m.Mod(d, big.NewInt(2)).Sign() == 0 {
		return 2
	}
	if m.Mod(d, big.NewInt(5)).Sign() == 0 {
		return 5
	}
	return 1 // not a terminating decimal: stops at the scale cap
}

// RoundRat rounds r to scale decimals, half away from zero (MySQL's
// DECIMAL rounding).
func RoundRat(r *big.Rat, scale int) *big.Rat {
	p := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(p))
	num, den := scaled.Num(), scaled.Denom()
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	// |rem| * 2 >= den rounds away from zero.
	rem.Abs(rem).Mul(rem, big.NewInt(2))
	if rem.Cmp(den) >= 0 {
		if num.Sign() < 0 {
			q.Sub(q, big.NewInt(1))
		} else {
			q.Add(q, big.NewInt(1))
		}
	}
	return new(big.Rat).SetFrac(q, p)
}

// ExactNumber is r as the engine holds numbers: an int64 when it is a
// whole number in range, a float64 when float64 holds it exactly enough,
// else a Decimal.
func ExactNumber(r *big.Rat) interface{} {
	if r.IsInt() && r.Num().IsInt64() {
		return r.Num().Int64()
	}
	d := DecimalFromRat(r)
	if n, ok := SignificantDigits(string(d)); ok && n <= maxFloatDigits {
		f, _ := strconv.ParseFloat(string(d), 64)
		return f
	}
	return d
}

// ExactFraction is ExactNumber that keeps a fraction a float64 or Decimal
// even when it is whole (a DECIMAL(10,2) column holding 3.00).
func ExactFraction(r *big.Rat) interface{} {
	d := DecimalFromRat(r)
	if n, ok := SignificantDigits(string(d)); ok && n <= maxFloatDigits {
		f, _ := strconv.ParseFloat(string(d), 64)
		return f
	}
	return d
}

// RoundFloatDecimal rounds f to scale decimals as a DECIMAL conversion
// does: its shortest decimal text, rounded half away from zero; f itself
// when that text has no more decimals.
func RoundFloatDecimal(f float64, scale int) float64 {
	if math.IsInf(f, 0) || math.IsNaN(f) || scale < 0 {
		return f
	}
	text := strconv.FormatFloat(f, 'f', -1, 64)
	if dot := strings.IndexByte(text, '.'); dot < 0 || len(text)-dot-1 <= scale {
		return f
	}
	rounded, ok := FormatDecimalText(text, scale)
	if !ok {
		return f
	}
	r, err := strconv.ParseFloat(rounded, 64)
	if err != nil {
		return f
	}
	return r
}

// FloatAtScale is DecimalFloatText, or f printed at scale when that does
// not apply (NaN, infinities): the text of a DECIMAL value held as f.
func FloatAtScale(f float64, scale int) string {
	if text, ok := DecimalFloatText(f, scale); ok {
		return text
	}
	return strconv.FormatFloat(f, 'f', scale, 64)
}

// DecimalFloatText writes f with scale decimals as MySQL writes a DECIMAL
// value: f's shortest decimal text, padded with zeros or rounded half away
// from zero. Rounding f * 10^scale instead put a unit in the last place
// once the product passed float64's exact digits (Firefly III's balance
// 4288.1 at DECIMAL(32,12) read back as 4288.100000000001), and printing
// f's binary value at the scale showed its noise (100000.1 at scale 12).
func DecimalFloatText(f float64, scale int) (string, bool) {
	if math.IsInf(f, 0) || math.IsNaN(f) || scale < 0 {
		return "", false
	}
	text := strconv.FormatFloat(f, 'f', -1, 64)
	frac := 0
	if dot := strings.IndexByte(text, '.'); dot >= 0 {
		frac = len(text) - dot - 1
	}
	if frac > scale {
		return FormatDecimalText(text, scale)
	}
	if scale > 0 {
		if frac == 0 {
			text += "."
		}
		text += strings.Repeat("0", scale-frac)
	}
	if text[0] == '-' && strings.Trim(text, "-0.") == "" {
		text = text[1:]
	}
	return text, true
}

// FormatDecimalText writes plain decimal text with exactly scale decimals
// (rounded half away from zero), as a DECIMAL(p, scale) column prints.
func FormatDecimalText(s string, scale int) (string, bool) {
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return "", false
	}
	text := RoundRat(r, scale).FloatString(scale)
	if strings.Trim(text, "-0.") == "" {
		text = strings.TrimPrefix(text, "-")
	}
	text, _ = WordLimitedDecimal(text, scale) // a computed value past 45 integer digits
	return text, true
}

// WordLimitedDecimal applies MySQL's decimal size, nine words of nine
// digits: a value whose integer part takes w words keeps at most
// (9 - w) * 9 fractional digits, cut off (decimal_mul's truncation), so a
// product with 46 integer digits shows 27 decimals of a scale of 30.
func WordLimitedDecimal(text string, scale int) (string, int) {
	digits := strings.TrimPrefix(text, "-")
	intPart, frac, _ := strings.Cut(digits, ".")
	intPart = strings.TrimLeft(intPart, "0")
	if len(intPart) <= 45 || strings.ContainsAny(digits, "eE") {
		return text, scale
	}
	maxFrac := (9 - (len(intPart)+8)/9) * 9
	if maxFrac < 0 {
		maxFrac = 0
	}
	if scale <= maxFrac {
		return text, scale
	}
	if len(frac) > maxFrac {
		frac = frac[:maxFrac]
	}
	out := intPart
	if frac != "" {
		out += "." + frac
	}
	if strings.HasPrefix(text, "-") {
		out = "-" + out
	}
	return out, maxFrac
}
