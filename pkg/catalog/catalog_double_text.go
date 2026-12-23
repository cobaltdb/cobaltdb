package catalog

import (
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// doubleCharColumnText is a DOUBLE value written to a CHAR/VARCHAR(n)
// column as MySQL's Field_str::store(double) writes it: my_gcvt in at most
// n characters (3221225470.5 into VARCHAR(8) is '3.2212e9', 1.0000001 '1',
// 1e-5 into VARCHAR(255) '0.00001'). A value that cannot fit keeps the
// number, refused (1406) or cut by the usual checks.
func doubleCharColumnText(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) (string, bool) {
	f, ok := val.(float64)
	if !ok || col == nil || col.Type != "TEXT" || col.SQLType == "" || expr == nil || ctx == nil {
		return "", false
	}
	l := declaredLimitsFor(col.SQLType)
	if l == nil || l.maxChars <= 0 || l.maxBytes > 0 || !columnStoresText(col) {
		return "", false
	}
	if !query.ApproximateExpr(expr, ctx) {
		return "", false
	}
	text, tooWide := mysqlGcvt(f, l.maxChars)
	if tooWide {
		return "", false
	}
	return text, true
}

// maxDecptForFFormat is MySQL's MAX_DECPT_FOR_F_FORMAT (DBL_DIG).
const maxDecptForFFormat = 15

// dtoaDigits is dtoa's result: significant digits without trailing zeros
// and the decimal point's position (digits "15", decpt 2 is 15; decpt 0
// is 0.15).
func dtoaDigits(text string) (string, int) {
	// text is strconv's 'e' form: d[.ddd]e±xx.
	mant, exp, _ := strings.Cut(text, "e")
	e, _ := strconv.Atoi(exp)
	digits := strings.Replace(mant, ".", "", 1)
	digits = strings.TrimRight(digits, "0")
	if digits == "" {
		return "0", 1
	}
	return digits, e + 1
}

// dtoaMode4 is dtoa(x, 4, n): at most n significant digits, fewer when a
// shorter string reads back as x.
func dtoaMode4(x float64, n int) (string, int) {
	if n < 1 {
		n = 1
	}
	digits, decpt := dtoaDigits(strconv.FormatFloat(math.Abs(x), 'e', -1, 64))
	if len(digits) <= n {
		return digits, decpt
	}
	return dtoaDigits(strconv.FormatFloat(math.Abs(x), 'e', n-1, 64))
}

// dtoaMode5 is dtoa(x, 5, k): digits through k places after the point,
// fewer when a shorter string reads back as x; "" when nothing is left.
func dtoaMode5(x float64, k int) (string, int) {
	digits, decpt := dtoaDigits(strconv.FormatFloat(math.Abs(x), 'e', -1, 64))
	if len(digits)-decpt <= k {
		return digits, decpt
	}
	f := strconv.FormatFloat(math.Abs(x), 'f', k, 64)
	intPart, frac, _ := strings.Cut(f, ".")
	all := strings.TrimLeft(intPart+frac, "0")
	if all = strings.TrimRight(all, "0"); all == "" {
		return "", 0
	}
	// The position of the point: the integer part's digits, less the
	// leading zeros of the fraction when the integer part is 0.
	if strings.TrimLeft(intPart, "0") != "" {
		return all, len(strings.TrimLeft(intPart, "0"))
	}
	return all, -(len(frac) - len(strings.TrimLeft(frac, "0")))
}

// mysqlGcvt is MySQL's my_gcvt for a DOUBLE: x written in at most width
// characters, in the 'f' or 'e' format that keeps the most digits; tooWide
// when even that does not fit (Field_str::store(double) then warns 1406 /
// 1265).
func mysqlGcvt(x float64, width int) (text string, tooWide bool) {
	if math.IsInf(x, 0) || math.IsNaN(x) {
		return "0", true
	}
	var b strings.Builder
	dend := width
	put := func(c byte) {
		if b.Len() < dend {
			b.WriteByte(c)
		}
	}
	sign := x < 0 || (x == 0 && math.Signbit(x))
	if x < 0 {
		width--
	}
	src, decpt := dtoaMode4(x, width)
	length := len(src)
	expLen := 1
	if decpt >= 101 || decpt <= -99 {
		expLen++
	}
	if decpt >= 11 || decpt <= -9 {
		expLen++
	}
	var f int
	switch {
	case decpt <= 0:
		f = length - decpt + 2
	case decpt < length:
		f = length + 1
	default:
		f = decpt
	}
	haveSpace := f <= width
	forceE := decpt <= 0 && width <= 2-decpt && width >= 3+expLen
	if (haveSpace || ((decpt <= width && (decpt >= -1 || (decpt == -2 && (length > 1 || !forceE)))) && !forceE)) &&
		(!haveSpace || (decpt >= -maxDecptForFFormat+1 && (decpt <= maxDecptForFFormat || length > decpt))) {
		// 'f' format
		if decpt < length {
			width--
		}
		if decpt <= 0 {
			width -= 1 - decpt
		}
		if width < length {
			if width < decpt {
				tooWide = true
				width = decpt
			}
			src, decpt = dtoaMode5(x, width-decpt)
			length = len(src)
		}
		if length == 0 {
			return "0", tooWide // underflow
		}
		if sign {
			put('-')
		}
		if decpt <= 0 {
			put('0')
			put('.')
			for ; decpt < 0; decpt++ {
				put('0')
			}
		}
		i := 1
		for ; i <= length; i++ {
			put(src[i-1])
			if i == decpt && i < length {
				put('.')
			}
		}
		for ; i <= decpt; i++ {
			put('0')
		}
		return b.String(), tooWide
	}
	// 'e' format
	decptSign := false
	decpt--
	if decpt < 0 {
		decpt = -decpt
		width--
		decptSign = true
	}
	width -= 1 + expLen
	if length > 1 {
		width--
	}
	if width <= 0 {
		tooWide = true
		width = 0
	}
	if width < length {
		src, decpt = dtoaMode4(x, width)
		length = len(src)
		if decpt--; decpt < 0 {
			decpt = -decpt
		}
	}
	if sign {
		put('-')
	}
	put(src[0])
	if length > 1 {
		put('.')
		for i := 1; i < length; i++ {
			put(src[i])
		}
	}
	put('e')
	if decptSign {
		put('-')
	}
	if decpt >= 100 {
		put(byte('0' + decpt/100))
		decpt %= 100
		put(byte('0' + decpt/10))
	} else if decpt >= 10 {
		put(byte('0' + decpt/10))
	}
	put(byte('0' + decpt%10))
	return b.String(), tooWide
}
