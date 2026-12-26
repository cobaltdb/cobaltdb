package catalog

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// doubleCharColumnText is a DOUBLE value written to a CHAR/VARCHAR(n)
// column as MySQL's Field_str::store(double) writes it: my_gcvt in at most
// n characters (3221225470.5 into VARCHAR(8) is '3.2212e9', 1.0000001 '1',
// 1e-5 into VARCHAR(255) '0.00001'). A value that cannot fit keeps the
// number, refused (1406) in strict mode.
func doubleCharColumnText(expr query.Expression, col *ColumnDef, val interface{}, ctx *EvalContext) (string, bool) {
	f, ok := val.(float64)
	if n, isInt := val.(int64); isInt {
		// Rows hold whole doubles as integers: a DOUBLE column's -1000
		// is '-1e3' in a CHAR(4) column, a FLOAT column's 1e15 '1e15' in
		// a TEXT column (query.ApproximateExpr below tells a DOUBLE).
		f, ok = float64(n), true
	}
	if !ok || col == nil || col.SQLType == "" || expr == nil || ctx == nil {
		return "", false
	}
	if col.Type != "TEXT" {
		if !binaryStringColumn(col) || !doubleForText(expr, ctx) {
			return "", false
		}
		// BINARY(n) and VARBINARY(n) store a DOUBLE the same way
		// (Field_str::store): -2.5 into BINARY(3) is '-2' padded.
		l := declaredLimitsFor(col.SQLType)
		n := 0
		if l != nil && l.binaryLen > 0 {
			n = l.binaryLen
		} else if l != nil && l.bytesBinary && l.maxBytes > 0 {
			n = l.maxBytes
		}
		if n <= 0 {
			return "", false
		}
		text, tooWide := mysqlGcvt(f, n)
		if tooWide {
			if lenient, _ := lenientWrite(); !lenient {
				return "", false
			}
			noteWarning(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's message
		}
		return text, true
	}
	if !doubleForText(expr, ctx) {
		return "", false
	}
	if lobTextColumn(col) {
		return doubleLOBText(expr, f, ctx), true
	}
	l := declaredLimitsFor(col.SQLType)
	if l == nil || l.maxChars <= 0 || l.maxBytes > 0 || !columnStoresText(col) {
		return "", false
	}
	text, tooWide := mysqlGcvt(f, l.maxChars)
	if tooWide {
		if lenient, _ := lenientWrite(); !lenient {
			return "", false
		}
		// Outside strict mode (and with IGNORE) MySQL keeps what my_gcvt
		// wrote in n characters (-1000 into VARCHAR(3) is '-1e') and
		// warns 1265.
		noteWarning(fmt.Errorf("Data truncated for column '%s'", col.Name)) //nolint:staticcheck // MySQL's message
	}
	return text, true
}

// doubleForText reports a DOUBLE-typed expression, PI()'s fixed-decimal
// DOUBLEs included (MySQL stores PI() into CHAR(6) as '3.1416').
func doubleForText(expr query.Expression, ctx *EvalContext) bool {
	if query.ApproximateExpr(expr, ctx) {
		return true
	}
	_, pi := query.FixedDoubleDecimals(expr)
	return pi
}

// lobTextColumn reports a TEXT or BLOB type column (TINYTEXT ...
// LONGBLOB).
func lobTextColumn(col *ColumnDef) bool {
	base := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
		return true
	}
	return false
}

// MySQL's MAX_FLOAT_STR_LENGTH (FLT_DIG + 6) and MAX_DOUBLE_STR_LENGTH
// (DBL_DIG + 7).
const (
	maxFloatStrLength  = 12
	maxDoubleStrLength = 22
)

// doubleLOBText is a DOUBLE value written to a TEXT or BLOB column as
// MySQL writes it: a FLOAT or DOUBLE column copied in is its own text
// (Field_float::val_str, six digits: 1.2345678e-5 is '0.0000123457';
// Field_double::val_str, my_gcvt in 24 characters; FLOAT(M,D) at D
// decimals), any other value String::set_real's my_gcvt in 22 characters
// (FLOAT x * 1 is '1.2345678442216013e-5').
func doubleLOBText(expr query.Expression, f float64, ctx *EvalContext) string {
	table, column := "", ""
	switch x := expr.(type) {
	case *query.Identifier:
		column = x.Name
	case *query.QualifiedIdentifier:
		table, column = x.Table, x.Column
	}
	if column != "" {
		single, decimals := ctx.ColumnFloatText(table, column)
		switch {
		case decimals >= 0 && decimals < 31:
			return strconv.FormatFloat(f, 'f', decimals, 64)
		case single:
			text, _ := gcvt(f, maxFloatStrLength, true)
			return text
		}
		if col := ctx.columnNamed(table, column); col != nil && col.Type == "REAL" {
			text, _ := mysqlGcvt(f, maxDoubleStrLength+2)
			return text
		}
	}
	text, _ := mysqlGcvt(f, maxDoubleStrLength)
	return text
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
	return gcvt(x, width, false)
}

// gcvt is my_gcvt; single is MY_GCVT_ARG_FLOAT, which keeps at most
// FLT_DIG (6) significant digits.
func gcvt(x float64, width int, single bool) (text string, tooWide bool) {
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
	digits := width
	if single && digits > 6 {
		digits = 6
	}
	src, decpt := dtoaMode4(x, digits)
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
