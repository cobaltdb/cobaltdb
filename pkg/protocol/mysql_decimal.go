package protocol

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// DECIMAL result columns. MySQL sends DECIMAL(p,s) as NEWDECIMAL with s
// decimals and every value written with exactly s digits after the point
// ("2.50"); drivers return them as exact strings (Node's mysql2,
// Connector/J's BigDecimal) and ORMs compare them that way. The engine
// stores DECIMAL as a float, which went out as a DOUBLE (2.5).

// decimalPrecisionScale reads DECIMAL(p,s); MySQL's default is (10,0).
func decimalPrecisionScale(sqlType string) (precision, scale int) {
	precision = 10
	_, args, ok := strings.Cut(sqlType, "(")
	if !ok {
		return precision, 0
	}
	args = strings.TrimSuffix(strings.TrimSpace(args), ")")
	p, s, _ := strings.Cut(args, ",")
	if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil && n > 0 && n <= 65 {
		precision = n
	}
	if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil && n >= 0 && n <= 30 {
		scale = n
	}
	return precision, scale
}

// decimalScales returns each column's scale when it is NEWDECIMAL, -1
// otherwise (nil when no column is). A BIT column is marked by
// bitWidthScale (below -1), so formatDecimals writes its values as bytes.
func decimalScales(defs []mysqlColumnDefinition) []int {
	var scales []int
	for i, def := range defs {
		if def.typ == MySQLTypeBit {
			if scales == nil {
				scales = make([]int, len(defs))
				for j := range scales {
					scales[j] = -1
				}
			}
			scales[i] = bitWidthScale(int(def.length))
			continue
		}
		if def.typ != MySQLTypeNewDecimal {
			continue
		}
		if scales == nil {
			scales = make([]int, len(defs))
			for j := range scales {
				scales[j] = -1
			}
		}
		scales[i] = int(def.decimals)
	}
	return scales
}

// floatPrecisionScale reads FLOAT(M,D)/DOUBLE(M,D); ok is false without
// both arguments.
func floatPrecisionScale(sqlType string) (m, d int, ok bool) {
	_, args, found := strings.Cut(sqlType, "(")
	if !found {
		return 0, 0, false
	}
	args = strings.TrimSuffix(strings.TrimSpace(args), ")")
	ms, ds, two := strings.Cut(args, ",")
	if !two {
		return 0, 0, false
	}
	m, errM := strconv.Atoi(strings.TrimSpace(ms))
	d, errD := strconv.Atoi(strings.TrimSpace(ds))
	if errM != nil || errD != nil || m < 1 || m > 255 || d < 0 || d > 30 || d > m {
		return 0, 0, false
	}
	return m, d, true
}

// textFloatScales adds the fixed decimals of FLOAT(M,D)/DOUBLE(M,D)
// columns to scales for a text result, where MySQL writes such values with
// D digits (Dolibarr's double(24,8) prices read "10.50000000"). Binary
// results send the floating-point value itself.
func textFloatScales(scales []int, defs []mysqlColumnDefinition) []int {
	for i, def := range defs {
		if def.typ == MySQLTypeFloat && def.decimals >= 31 {
			// A FLOAT column: six significant digits (formatDecimals).
			if scales == nil {
				scales = make([]int, len(defs))
				for j := range scales {
					scales[j] = -1
				}
			}
			scales[i] = floatTextScale
			continue
		}
		if (def.typ != MySQLTypeDouble && def.typ != MySQLTypeFloat) || def.decimals >= 31 {
			continue
		}
		if scales == nil {
			scales = make([]int, len(defs))
			for j := range scales {
				scales[j] = -1
			}
		}
		scales[i] = int(def.decimals)
	}
	return scales
}

// bitWidthScale marks a BIT(bits) column in a scales slice: -1 minus its
// width in bytes.
func bitWidthScale(bits int) int {
	if bits < 1 {
		bits = 1
	}
	return -1 - (bits+7)/8
}

// bitColumnBits reads BIT(n); MySQL's default is BIT(1).
func bitColumnBits(sqlType string) int {
	_, args, ok := strings.Cut(sqlType, "(")
	if !ok {
		return 1
	}
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(args), ")")))
	if err != nil || n < 1 || n > 64 {
		return 1
	}
	return n
}

// bitBytes writes a BIT value as MySQL sends it: big-endian, width bytes.
func bitBytes(v interface{}, width int) (string, bool) {
	var u uint64
	switch x := v.(type) {
	case int64:
		u = uint64(x) // #nosec G115 -- BIT values are bit patterns
	case int:
		u = uint64(x) // #nosec G115 -- BIT values are bit patterns
	case uint64:
		u = x // BIT(64) values past BIGINT
	case bool:
		if x {
			u = 1
		}
	default:
		return "", false
	}
	b := make([]byte, width)
	for i := width - 1; i >= 0; i-- {
		b[i] = byte(u)
		u >>= 8
	}
	return string(b), true
}

// formatDecimals writes the NEWDECIMAL values of row with their column's
// scale, rounding half away from zero, and BIT values as bytes.
// floatTextScale marks a FLOAT column in a scales slice (BIT widths use
// -2 .. -9).
const floatTextScale = -1000

func formatDecimals(row []interface{}, scales []int) {
	for i, scale := range scales {
		if scale == floatTextScale {
			if i < len(row) {
				switch v := row[i].(type) {
				case float64:
					row[i] = query.MySQLFloatText(v)
				case int64: // a whole value reads back as an integer
					row[i] = query.MySQLFloatText(float64(v))
				}
			}
			continue
		}
		if scale < -1 && i < len(row) && row[i] != nil {
			if text, ok := bitBytes(row[i], -1-scale); ok {
				row[i] = text
			}
			continue
		}
		if scale < 0 || i >= len(row) || row[i] == nil {
			continue
		}
		var f float64
		if b, isBool := row[i].(bool); isBool {
			// A predicate's truth value in a DECIMAL column (IFNULL(a > 0,
			// 2.5)) is its number: 1.0 / 0.0.
			if b {
				row[i] = int64(1)
			} else {
				row[i] = int64(0)
			}
		}
		switch v := row[i].(type) {
		case int64:
			if scale == 0 {
				row[i] = strconv.FormatInt(v, 10)
				continue
			}
			row[i] = strconv.FormatInt(v, 10) + "." + strings.Repeat("0", scale)
			continue
		case float64:
			f = v
		case query.Decimal:
			// Exact: every digit, rounded to the scale as text.
			text, sc := wordLimitedDecimal(string(v), scale)
			if text, ok := query.FormatDecimalText(text, sc); ok {
				row[i] = text
			}
			continue
		case uint64:
			if text, ok := query.FormatDecimalText(strconv.FormatUint(v, 10), scale); ok {
				row[i] = text
			}
			continue
		case string:
			parsed, err := strconv.ParseFloat(v, 64)
			if err != nil {
				continue
			}
			f = parsed
		default:
			continue
		}
		// The shortest text rounded to the scale (DecimalFloatText):
		// rounding f * 10^scale was off by a unit past float64's digits.
		if text, ok := query.DecimalFloatText(f, scale); ok {
			row[i] = text
		}
	}
}

// yearColumns marks the YEAR columns of a text result set, or nil.
func yearColumns(defs []mysqlColumnDefinition) []bool {
	var cols []bool
	for i, def := range defs {
		if def.typ == MySQLTypeYear && def.flags&mysqlColumnFlagZerofill != 0 {
			if cols == nil {
				cols = make([]bool, len(defs))
			}
			cols[i] = true
		}
	}
	return cols
}

// formatYears writes YEAR values zero-filled to four digits, as MySQL
// sends them in text results (YEAR 0 is 0000).
func formatYears(row []interface{}, cols []bool) {
	for i := range cols {
		if !cols[i] || i >= len(row) {
			continue
		}
		if n, ok := row[i].(int64); ok && n >= 0 && n < 1000 {
			row[i] = fmt.Sprintf("%04d", n)
		}
	}
}

// zerofillColumns lists the ZEROFILL width of each column (nil when no
// column has one).
func zerofillColumns(defs []mysqlColumnDefinition) []int {
	var cols []int
	for i, def := range defs {
		if def.zerofill > 0 {
			if cols == nil {
				cols = make([]int, len(defs))
			}
			cols[i] = def.zerofill
		}
	}
	return cols
}

// formatZerofill pads the values of ZEROFILL columns with leading zeros to
// the column's width, as MySQL sends them in text results (INT ZEROFILL 42
// is 0000000042, DECIMAL(6,2) ZEROFILL 1.5 is 0001.50); values already as
// wide stay.
func formatZerofill(row []interface{}, widths []int) {
	for i, w := range widths {
		if w == 0 || i >= len(row) || row[i] == nil {
			continue
		}
		var s string
		switch v := row[i].(type) {
		case int64:
			s = strconv.FormatInt(v, 10)
		case uint64:
			s = strconv.FormatUint(v, 10)
		case string:
			s = v
		case []byte:
			s = string(v)
		default:
			s = fmt.Sprint(v)
		}
		if strings.HasPrefix(s, "-") || len(s) >= w {
			continue
		}
		row[i] = strings.Repeat("0", w-len(s)) + s
	}
}

// wordLimitedDecimal applies MySQL's decimal size, nine words of nine
// digits: a value whose integer part takes w words keeps at most
// (9 - w) * 9 fractional digits, cut off (decimal_mul's truncation), so a
// product with 46 integer digits shows 27 decimals of a scale of 30.
func wordLimitedDecimal(text string, scale int) (string, int) {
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
