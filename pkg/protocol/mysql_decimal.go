package protocol

import (
	"math"
	"strconv"
	"strings"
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
// otherwise (nil when no column is).
func decimalScales(defs []mysqlColumnDefinition) []int {
	var scales []int
	for i, def := range defs {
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

// formatDecimals writes the NEWDECIMAL values of row with their column's
// scale, rounding half away from zero.
func formatDecimals(row []interface{}, scales []int) {
	for i, scale := range scales {
		if scale < 0 || i >= len(row) || row[i] == nil {
			continue
		}
		var f float64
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
		case string:
			parsed, err := strconv.ParseFloat(v, 64)
			if err != nil {
				continue
			}
			f = parsed
		default:
			continue
		}
		shift := math.Pow10(scale)
		r := math.Round(math.Abs(f)*shift) / shift
		if f < 0 {
			r = -r
		}
		s := strconv.FormatFloat(r, 'f', scale, 64)
		if strings.Trim(s, "-0.") == "" {
			s = strings.TrimPrefix(s, "-") // no negative zero
		}
		row[i] = s
	}
}
