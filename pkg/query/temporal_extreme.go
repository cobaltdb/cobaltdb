package query

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// GREATEST and LEAST with a temporal argument (a DATE/DATETIME/TIMESTAMP
// column, a temporal function or CAST) compare every argument as that
// type, as MySQL does, and return a value of it: GREATEST(d, 20240201) of a
// DATETIME d is '2024-02-01 00:00:00' (the number was returned), and
// LEAST(d, '2024-2-1') compared the strings and picked the wrong one.

// TemporalTypeEvaluator reports the temporal type of an expression
// (DATE, DATETIME, TIMESTAMP, TIME) given its value, "" for others.
type TemporalTypeEvaluator interface {
	TemporalType(e Expression, v interface{}) string
}

// TimeAsDatetimeEvaluator turns a TIME value into the date-time it is on
// the statement's day (CAST(time AS DATETIME)).
type TimeAsDatetimeEvaluator interface {
	TimeAsDatetime(v interface{}) (string, bool)
}

// temporalExtreme evaluates GREATEST/LEAST over temporal arguments; ok is
// false when no argument is temporal (or a TIME is mixed with dates).
func temporalExtreme(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	upper := strings.ToUpper(name)
	if (upper != "GREATEST" && upper != "LEAST") || len(args) < 2 || len(exprs) != len(args) {
		return nil, false
	}
	te, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return nil, false
	}
	cast, ok := ev.(TemporalCastEvaluator)
	if !ok {
		return nil, false
	}
	// A TIME beside a DATE/DATETIME is the date-time it is on the
	// statement's day, as MySQL compares them: GREATEST(DATE(d), TIME(d))
	// is today's date-time for a past d.
	if td, ok := ev.(TimeAsDatetimeEvaluator); ok {
		times, dates := false, false
		for i, e := range exprs {
			if args[i] == nil {
				continue
			}
			switch te.TemporalType(e, args[i]) {
			case "TIME":
				times = true
			case "DATE", "DATETIME", "TIMESTAMP":
				dates = true
			}
		}
		if times && dates {
			args = append([]interface{}(nil), args...)
			converted := append([]Expression(nil), exprs...)
			for i, e := range exprs {
				if args[i] != nil && te.TemporalType(e, args[i]) == "TIME" {
					if dt, ok := td.TimeAsDatetime(args[i]); ok {
						args[i] = dt
						converted[i] = &CastExpr{Expr: e, TypeName: "DATETIME"}
					}
				}
			}
			exprs = converted
		}
	}
	kind := ""
	fsp := 0
	first := -1 // the first temporal argument, which names the warnings
	for i, e := range exprs {
		if args[i] == nil {
			return nil, true // any NULL is NULL
		}
		k := te.TemporalType(e, args[i])
		switch k {
		case "":
			if _, isString := textArgument(args[i]); isString {
				if _, constant := e.(*StringLiteral); !constant {
					fsp = 6 // a string column's value may have any fraction
				} else {
					fsp = max(fsp, fractionDigits(args[i]))
				}
			}
			continue
		case "TIME":
			return nil, false
		case "TIMESTAMP":
			k = "DATETIME"
		}
		if k == "DATE" {
			if s, ok := textArgument(args[i]); ok && strings.Contains(strings.TrimSpace(s), " ") {
				k = "DATETIME"
			}
		}
		fsp = max(fsp, fractionDigits(args[i]))
		if kind != "DATETIME" {
			kind = k
		}
		if first < 0 {
			first = i
		}
	}
	if kind == "" {
		return nil, false
	}
	// A DATE next to strings and numbers stays a DATE: GREATEST(d,
	// 20250101123000) is 2025-01-01, as MySQL 8.4 returns it.
	if kind == "DATE" {
		fsp = 0
	}
	// Every argument is read as the type, zero dates and zero parts
	// included ('0000-00-00', '2024-00-05'). When one is no date ('abc',
	// 5), MySQL warns and compares the arguments' texts instead, returning
	// the one picked as written: LEAST(d, 5, 20230101) is '20230101',
	// LEAST(d, 'abc') the date.
	keys := make([]string, len(args))
	failed := false
	for i, a := range args {
		v, err := cast.EvalTemporalCast(a, kind, fsp)
		key, ok := textArgument(v)
		if err != nil || !ok {
			if key, ok = zeroPartsTemporalKey(a, kind, fsp); !ok {
				failed = true
				noteExtremeArgument(exprs, args, i, first, kind, ev)
				continue
			}
		}
		keys[i] = key
	}
	if failed && upper == "GREATEST" {
		// GREATEST still compares the dates, an argument that is no date
		// counting as the zero date, and writes the greatest with the
		// function's digits: a string or DOUBLE argument has six, a
		// DECIMAL its scale (GREATEST(d, 'abc') is '2024-01-31
		// 00:00:00.000000', GREATEST(d, 5) the date as it is).
		best := -1
		for i, key := range keys {
			if key != "" && (best < 0 || key > keys[best]) {
				best = i
			}
		}
		if best >= 0 {
			digits := fsp
			if kind == "DATETIME" {
				for i, a := range args {
					if _, hex := IsHexLiteral(exprs[i]); hex || te.TemporalType(exprs[i], a) != "" {
						continue // a hex literal has no digits
					}
					if scale, ok := decimalScaleOf(exprs[i], ev); ok {
						digits = max(digits, min(scale, 6))
					} else if _, isString := textArgument(a); isString {
						digits = 6
					} else if _, isFloat := a.(float64); isFloat {
						digits = 6
					}
				}
			}
			if v, err := cast.EvalTemporalCast(args[best], kind, digits); err == nil && v != nil {
				return v, true
			}
			return keys[best], true
		}
	}
	if failed {
		for i := range args {
			keys[i] = extremeText(exprs[i], args[i], ev)
		}
	}
	best := keys[0]
	for _, key := range keys[1:] {
		if (upper == "GREATEST" && key > best) || (upper == "LEAST" && key < best) {
			best = key
		}
	}
	return best, true
}

var zeroPartsTemporal = regexp.MustCompile(`^(\d{4})-(\d{2})-(\d{2})(?: (\d{2}:\d{2}:\d{2})(\.\d+)?)?$`)

// zeroPartsTemporalKey reads a date or date-time text with a zero month
// or day ('0000-00-00', '2024-00-05 10:00:00') as kind (DATE or
// DATETIME, fsp digits), which GREATEST/LEAST compare as MySQL's fuzzy
// dates do; such values are no date to a CAST.
func zeroPartsTemporalKey(v interface{}, kind string, fsp int) (string, bool) {
	s, ok := textArgument(v)
	if !ok {
		return "", false
	}
	m := zeroPartsTemporal.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return "", false
	}
	month, _ := strconv.Atoi(m[2])
	day, _ := strconv.Atoi(m[3])
	if month > 12 || day > 31 || (month != 0 && day != 0) {
		return "", false
	}
	key := m[1] + "-" + m[2] + "-" + m[3]
	if kind != "DATETIME" {
		return key, true
	}
	clock := m[4]
	if clock == "" {
		clock = "00:00:00"
	}
	key += " " + clock
	if fsp > 0 {
		frac := strings.TrimPrefix(m[5], ".")
		frac = (frac + strings.Repeat("0", fsp))[:fsp]
		key += "." + frac
	}
	return key, true
}

// WarningRowEvaluator gives the row number a warning names ("at row n").
type WarningRowEvaluator interface {
	WarningRowNumber() int
}

// noteExtremeArgument records MySQL's 1292 for a GREATEST/LEAST argument
// that is no date, naming the first temporal argument when it is a
// column: "Incorrect date value: '5' for column 'd' at row 1".
func noteExtremeArgument(exprs []Expression, args []interface{}, i, first int, kind string, ev Evaluator) {
	n, ok := ev.(ConversionNoter)
	if !ok || first < 0 {
		return
	}
	var column string
	switch x := exprs[first].(type) {
	case *Identifier:
		column = x.Name
	case *QualifiedIdentifier:
		column = x.Column
	default:
		return
	}
	row := 1
	if r, ok := ev.(WarningRowEvaluator); ok {
		row = r.WarningRowNumber()
	}
	n.NoteConversion(fmt.Errorf("Incorrect %s value: '%s' for column '%s' at row %d", strings.ToLower(kind), extremeText(exprs[i], args[i], ev), column, row)) //nolint:staticcheck // MySQL's message (1292)
}

// extremeText is an argument's text in a string comparison.
func extremeText(e Expression, v interface{}, ev Evaluator) string {
	switch x := StringContextText(e, v, ev).(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return MySQLDoubleText(x)
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}

// fractionDigits counts the fractional second digits of a temporal text.
func fractionDigits(v interface{}) int {
	s, ok := textArgument(v)
	if !ok {
		return 0
	}
	s = strings.TrimSpace(s)
	if i := strings.LastIndexByte(s, '.'); i >= 0 && strings.Contains(s, ":") {
		return min(len(s)-i-1, 6)
	}
	return 0
}

// temporalJSONText is a temporal value as MySQL writes it in JSON: a date
// as is, a date-time or time with six fractional digits, as a JSON string.
func temporalJSONText(v interface{}) (string, bool) {
	s := strings.TrimSpace(fmt.Sprint(v))
	if s == "" {
		return "", false
	}
	if strings.Contains(s, ":") {
		whole, frac, _ := strings.Cut(s, ".")
		if len(frac) < 6 {
			frac += strings.Repeat("0", 6-len(frac))
		}
		s = whole + "." + frac[:6]
	}
	return `"` + s + `"`, true
}

// mixedTemporalExtreme reports GREATEST/LEAST arguments mixing a
// DATE/DATETIME/TIMESTAMP column or cast with a non-temporal argument:
// MySQL's result is then a string, a DOUBLE in arithmetic
// (GREATEST(2.5, d) + 0 is 20240131000000, no DECIMAL digit).
func mixedTemporalExtreme(args []Expression, ev Evaluator) bool {
	tt, ok := ev.(TemporalTypeEvaluator)
	if !ok {
		return false
	}
	date, other := false, false
	for _, a := range args {
		if _, null := a.(*NullLiteral); null {
			continue
		}
		typ := ""
		if kind, _, isCast := temporalCastKind(a); isCast {
			typ = kind
		} else if isColumnRef(a) {
			typ = tt.TemporalType(a, "")
		}
		switch typ {
		case "DATE", "DATETIME", "TIMESTAMP":
			date = true
		case "TIME":
			return false
		default:
			other = true
		}
	}
	return date && other
}

// mixedExtremeNumber is the DOUBLE MySQL reads a GREATEST/LEAST of a
// date and a non-temporal argument as (mixedTemporalExtreme): the chosen
// date's number, 0 for a value that names no date.
func mixedExtremeNumber(ev Evaluator, e Expression, v interface{}) (interface{}, bool) {
	fc, ok := e.(*FunctionCall)
	if !ok || v == nil || !isTextValue(v) {
		return nil, false
	}
	if n := strings.ToUpper(fc.Name); n != "GREATEST" && n != "LEAST" {
		return nil, false
	}
	if !mixedTemporalExtreme(fc.Args, ev) {
		return nil, false
	}
	te, ok := ev.(TemporalNumberEvaluator)
	if !ok {
		return nil, false
	}
	return te.TemporalNumber(e, v)
}

// mixedExtremeInList is such a GREATEST/LEAST IN a list holding numbers:
// each number compares with its DOUBLE, each string with its text
// (GREATEST(2.5, d) IN (2024, 1) is false, IN (20240131000000, 'x')
// true).
func mixedExtremeInList(ev Evaluator, e *InExpr, val interface{}) (interface{}, bool, error) {
	if e.Subquery != nil || e.Compare != 0 || len(e.List) == 0 {
		return nil, false, nil
	}
	n, ok := mixedExtremeNumber(ev, e.Expr, val)
	if !ok {
		return nil, false, nil
	}
	list := make([]interface{}, len(e.List))
	number := false
	for i, item := range e.List {
		v, err := item.Evaluate(ev)
		if err != nil {
			return nil, true, err
		}
		list[i] = v
		if isGoNumber(v) {
			number = true
		}
	}
	if !number {
		return nil, false, nil
	}
	sawNull := false
	for _, v := range list {
		if v == nil {
			sawNull = true
			continue
		}
		left := val
		if isGoNumber(v) {
			left = n
		}
		eq, err := ev.EvalBinaryExpr(left, v, TokenEq)
		if err != nil {
			return nil, true, err
		}
		switch b := eq.(type) {
		case nil:
			sawNull = true
		case bool:
			if b {
				return !e.Not, true, nil
			}
		}
	}
	if sawNull {
		return nil, true, nil
	}
	return e.Not, true, nil
}
