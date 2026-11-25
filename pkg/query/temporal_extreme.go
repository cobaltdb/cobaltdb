package query

import (
	"fmt"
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
	kind := ""
	fsp := 0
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
	}
	if kind == "" {
		return nil, false
	}
	if kind == "DATE" {
		// A DATE next to strings and numbers stays a DATE.
		for i, e := range exprs {
			if te.TemporalType(e, args[i]) == "" {
				if _, isString := textArgument(args[i]); !isString {
					kind = "DATETIME"
				}
			}
		}
	}
	if kind == "DATE" {
		fsp = 0
	}
	// A value that is no date ('abc') is not picked: MySQL returns the
	// other arguments' extreme (with a warning).
	var best string
	found := false
	for _, a := range args {
		v, err := cast.EvalTemporalCast(a, kind, fsp)
		key, ok := textArgument(v)
		if err != nil || !ok {
			continue
		}
		if !found || (upper == "GREATEST" && key > best) || (upper == "LEAST" && key < best) {
			best, found = key, true
		}
	}
	if !found {
		return nil, true
	}
	return best, true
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
