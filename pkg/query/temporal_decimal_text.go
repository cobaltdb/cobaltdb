package query

import (
	"math/big"
	"strings"
)

// TemporalColumnEvaluator is implemented by evaluators that know a
// column's declared DATE, DATETIME(n), TIMESTAMP(n) or TIME(n) type ("" for
// other columns).
type TemporalColumnEvaluator interface {
	ColumnTemporalType(table, column string) string
}

// temporalStoredFrac is the fraction MySQL's decimal value of + - * over
// a DATE, DATETIME, TIMESTAMP or TIME operand holds (temporal true when
// one takes part): date2my_decimal gives such a value six digits when it
// has microseconds and none otherwise, so a string column stores
// DATETIME(3) + 0 as '20240229123000.123000' while a SELECT shows its
// three decimals. Operands of other kinds count as internalDecimalFrac.
// A temporal column whose value cannot be read here (INSERT ... SELECT
// converts the query's results) counts as six digits when micro is set,
// and unknown reports that it took part.
func temporalStoredFrac(e Expression, ev Evaluator, depth int, micro bool) (frac int, temporal, unknown, ok bool) {
	if depth > maxExactDecimalDepth {
		return 0, false, false, false
	}
	switch x := e.(type) {
	case *AliasExpr:
		return temporalStoredFrac(x.Expr, ev, depth+1, micro)
	case *BinaryExpr:
		switch x.Operator {
		case TokenPlus, TokenMinus, TokenStar:
			fa, ta, ua, ok := temporalStoredFrac(x.Left, ev, depth+1, micro)
			if !ok {
				return 0, false, false, false
			}
			fb, tb, ub, ok := temporalStoredFrac(x.Right, ev, depth+1, micro)
			if !ok {
				return 0, false, false, false
			}
			if x.Operator == TokenStar {
				return fa + fb, ta || tb, ua || ub, true
			}
			return max(fa, fb), ta || tb, ua || ub, true
		}
	case *Identifier, *QualifiedIdentifier:
		if f, temporal, unknown, ok := temporalColumnFrac(e, ev, micro); ok {
			return f, temporal, unknown, true
		}
	}
	f, ok := internalDecimalFrac(e, ev, depth)
	return f, false, false, ok
}

// temporalColumnFrac is temporalStoredFrac of a column; ok is false for
// columns of other types.
func temporalColumnFrac(e Expression, ev Evaluator, micro bool) (frac int, temporal, unknown, ok bool) {
	if te, isTemporal := ev.(TemporalTypeEvaluator); isTemporal {
		if v, err := e.Evaluate(ev); err == nil && v != nil {
			switch te.TemporalType(e, v) {
			case "DATE":
				return 0, true, false, true
			case "DATETIME", "TIMESTAMP", "TIME":
				s, isText := v.(string)
				if st, isStringer := v.(interface{ String() string }); !isText && isStringer {
					s, isText = st.String(), true
				}
				if !isText {
					return 0, false, false, false
				}
				if _, f, found := strings.Cut(s, "."); found && strings.Trim(f, "0") != "" {
					return 6, true, false, true
				}
				return 0, true, false, true
			}
		}
	}
	ce, isTyped := ev.(TemporalColumnEvaluator)
	if !isTyped {
		return 0, false, false, false
	}
	var typ string
	switch x := e.(type) {
	case *Identifier:
		typ = ce.ColumnTemporalType("", x.Name)
	case *QualifiedIdentifier:
		typ = ce.ColumnTemporalType(x.Table, x.Column)
	}
	typ = strings.ToUpper(strings.TrimSpace(typ))
	base, fsp, _ := strings.Cut(typ, "(")
	switch strings.TrimSpace(base) {
	case "DATE":
		return 0, true, false, true
	case "DATETIME", "TIMESTAMP", "TIME":
		if fsp == "" || strings.HasPrefix(fsp, "0") {
			return 0, true, false, true // no fraction to hold
		}
		if micro {
			return 6, true, true, true
		}
		return 0, true, true, true
	}
	return 0, false, false, false
}

// temporalArithmeticText is v, the value of + - * over a temporal
// operand, as a string column stores it (temporalStoredFrac). Where a
// temporal column's value is not at hand, it had microseconds when v has
// more fraction digits than the other operands give.
func temporalArithmeticText(e Expression, v interface{}, ev Evaluator) (string, bool) {
	frac, temporal, unknown, ok := temporalStoredFrac(e, ev, 0, false)
	if !ok || !temporal {
		return "", false
	}
	var r *big.Rat
	switch x := v.(type) {
	case Decimal:
		r = x.Rat()
	case float64:
		text, ok := DecimalFloatText(x, 6)
		if !ok {
			return "", false
		}
		r, _ = new(big.Rat).SetString(text)
	case int64:
		r = new(big.Rat).SetInt64(x)
	case int:
		r = new(big.Rat).SetInt64(int64(x))
	}
	if r == nil {
		return "", false
	}
	if unknown && ratFracDigits(r) > frac {
		if f, _, _, ok := temporalStoredFrac(e, ev, 0, true); ok {
			frac = f
		}
	}
	return r.FloatString(frac), true
}
