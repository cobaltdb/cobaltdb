package engine

import (
	"math/big"
	"reflect"
	"regexp"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL types a placeholder by its context (8.0.22+): a string argument
// that is an operand of + - * / % DIV MOD next to a number is read as an
// integer when its text is a non-negative BIGINT ('5', ' 7', '7x', 'abc'
// as 0, '-0'), so `? + 1` with '5' is the BIGINT 6. PHP's PDO and other
// clients send every parameter as a string, which made such results
// DOUBLEs here (6.0 to a client that reads binary results). Other texts
// ('2.5', '-3', '1e3') stay strings, read as numbers by arithmetic.

var paramNumberPrefix = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?`)

// integerParamText is the BIGINT MySQL reads s as in an integer context,
// ok false when it reads it as a DECIMAL.
func integerParamText(s string) (int64, bool) {
	prefix := paramNumberPrefix.FindString(strings.TrimLeft(s, " \t\n\r"))
	if strings.ContainsAny(prefix, ".eE") {
		return 0, false
	}
	if prefix == "" {
		return 0, true // no number: 0
	}
	n, ok := new(big.Int).SetString(prefix, 10)
	if !ok || !n.IsInt64() || (n.Sign() < 0) {
		return 0, false
	}
	return n.Int64(), true
}

// decimalParamText is the DECIMAL MySQL reads s as when it is no
// non-negative BIGINT ('2.5', '-3', '1e3'): MySQL types such a parameter
// DECIMAL(65,30), so `? + 1` with '2.5' is 3.500000000000000000000000000000.
func decimalParamText(s string) (query.Decimal, bool) {
	prefix := paramNumberPrefix.FindString(strings.TrimLeft(s, " \t\n\r"))
	if prefix == "" {
		return "", false
	}
	if strings.HasSuffix(prefix, ".") {
		prefix += "0"
	}
	r, ok := new(big.Rat).SetString(prefix)
	if !ok {
		return "", false
	}
	return query.DecimalFromRat(r), true
}

// numericStringParams returns args with the string arguments of
// placeholders used as arithmetic operands converted to integers as
// MySQL reads them; args itself when there are none.
func numericStringParams(stmt query.Statement, args []interface{}) []interface{} {
	hasString := false
	for _, a := range args {
		if _, ok := a.(string); ok {
			hasString = true
			break
		}
	}
	if !hasString || stmt == nil {
		return args
	}
	var out []interface{}
	convert := func(e, other query.Expression) {
		ph, ok := e.(*query.PlaceholderExpr)
		if !ok || ph.Index < 0 || ph.Index >= len(args) {
			return
		}
		s, ok := args[ph.Index].(string)
		if !ok {
			return
		}
		var v interface{}
		if decimalLiteral(other) {
			// Next to a DECIMAL the parameter is DECIMAL(65,30) whatever
			// its text: '5' + 1.5 is 6.500000000000000000000000000000.
			d, ok := decimalParamText(s)
			if !ok {
				return
			}
			v = d
		} else if n, ok := integerParamText(s); ok {
			v = n
		} else if d, ok := decimalParamText(s); ok {
			v = d // DECIMAL(65,30), declaredResultTypesForArgs
		} else {
			return
		}
		if out == nil {
			out = append([]interface{}(nil), args...)
		}
		out[ph.Index] = v
	}
	convertAs := func(e query.Expression, as func(string) (interface{}, bool)) {
		ph, ok := e.(*query.PlaceholderExpr)
		if !ok || ph.Index < 0 || ph.Index >= len(args) {
			return
		}
		s, ok := args[ph.Index].(string)
		if !ok {
			return
		}
		v, ok := as(s)
		if !ok {
			return
		}
		if out == nil {
			out = append([]interface{}(nil), args...)
		}
		out[ph.Index] = v
	}
	operands := func(a, b query.Expression) {
		_, pa := a.(*query.PlaceholderExpr)
		_, pb := b.(*query.PlaceholderExpr)
		if pa && pb {
			return // two parameters: no number to derive a type from
		}
		convert(a, b)
		convert(b, a)
	}
	visitQueryNodes(reflect.ValueOf(stmt), map[uintptr]bool{}, func(n interface{}) {
		switch x := n.(type) {
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent:
				operands(x.Left, x.Right)
			}
		case *query.FunctionCall:
			switch strings.ToUpper(x.Name) {
			case "INTDIV", "MOD":
				if len(x.Args) == 2 {
					operands(x.Args[0], x.Args[1])
				}
			case "ROUND", "TRUNCATE":
				// The value is a DECIMAL: ROUND(?, 1) of '2.25' is 2.3,
				// of '7' is 7.0.
				if len(x.Args) > 0 {
					convertAs(x.Args[0], decimalParam)
				}
			case "ABS", "CEIL", "CEILING", "FLOOR":
				if len(x.Args) == 1 {
					convertAs(x.Args[0], doubleParam) // a DOUBLE: CEIL(?) of '2.1' is 3e0
				}
			}
		case *query.CastExpr:
			switch strings.ToUpper(x.TypeName) {
			case "SIGNED", "UNSIGNED", "INTEGER":
				convertAs(x.Expr, wholeDecimalParam) // CAST('3.7' AS SIGNED) of a parameter rounds: 4
			}
		}
	})
	if out == nil {
		return args
	}
	return out
}

// decimalLiteral reports a number literal written with a decimal point.
func decimalLiteral(e query.Expression) bool {
	if u, ok := e.(*query.UnaryExpr); ok && u.Operator == query.TokenMinus {
		e = u.Expr
	}
	n, ok := e.(*query.NumberLiteral)
	return ok && strings.Contains(n.Raw, ".") && !strings.ContainsAny(n.Raw, "eExX")
}

// decimalParam reads a parameter MySQL types DECIMAL(65,30).
func decimalParam(s string) (interface{}, bool) {
	d, ok := decimalParamText(s)
	return d, ok
}

// wholeDecimalParam is decimalParam for a text that is a number whole
// (spaces around it aside): CAST(? AS SIGNED) of '3.7x' reads the text
// as a string, 3 with warning 1292, as MySQL does.
func wholeDecimalParam(s string) (interface{}, bool) {
	t := strings.TrimSpace(s)
	if paramNumberPrefix.FindString(t) != t {
		return nil, false
	}
	return decimalParam(s)
}

// doubleParam reads a parameter MySQL types DOUBLE: its leading number.
func doubleParam(s string) (interface{}, bool) {
	prefix := paramNumberPrefix.FindString(strings.TrimLeft(s, " \t\n\r"))
	if prefix == "" {
		return float64(0), true
	}
	f, err := query.ParseDouble(prefix)
	return f, err == nil
}
