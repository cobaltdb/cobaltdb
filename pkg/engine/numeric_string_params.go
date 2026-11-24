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
	convert := func(e query.Expression) {
		ph, ok := e.(*query.PlaceholderExpr)
		if !ok || ph.Index < 0 || ph.Index >= len(args) {
			return
		}
		s, ok := args[ph.Index].(string)
		if !ok {
			return
		}
		n, ok := integerParamText(s)
		if !ok {
			return
		}
		if out == nil {
			out = append([]interface{}(nil), args...)
		}
		out[ph.Index] = n
	}
	operands := func(a, b query.Expression) {
		_, pa := a.(*query.PlaceholderExpr)
		_, pb := b.(*query.PlaceholderExpr)
		if pa && pb {
			return // two parameters: no number to derive a type from
		}
		convert(a)
		convert(b)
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
			}
		}
	})
	if out == nil {
		return args
	}
	return out
}
