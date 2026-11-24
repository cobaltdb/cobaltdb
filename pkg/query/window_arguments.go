package query

import (
	"fmt"
	"math/big"
	"strings"
)

// MySQL's grammar takes NTILE's bucket count and LAG/LEAD's offset as a
// "stable integer": an unsigned integer literal, a placeholder or a
// variable, and anything else is a syntax error (NTILE(-1), LAG(v, 1.5),
// LAG(v, 1 + 1)); the value must then be a BIGINT (and NTILE's positive),
// and NTH_VALUE's row number a constant positive integer, else 1210
// "Incorrect arguments to ntile". They evaluated to NULL here.

// windowIntegerArgument checks argument idx of fn, which started at token
// start, against the stable integer grammar.
func (p *Parser) windowIntegerArgument(fn string, idx, start int) error {
	switch {
	case fn == "NTILE" && idx == 0, (fn == "LAG" || fn == "LEAD") && idx == 1:
	default:
		return nil
	}
	tok := p.tokens[start]
	ok := false
	switch tok.Type {
	case TokenNumber:
		ok = isDecimalDigits(tok.Literal) && unsignedLiteralFits(tok.Literal)
	case TokenQuestion:
		ok = true
	case TokenIdentifier:
		ok = !tok.Quoted // a variable
	}
	if !ok {
		return syntaxErrorAt(fmt.Errorf("syntax error: %s takes an integer", strings.ToLower(fn)), p.input, tok)
	}
	if p.pos != start+1 {
		return syntaxErrorAt(fmt.Errorf("syntax error: %s takes an integer", strings.ToLower(fn)), p.input, p.tokens[start+1])
	}
	return nil
}

func isDecimalDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// unsignedLiteralFits reports an integer literal of at most BIGINT
// UNSIGNED's range (larger ones are DECIMAL literals in MySQL's grammar).
func unsignedLiteralFits(digits string) bool {
	n, ok := new(big.Int).SetString(digits, 10)
	return ok && n.IsUint64()
}

// errWindowArguments is MySQL's 1210 for a window function's argument.
func errWindowArguments(fn string) error {
	return fmt.Errorf("Incorrect arguments to %s", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (1210)
}

// windowArgumentValues checks the constant arguments of NTILE, LAG, LEAD
// and NTH_VALUE as MySQL does when it resolves them.
func windowArgumentValues(fn string, args []Expression) error {
	var arg Expression
	switch {
	case fn == "NTILE" && len(args) > 0:
		arg = args[0]
	case (fn == "LAG" || fn == "LEAD") && len(args) > 1:
		arg = args[1]
	case fn == "NTH_VALUE" && len(args) > 1:
		arg = args[1]
	default:
		return nil
	}
	switch x := arg.(type) {
	case *PlaceholderExpr:
		return nil // checked when it has a value
	case *Identifier:
		if fn != "NTH_VALUE" || strings.HasPrefix(x.Name, "@") {
			return nil // a variable
		}
		return errWindowArguments(fn) // a column: not constant
	case *NumberLiteral:
		if !isDecimalDigits(x.Raw) {
			return errWindowArguments(fn) // 1.5, 2e0, 0x2
		}
		n, ok := new(big.Int).SetString(x.Raw, 10)
		if !ok || !n.IsInt64() || (fn != "LAG" && fn != "LEAD" && n.Sign() == 0) {
			return errWindowArguments(fn)
		}
		return nil
	case *StringLiteral, *NullLiteral, *UnaryExpr:
		return errWindowArguments(fn)
	}
	return nil
}
