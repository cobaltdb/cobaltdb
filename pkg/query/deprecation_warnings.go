package query

import (
	"strings"
)

// DeprecationWarning is a warning MySQL's parser raises for deprecated
// syntax (1287, 1681, 3719, 3720, 3778), with its code.
type DeprecationWarning struct {
	Code int
	Msg  string
}

func (w *DeprecationWarning) Error() string { return w.Msg }

const (
	msgDisplayWidth  = "Integer display width is deprecated and will be removed in a future release."
	msgZerofill      = "The ZEROFILL attribute is deprecated and will be removed in a future release. Use the LPAD function to zero-pad numbers, or store the formatted numbers in a CHAR column."
	msgFloatDigits   = "Specifying number of digits for floating point data types is deprecated and will be removed in a future release."
	msgUnsignedFixed = "UNSIGNED for decimal and floating point data types is deprecated and support for it will be removed in a future release."
	msgYear4         = "'YEAR(4)' is deprecated and will be removed in a future release. Please use YEAR instead"
	msgUTF8Alias     = "'utf8' is currently an alias for the character set UTF8MB3, but will be an alias for UTF8MB4 in a future release. Please consider using UTF8MB4 in order to be unambiguous."
	msgUTF8MB3       = "'utf8mb3' is deprecated and will be removed in a future release. Please use utf8mb4 instead"
	msgBinaryExpr    = "'BINARY expr' is deprecated and will be removed in a future release. Please use CAST instead"
	msgBinaryAttr    = "'BINARY as attribute of a type' is deprecated and will be removed in a future release. Please use a CHARACTER SET clause with _bin collation instead"
	msgNational      = "NATIONAL/NCHAR/NVARCHAR implies the character set UTF8MB3, which will be replaced by UTF8MB4 in a future release. Please consider using CHAR(x) CHARACTER SET UTF8MB4 in order to be unambiguous."
)

var (
	integerTypeWords = map[string]bool{"TINYINT": true, "SMALLINT": true, "MEDIUMINT": true, "INT": true,
		"INTEGER": true, "BIGINT": true, "INT1": true, "INT2": true, "INT3": true, "INT4": true, "INT8": true, "MIDDLEINT": true}
	floatTypeWords = map[string]bool{"FLOAT": true, "DOUBLE": true, "REAL": true, "FLOAT4": true, "FLOAT8": true}
	fixedTypeWords = map[string]bool{"DECIMAL": true, "DEC": true, "NUMERIC": true, "FIXED": true}
	// expressionWords precede a function call, never a column type.
	expressionWords = map[string]bool{"SELECT": true, "WHERE": true, "AND": true, "OR": true, "NOT": true,
		"ON": true, "WHEN": true, "THEN": true, "ELSE": true, "RETURN": true, "BY": true, "IN": true,
		"IS": true, "LIKE": true, "BETWEEN": true, "HAVING": true, "DISTINCT": true, "SET": true,
		"VALUES": true, "XOR": true, "DIV": true, "MOD": true, "CASE": true, "INTERVAL": true,
		"DEFAULT": true, "IF": true, "WHILE": true, "UNTIL": true, "ALL": true, "ANY": true, "SOME": true}
)

// textTypeWords are the character types BINARY may follow as an
// attribute.
var textTypeWords = map[string]bool{"CHAR": true, "VARCHAR": true, "TEXT": true, "TINYTEXT": true,
	"MEDIUMTEXT": true, "LONGTEXT": true}

// binaryOperator reports whether toks[i], BINARY, is the BINARY operator:
// it starts an operand (after SELECT, an operator, a comma or an opening
// parenthesis) and is not a type name (CONVERT(x, BINARY)).
func binaryOperator(toks []Token, i int) bool {
	if i == 0 || i+1 >= len(toks) || toks[i+1].Type == TokenRParen || toks[i+1].Type == TokenComma || toks[i+1].Type == TokenEOF {
		return false
	}
	p := toks[i-1]
	if p.Type == TokenString || p.Quoted {
		return false
	}
	switch strings.ToUpper(p.Literal) {
	case "(", ",", "=", "<", ">", "<=", ">=", "<>", "!=", "<=>", "+", "-", "*", "/", "%", "||", "&&", "|", "&", "^", "!", "~",
		"SELECT", "WHERE", "AND", "OR", "NOT", "XOR", "ON", "WHEN", "THEN", "ELSE", "BY", "HAVING", "DISTINCT",
		"LIKE", "BETWEEN", "IN", "RETURN", "DO", "CASE", "IS", "ALL":
		return true
	}
	return false
}

// DeprecationWarnings lists the deprecation warnings MySQL's parser gives
// for sql, in statement order: character set utf8/utf8mb3 names and
// utf8mb3 collations and the BINARY operator anywhere (3719, 1287, 3778),
// and, when types is set (statements declaring columns, parameters or
// variables), BINARY as a type attribute (1287), NATIONAL types (3720),
// ZEROFILL, integer display widths, floating point digits, UNSIGNED on
// DECIMAL and floating point types (1681) and YEAR(4) (1287).
// Computed from the text, so a cached parse still warns.
func DeprecationWarnings(sql string, types bool) []error {
	if len(sql) > maxSQLInputBytes {
		return nil
	}
	upper := strings.ToUpper(sql)
	charsets := strings.Contains(upper, "UTF8") || strings.Contains(upper, "NCHAR") || strings.Contains(upper, "NATIONAL") ||
		strings.Contains(upper, "BINARY")
	typeHints := types && (strings.Contains(upper, "(") || strings.Contains(upper, "ZEROFILL") ||
		strings.Contains(upper, "UNSIGNED") || strings.Contains(upper, "NATIONAL") || strings.Contains(upper, "NCHAR") ||
		strings.Contains(upper, "NVARCHAR"))
	if !charsets && !typeHints {
		return nil
	}
	toks, err := Tokenize(sql)
	if err != nil {
		return nil
	}
	word := func(i int) string {
		if i < 0 || i >= len(toks) || toks[i].Type == TokenString || toks[i].Quoted {
			return ""
		}
		return strings.ToUpper(toks[i].Literal)
	}
	name := func(i int) string { // a character set or collation name, as written
		if i < 0 || i >= len(toks) {
			return ""
		}
		return strings.ToLower(toks[i].Literal)
	}
	columnNameBefore := func(i int) bool {
		if i < 0 {
			return false
		}
		t := toks[i]
		if t.Type == TokenIdentifier || t.Quoted {
			return true
		}
		w := strings.ToUpper(t.Literal)
		if w == "" || expressionWords[w] || !(w[0] >= 'A' && w[0] <= 'Z' || w[0] == '_') {
			return false
		}
		return t.Type != TokenString && t.Type != TokenNumber
	}
	var out []error
	add := func(code int, msg string) { out = append(out, &DeprecationWarning{Code: code, Msg: msg}) }
	charset := func(i int) {
		switch name(i) {
		case "utf8":
			add(3719, msgUTF8Alias)
		case "utf8mb3":
			add(1287, msgUTF8MB3)
		}
	}
	collation := func(i int) {
		n := name(i)
		if strings.HasPrefix(n, "utf8_") {
			n = "utf8mb3_" + n[len("utf8_"):]
		}
		if strings.HasPrefix(n, "utf8mb3_") {
			add(3778, "'"+n+"' is a collation of the deprecated character set UTF8MB3. Please consider using UTF8MB4 with an appropriate collation instead.")
		}
	}
	skipEq := func(i int) int {
		if i < len(toks) && toks[i].Type == TokenEq {
			return i + 1
		}
		return i
	}
	// attrs scans a type's attributes up to the column's end: ZEROFILL
	// and UNSIGNED as written there.
	attrs := func(i int) (zerofill, unsigned bool) {
		depth := 0
		for ; i < len(toks); i++ {
			switch toks[i].Type {
			case TokenLParen:
				depth++
			case TokenRParen:
				if depth == 0 {
					return
				}
				depth--
			case TokenComma:
				if depth == 0 {
					return
				}
			}
			switch word(i) {
			case "ZEROFILL":
				zerofill = true
			case "UNSIGNED":
				unsigned = true
			case "DEFAULT", "COMMENT", "AS", "GENERATED", "CHECK", "REFERENCES", "COLLATE", "NOT", "NULL",
				"PRIMARY", "UNIQUE", "KEY", "AUTO_INCREMENT", "ON":
				if depth == 0 {
					return
				}
			}
		}
		return
	}
	for i := 0; i < len(toks); i++ {
		w := word(i)
		switch {
		case charsets && (w == "CHARSET" || w == "CHARACTER" && word(i+1) == "SET" || w == "CHAR" && word(i+1) == "SET"):
			j := i + 1
			if w != "CHARSET" {
				j++
			}
			charset(skipEq(j))
		case charsets && w == "NAMES" && word(i-1) == "SET":
			charset(i + 1)
		case charsets && w == "USING" && i+1 < len(toks) && toks[i+1].Type != TokenLParen:
			charset(i + 1)
		case charsets && w == "COLLATE":
			collation(skipEq(i + 1))
		case (w == "NATIONAL" || w == "NCHAR") && word(i-1) == "AS" && word(i-2) != "" && i+1 < len(toks) &&
			(toks[i+1].Type == TokenRParen || toks[i+1].Type == TokenLParen || word(i+1) == "CHAR"):
			add(3720, msgNational) // CAST(x AS NCHAR)
		case w == "BINARY" && binaryOperator(toks, i):
			add(1287, msgBinaryExpr)
		case w == "BINARY" && types && i > 0 && (toks[i-1].Type == TokenRParen || textTypeWords[word(i-1)]):
			add(1287, msgBinaryAttr) // CHAR(3) BINARY, TEXT BINARY
		case !typeHints:
		case (w == "NATIONAL" || w == "NCHAR" || w == "NVARCHAR") && columnNameBefore(i-1):
			add(3720, msgNational)
		case integerTypeWords[w] && columnNameBefore(i-1):
			zerofill, _ := attrs(i + 1)
			width := i+3 < len(toks) && toks[i+1].Type == TokenLParen && toks[i+2].Type == TokenNumber && toks[i+3].Type == TokenRParen
			if zerofill {
				add(1681, msgZerofill)
			}
			if width {
				add(1681, msgDisplayWidth)
			}
		case (floatTypeWords[w] || fixedTypeWords[w]) && columnNameBefore(i-1):
			j := i + 1
			if w == "DOUBLE" && word(j) == "PRECISION" {
				j++
			}
			zerofill, unsigned := attrs(j)
			digits := floatTypeWords[w] && j+4 < len(toks) && toks[j].Type == TokenLParen && toks[j+1].Type == TokenNumber &&
				toks[j+2].Type == TokenComma && toks[j+3].Type == TokenNumber && toks[j+4].Type == TokenRParen
			if zerofill {
				add(1681, msgZerofill)
			}
			if digits {
				add(1681, msgFloatDigits)
			}
			if unsigned {
				add(1681, msgUnsignedFixed)
			}
		case w == "YEAR" && columnNameBefore(i-1) && i+3 < len(toks) && toks[i+1].Type == TokenLParen &&
			toks[i+2].Type == TokenNumber && toks[i+2].Literal == "4" && toks[i+3].Type == TokenRParen:
			add(1287, msgYear4)
		}
	}
	return out
}
