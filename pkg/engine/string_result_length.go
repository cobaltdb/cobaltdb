package engine

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// maxVarcharChars is the longest VARCHAR a utf8mb4 result is declared as
// (65,535 bytes / 4); longer results keep the untyped (TEXT) declaration.
const maxVarcharChars = 16383

// stringFunctionType types the result of a string function whose maximum
// length MySQL derives from its arguments, as VARCHAR(n):
// CONCAT(v, c) of a VARCHAR(10) and a CHAR(3) is VARCHAR(13) and
// CONCAT('ab', i) of an INT VARCHAR(13), so CREATE TABLE ... AS SELECT
// creates varchar columns (they were text) and clients get the length.
func stringFunctionType(fc *query.FunctionCall, lookup func(qualifier, column string) string) (string, bool) {
	if strings.EqualFold(fc.Name, "UUID") && len(fc.Args) == 0 {
		return "VARCHAR(36)", true // MySQL's CTAS column type
	}
	if t, ok := binaryFunctionType(fc, lookup); ok {
		return t, true
	}
	n, ok := stringResultLength(fc, lookup, 0)
	if binaryStringFunctions[strings.ToUpper(fc.Name)] {
		for _, a := range fc.Args {
			if binaryOperand(a, lookup) {
				// A binary operand makes the result a binary string, as in
				// MySQL: CONCAT(varbinary_col) is VARBINARY, so drivers
				// read bytes rather than decoding text.
				if !ok || n > 65535 {
					return "LONGBLOB", true // CONCAT(blob_col, 'x'): MySQL's CTAS longblob
				}
				return "VARBINARY(" + strconv.Itoa(n) + ")", true
			}
		}
	}
	if !ok {
		return "", false
	}
	if n > maxVarcharChars {
		// Past 65,535 bytes MySQL's result is a LONGTEXT (CREATE TABLE
		// ... AS SELECT CONCAT(text_col, 'x') makes a longtext column; a
		// text column cut such values at 64 KiB).
		return "LONGTEXT", true
	}
	return "VARCHAR(" + strconv.Itoa(n) + ")", true
}

// binaryStringFunctions return a binary string when an argument is one.
var binaryStringFunctions = map[string]bool{
	"CONCAT": true, "CONCAT_WS": true, "LEFT": true, "RIGHT": true, "SUBSTRING": true,
	"SUBSTR": true, "MID": true, "LPAD": true, "RPAD": true, "REPLACE": true, "REVERSE": true,
	"TRIM": true, "LTRIM": true, "RTRIM": true, "REPEAT": true, "INSERT": true,
	"IFNULL": true, "COALESCE": true,
}

// binaryOperand reports a binary string operand: a BLOB/BINARY/VARBINARY
// column, CAST AS BINARY or a hex literal.
func binaryOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	case *query.CastExpr:
		return strings.EqualFold(x.TypeName, "BINARY")
	case *query.StringLiteral:
		return x.Hex
	default:
		return false
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
	case "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "BINARY", "VARBINARY":
		return true
	}
	return false
}

// stringResultLength is the maximum length in characters of e's value as
// MySQL computes it for string functions (ok is false when unknown).
func stringResultLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	if depth > 32 {
		return 0, false
	}
	switch x := e.(type) {
	case *query.FunctionCall:
		return stringFunctionLength(x, lookup, depth)
	}
	return 0, false
}

// operandLength is the maximum length of e's value written as text:
// string results, string literals and columns of a known type.
func operandLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	switch x := e.(type) {
	case *query.StringLiteral:
		if x.Hex {
			return 0, false
		}
		return utf8.RuneCountInString(x.Value), true
	case *query.NullLiteral:
		return 0, true
	case *query.NumberLiteral:
		if strings.ContainsAny(x.Raw, "eE") {
			return 0, false
		}
		if strings.Contains(x.Raw, ".") {
			return len(x.Raw) + 1, true // a DECIMAL: digits, point, sign
		}
		return len(x.Raw), true
	case *query.UnaryExpr:
		if n, ok := x.Expr.(*query.NumberLiteral); ok && x.Operator == query.TokenMinus {
			if l, ok := operandLength(n, lookup, depth); ok {
				if strings.Contains(n.Raw, ".") {
					return l, true
				}
				return l + 1, true
			}
		}
		return 0, false
	case *query.Identifier:
		return declaredTextLength(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		return declaredTextLength(lookup(x.Table, x.Column))
	case *query.FunctionCall:
		return stringFunctionLength(x, lookup, depth+1)
	}
	return 0, false
}

// stringOperandLength is operandLength for operands that must be strings
// (IFNULL/COALESCE branches: a numeric branch changes the result type).
func stringOperandLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	switch x := e.(type) {
	case *query.StringLiteral, *query.NullLiteral, *query.FunctionCall:
		return operandLength(e, lookup, depth)
	case *query.Identifier:
		return declaredStringOrBinaryLength(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		return declaredStringOrBinaryLength(lookup(x.Table, x.Column))
	}
	return 0, false
}

// declaredStringOrBinaryLength is declaredStringLength, or the byte
// length of a BINARY/VARBINARY/BLOB column (LEFT(varbinary_col, 10)).
func declaredStringOrBinaryLength(sqlType string) (int, bool) {
	if n, ok := declaredStringLength(sqlType); ok {
		return n, true
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(sqlType))) {
	case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
		return declaredTextLength(sqlType)
	}
	return 0, false
}

func stringFunctionLength(fc *query.FunctionCall, lookup func(qualifier, column string) string, depth int) (int, bool) {
	args := fc.Args
	intArg := func(i int) (int, bool) {
		if i >= len(args) {
			return 0, false
		}
		n, ok := args[i].(*query.NumberLiteral)
		if !ok {
			return 0, false
		}
		v, err := strconv.Atoi(n.Raw)
		return v, err == nil && v >= 0
	}
	switch strings.ToUpper(fc.Name) {
	case "CONCAT":
		if len(args) == 0 {
			return 0, false
		}
		total := 0
		for _, a := range args {
			n, ok := operandLength(a, lookup, depth)
			if !ok {
				return 0, false
			}
			total += n
		}
		return total, true
	case "CONCAT_WS":
		if len(args) < 2 {
			return 0, false
		}
		sep, ok := operandLength(args[0], lookup, depth)
		if !ok {
			return 0, false
		}
		total := sep * (len(args) - 2)
		for _, a := range args[1:] {
			n, ok := operandLength(a, lookup, depth)
			if !ok {
				return 0, false
			}
			total += n
		}
		return total, true
	case "UPPER", "LOWER", "UCASE", "LCASE", "TRIM", "LTRIM", "RTRIM", "REVERSE", "REPLACE":
		if len(args) == 0 {
			return 0, false
		}
		return stringOperandLength(args[0], lookup, depth)
	case "LEFT", "RIGHT":
		if len(args) != 2 {
			return 0, false
		}
		n, ok := stringOperandLength(args[0], lookup, depth)
		k, kok := intArg(1)
		if !ok || !kok {
			return 0, false
		}
		if k < n {
			n = k
		}
		return n, true
	case "LPAD", "RPAD":
		if len(args) != 3 {
			return 0, false
		}
		return intArg(1)
	case "SUBSTRING", "SUBSTR", "MID":
		if len(args) < 2 || len(args) > 3 {
			return 0, false
		}
		n, ok := stringOperandLength(args[0], lookup, depth)
		p, pok := intArg(1)
		if !ok || !pok || p < 1 {
			return 0, false
		}
		n -= p - 1
		if n < 0 {
			n = 0
		}
		if len(args) == 3 {
			l, lok := intArg(2)
			if !lok {
				return 0, false
			}
			if l < n {
				n = l
			}
		}
		return n, true
	case "IFNULL", "COALESCE":
		if len(args) == 0 {
			return 0, false
		}
		longest := 0
		for _, a := range args {
			n, ok := stringOperandLength(a, lookup, depth)
			if !ok {
				return 0, false
			}
			if n > longest {
				longest = n
			}
		}
		return longest, true
	}
	return 0, false
}

// declaredStringLength is the length of a CHAR(n)/VARCHAR(n) column, or
// of a TEXT type counted as MySQL does in string results: its byte limit
// in characters (TINYTEXT 255, TEXT 65535, ...).
func declaredStringLength(sqlType string) (int, bool) {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	switch hintBase(upper) {
	case "TINYTEXT":
		return 255, true
	case "TEXT":
		return 65535, true
	case "MEDIUMTEXT":
		return 16777215, true
	case "LONGTEXT":
		return 4294967295, true
	case "VARCHAR", "CHAR", "NVARCHAR", "NCHAR", "CHARACTER":
		if n, ok := typeLength(upper); ok {
			return n, true
		}
		if hintBase(upper) == "CHAR" {
			return 1, true // CHAR is CHAR(1)
		}
	case "ENUM", "SET":
		// An ENUM's longest member; a SET's members joined by commas.
		members := quotedMembers(strings.TrimSpace(sqlType))
		if len(members) == 0 {
			return 0, false
		}
		n := 0
		for _, m := range members {
			l := utf8.RuneCountInString(m)
			if hintBase(upper) == "SET" {
				n += l
			} else if l > n {
				n = l
			}
		}
		if hintBase(upper) == "SET" {
			n += len(members) - 1
		}
		return n, true
	}
	return 0, false
}

// quotedMembers are the quoted members of an ENUM(...) or SET(...) type.
func quotedMembers(sqlType string) []string {
	var out []string
	for i := 0; i < len(sqlType); i++ {
		if sqlType[i] != '\'' {
			continue
		}
		var b strings.Builder
		for i++; i < len(sqlType); i++ {
			if sqlType[i] == '\'' {
				if i+1 < len(sqlType) && sqlType[i+1] == '\'' {
					b.WriteByte('\'')
					i++
					continue
				}
				break
			}
			b.WriteByte(sqlType[i])
		}
		out = append(out, b.String())
	}
	return out
}

// declaredTextLength is the longest text a value of a column of sqlType
// converts to, by MySQL's display lengths (INT 11, BIGINT 20, DATETIME
// 19, DECIMAL(p,s) p+2, ...).
func declaredTextLength(sqlType string) (int, bool) {
	if n, ok := declaredStringLength(sqlType); ok {
		return n, true
	}
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	unsigned := strings.Contains(upper, "UNSIGNED")
	signed := func(n int) (int, bool) {
		if unsigned {
			return n - 1, true
		}
		return n, true
	}
	fsp := func(n int) (int, bool) {
		if p, ok := typeLength(upper); ok && p > 0 {
			return n + p + 1, true
		}
		return n, true
	}
	switch hintBase(upper) {
	case "TINYBLOB":
		return 255, true
	case "BLOB":
		return 65535, true
	case "MEDIUMBLOB":
		return 16777215, true
	case "LONGBLOB":
		return 4294967295, true
	case "VARBINARY", "BINARY":
		if n, ok := typeLength(upper); ok && n > 0 {
			return n, true
		}
		return 0, false
	case "TINYINT":
		return signed(4)
	case "SMALLINT":
		return signed(6)
	case "MEDIUMINT":
		return signed(9)
	case "INT", "INTEGER":
		return signed(11)
	case "BIGINT":
		return 20, true
	case "YEAR":
		return 4, true
	case "DATE":
		return 10, true
	case "DATETIME", "TIMESTAMP":
		return fsp(19)
	case "TIME":
		return fsp(10)
	case "DOUBLE", "REAL":
		return 22, true
	case "FLOAT":
		return 12, true
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		p, s := 10, 0
		if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open > 0 && end > open {
			parts := strings.Split(upper[open+1:end], ",")
			if v, err := strconv.Atoi(strings.TrimSpace(parts[0])); err == nil {
				p = v
			}
			if len(parts) > 1 {
				if v, err := strconv.Atoi(strings.TrimSpace(parts[1])); err == nil {
					s = v
				}
			}
		}
		n := p + 1 // sign
		if s > 0 {
			n++ // decimal point
		}
		if unsigned {
			n--
		}
		return n, true
	}
	return 0, false
}

// typeLength reads the first number in a type's parentheses.
func typeLength(upper string) (int, bool) {
	open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')')
	if open < 0 || end <= open {
		return 0, false
	}
	first, _, _ := strings.Cut(upper[open+1:end], ",")
	n, err := strconv.Atoi(strings.TrimSpace(first))
	return n, err == nil
}

// binaryFunctionType types the functions that always return a binary
// string, as MySQL does (VARBINARY with MySQL's length, or a BLOB), so
// drivers read their bytes rather than decoding text: UNHEX and
// FROM_BASE64 were VARCHAR.
func binaryFunctionType(fc *query.FunctionCall, lookup func(qualifier, column string) string) (string, bool) {
	argLen := func() (int, bool) {
		if len(fc.Args) == 0 {
			return 0, false
		}
		return operandLength(fc.Args[0], lookup, 0)
	}
	varbinary := func(n int, ok bool) (string, bool) {
		if !ok || n > 65535 {
			return "LONGBLOB", true
		}
		return "VARBINARY(" + strconv.Itoa(n) + ")", true
	}
	switch strings.ToUpper(fc.Name) {
	case "UNHEX":
		n, ok := argLen()
		return varbinary((n+1)/2, ok)
	case "FROM_BASE64":
		n, ok := argLen()
		return varbinary((n+3)/4*3, ok)
	case "UUID_TO_BIN", "INET6_ATON":
		return "VARBINARY(16)", true
	case "AES_ENCRYPT":
		n, ok := argLen()
		return varbinary(16*(n/16+1), ok)
	case "AES_DECRYPT":
		n, ok := argLen()
		return varbinary(n, ok)
	case "RANDOM_BYTES":
		if len(fc.Args) == 1 {
			if n, ok := query.ConstantIntegerArgument(fc.Args[0]); ok && n > 0 && n <= 1024 {
				return "VARBINARY(" + strconv.FormatInt(n, 10) + ")", true
			}
		}
		return "VARBINARY(1024)", true
	case "COMPRESS", "UNCOMPRESS":
		return "LONGBLOB", true
	}
	return "", false
}

// strToDateType is STR_TO_DATE's result type for a constant format
// (catalog.StrToDateType).
func strToDateType(fc *query.FunctionCall) (string, bool) {
	if !strings.EqualFold(fc.Name, "STR_TO_DATE") || len(fc.Args) != 2 {
		return "", false
	}
	lit, ok := fc.Args[1].(*query.StringLiteral)
	if !ok || lit.Hex {
		return "", false
	}
	return catalog.StrToDateType(lit.Value), true
}
