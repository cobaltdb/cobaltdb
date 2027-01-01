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

// jsonTextChars is the length MySQL gives a JSON value read as text (its
// LONGTEXT's 4 GiB in utf8mb4 characters): JSON_UNQUOTE(j), CAST(j AS
// CHAR), CONCAT(j, 'x') and JSON_PRETTY are LONGTEXT.
const jsonTextChars = 1 << 30

// stringFunctionType types the result of a string function whose maximum
// length MySQL derives from its arguments, as VARCHAR(n):
// CONCAT(v, c) of a VARCHAR(10) and a CHAR(3) is VARCHAR(13) and
// CONCAT('ab', i) of an INT VARCHAR(13), so CREATE TABLE ... AS SELECT
// creates varchar columns (they were text) and clients get the length.
func stringFunctionType(fc *query.FunctionCall, lookup func(qualifier, column string) string) (string, bool) {
	if strings.EqualFold(fc.Name, "UUID") && len(fc.Args) == 0 {
		return "VARCHAR(36)", true // MySQL's CTAS column type
	}
	if strings.EqualFold(fc.Name, "GROUP_CONCAT") && len(fc.Args) > 0 {
		return groupConcatType(fc, lookup), true
	}
	if t, ok := binaryFunctionType(fc, lookup); ok {
		return t, true
	}
	n, ok := stringResultLength(fc, lookup, 0)
	if from, known := binaryStringFunctions[strings.ToUpper(fc.Name)]; known && binaryResult(fc, from, lookup) {
		// A binary operand makes the result a binary string, as in
		// MySQL: CONCAT(varbinary_col) is VARBINARY, so drivers read
		// bytes rather than decoding text.
		if b, bok := binaryResultBytes(fc, lookup); bok {
			n, ok = b, true
		}
		if !ok || n >= jsonTextChars {
			return "LONGBLOB", true
		}
		if n > 65535 {
			// CONCAT(blob_col, 'x'): MySQL's CTAS longblob, sent as a
			// MEDIUM_BLOB of 65,539 bytes (plainLongText drops the length).
			return "LONGBLOB(" + strconv.Itoa(n) + ")", true
		}
		return "VARBINARY(" + strconv.Itoa(n) + ")", true
	}
	if !ok {
		return "", false
	}
	if n > maxVarcharChars {
		// Past 65,535 bytes MySQL's result is a LONGTEXT (CREATE TABLE
		// ... AS SELECT CONCAT(text_col, 'x') makes a longtext column; a
		// text column cut such values at 64 KiB).
		return longTextDecl(n), true
	}
	return "VARCHAR(" + strconv.Itoa(n) + ")", true
}

// longTextDecl is the type of a string result of n characters past
// VARCHAR's: LONGTEXT, written LONGTEXT(n) below jsonTextChars (a
// length not known, as of JSON text), since MySQL sends such a result
// with its length (UPPER(text_col) is a MEDIUM_BLOB of 262,140 bytes)
// and a set operation merges it by that length (UPPER(t) UNION 'x' is
// mediumtext). Stored column types never keep the length
// (plainLongText).
func longTextDecl(n int) string {
	if n >= jsonTextChars {
		return "LONGTEXT"
	}
	return "LONGTEXT(" + strconv.Itoa(n) + ")"
}

// plainLongText is t without longTextDecl's length (or a binary
// string function's LONGBLOB(n)).
func plainLongText(t string) string {
	if len(t) > 9 && (strings.EqualFold(t[:9], "LONGTEXT(") || strings.EqualFold(t[:9], "LONGBLOB(")) {
		return strings.ToUpper(t[:8])
	}
	return t
}

// groupConcatType is GROUP_CONCAT's result type, as MySQL 8.4 sizes it
// from group_concat_max_len: VARCHAR(n) up to 512 characters, else a
// LONG_BLOB on the wire (ctasGroupConcatType sizes the CTAS column);
// binary when its value is.
func groupConcatType(fc *query.FunctionCall, lookup func(qualifier, column string) string) string {
	n := catalog.BoundGroupConcatMaxLen()
	bin := binaryOperand(fc.Args[0], lookup)
	if n < 0 || n > 512 {
		// MySQL sends the BLOB's length from group_concat_max_len: its
		// bytes for a binary result, 64 times them for text (1024 is
		// 65,536).
		if n < 0 || n >= jsonTextChars {
			if bin {
				return "LONGBLOB"
			}
			return "LONGTEXT"
		}
		if bin {
			return "LONGBLOB(" + strconv.Itoa(n) + ")"
		}
		return longTextDecl(n * 4)
	}
	if bin {
		return "VARBINARY(" + strconv.Itoa(n) + ")"
	}
	return "VARCHAR(" + strconv.Itoa(n) + ")"
}

// binaryStringFunctions return a binary string when an argument is one.
var binaryStringFunctions = map[string]int{
	// The string arguments that decide: -1 the first only (LPAD's pad
	// and REPLACE's search are converted to it), k >= 0 every argument
	// from k on (ELT's index and MAKE_SET's bits are numbers).
	"CONCAT": 0, "CONCAT_WS": 0, "IFNULL": 0, "COALESCE": 0, "GREATEST": 0, "LEAST": 0, "NULLIF": -1,
	"ELT": 1, "MAKE_SET": 1, "EXPORT_SET": 1,
	"LEFT": -1, "RIGHT": -1, "SUBSTRING": -1, "SUBSTR": -1, "MID": -1, "LPAD": -1, "RPAD": -1,
	"REPLACE": -1, "REVERSE": -1, "TRIM": -1, "LTRIM": -1, "RTRIM": -1, "MYSQL_TRIM": -1,
	"REPEAT": -1, "INSERT": -1, "SUBSTRING_INDEX": -1, "UPPER": -1, "LOWER": -1, "UCASE": -1, "LCASE": -1,
	"SOUNDEX": -1,
}

// binaryResult reports a string function MySQL types binary: one of its
// deciding arguments (binaryStringFunctions) is binary, or they are all
// NULL literals (NULL has the binary character set: CONCAT(NULL) and
// UPPER(NULL) are VARBINARY).
func binaryResult(fc *query.FunctionCall, from int, lookup func(qualifier, column string) string) bool {
	args := fc.Args
	switch {
	case from < 0:
		args = args[:min(len(args), 1)]
	case from < len(args):
		args = args[from:]
	default:
		return false
	}
	if len(args) == 0 {
		return false
	}
	allNull := true
	for _, a := range args {
		if binaryOperand(a, lookup) {
			return true
		}
		if _, isNull := a.(*query.NullLiteral); !isNull {
			allNull = false
		}
	}
	// IFNULL(NULL, NULL), COALESCE(NULL), GREATEST(NULL, NULL) and
	// NULLIF(NULL, x) have MySQL's NULL type.
	switch strings.ToUpper(fc.Name) {
	case "IFNULL", "COALESCE", "NULLIF", "GREATEST", "LEAST":
		return false
	}
	return allNull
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
		return x.Hex || strings.EqualFold(x.Introducer, "_binary") // UCASE(_binary 'Ab') is VARBINARY
	case *query.FunctionCall:
		// UNHEX(...), CHAR(65), BINARY x: CONCAT(CHAR(65), 'b') is binary,
		// and so is a binary string function: MID(REVERSE(NULL), 1).
		if _, ok := binaryFunctionType(x, lookup); ok {
			return true
		}
		from, known := binaryStringFunctions[strings.ToUpper(x.Name)]
		return known && binaryResult(x, from, lookup)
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
			return len(x.Value), true // a binary string of its bytes
		}
		return utf8.RuneCountInString(x.Value), true
	case *query.NullLiteral:
		return 0, true
	case *query.NumberLiteral:
		if strings.ContainsAny(x.Raw, "eE") {
			return 0, false
		}
		if strings.HasPrefix(x.Raw, "-") {
			return len(x.Raw), true // a folded -12.5 or -5: its sign is written
		}
		if strings.Contains(x.Raw, ".") {
			return len(x.Raw) + 1, true // a DECIMAL: digits, point, sign
		}
		if _, err := strconv.ParseInt(x.Raw, 10, 64); err == nil {
			return len(x.Raw) + 1, true // a BIGINT's digits and sign: CONCAT(5) is VARCHAR(2)
		}
		return len(x.Raw), true // an unsigned past BIGINT
	case *query.UnaryExpr:
		if n, ok := x.Expr.(*query.NumberLiteral); ok && x.Operator == query.TokenMinus {
			return operandLength(n, lookup, depth) // -5 is as long as 5, its sign counted
		}
		return 0, false
	case *query.Identifier:
		if jsonColumnType(lookup("", x.Name)) {
			return jsonTextChars, true
		}
		return declaredTextLength(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		if jsonColumnType(lookup(x.Table, x.Column)) {
			return jsonTextChars, true
		}
		return declaredTextLength(lookup(x.Table, x.Column))
	case *query.FunctionCall:
		if query.JSONTypedSyntax(x) || strings.EqualFold(x.Name, "JSON_EXTRACT") {
			return jsonTextChars, true
		}
		if n, ok := stringFunctionLength(x, lookup, depth+1); ok {
			return n, true
		}
		if p, ok := integerFunctionPrecision(x); ok {
			return p + 1, true // ASCII(s) as text: three characters
		}
		if t, ok := binaryFunctionType(x, lookup); ok && strings.HasPrefix(t, "VARBINARY(") {
			// UNHEX, INET6_ATON, ...: their bytes (MID(INET6_ATON(a), 1, 2)
			// is VARBINARY(2), not LONGBLOB).
			if n, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(t, "VARBINARY("), ")")); err == nil {
				return n, true
			}
		}
		return 0, false
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "JSON":
			return jsonTextChars, true
		case "CHAR", "NCHAR", "VARCHAR":
			if x.Length > 0 {
				return x.Length, true
			}
			return operandLength(x.Expr, lookup, depth+1) // CAST(j AS CHAR) of a JSON value is a LONGTEXT
		case "BINARY":
			// CAST(x AS BINARY[(n)]): n bytes, else x's bytes, a character
			// string's characters at four each (UPPER(CAST('Straße' AS
			// BINARY)) is VARBINARY(24)).
			if x.Length > 0 {
				return x.Length, true
			}
			n, ok := operandLength(x.Expr, lookup, depth+1)
			if ok && !binaryOperand(x.Expr, lookup) && textByteOperand(x.Expr, lookup) {
				n *= 4
			}
			return n, ok
		}
	case *query.JSONPathExpr:
		return jsonTextChars, true // j->'$.k', j->>'$.k'
	case *query.InExpr, *query.BetweenExpr, *query.LikeExpr, *query.IsNullExpr, *query.ExistsExpr:
		return 1, true // a predicate's 0 or 1: CONCAT(a LIKE b) is VARCHAR(1)
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte,
			query.TokenGte, query.TokenNullSafeEq, query.TokenAnd, query.TokenOr:
			return 1, true
		}
	}
	return 0, false
}

// characterOperand reports an operand that is a character string by its
// syntax or declared type (not a number or a binary string).
func characterOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	if binaryOperand(e, lookup) {
		return false
	}
	switch x := e.(type) {
	case *query.StringLiteral:
		return !x.Hex
	case *query.Identifier:
		_, ok := declaredStringLength(lookup("", x.Name))
		return ok
	case *query.QualifiedIdentifier:
		_, ok := declaredStringLength(lookup(x.Table, x.Column))
		return ok
	case *query.FunctionCall:
		_, ok := stringFunctionLength(x, lookup, 1)
		return ok
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "CHAR", "NCHAR", "VARCHAR":
			return true
		}
	case *query.JSONPathExpr:
		return true
	}
	return false
}

// jsonColumnType reports a JSON column's declared type.
func jsonColumnType(sqlType string) bool {
	return strings.EqualFold(strings.TrimSpace(sqlType), "JSON")
}

// stringOperandLength is operandLength for operands that must be strings
// (IFNULL/COALESCE branches: a numeric branch changes the result type).
func stringOperandLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	switch x := e.(type) {
	case *query.StringLiteral, *query.NullLiteral, *query.FunctionCall, *query.JSONPathExpr, *query.CastExpr:
		return operandLength(e, lookup, depth) // REPEAT(CAST(s AS CHAR(2)), 2) is VARCHAR(4)
	case *query.Identifier:
		if jsonColumnType(lookup("", x.Name)) {
			return jsonTextChars, true // UPPER(j) is a LONGTEXT
		}
		return declaredStringOrBinaryLength(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		if jsonColumnType(lookup(x.Table, x.Column)) {
			return jsonTextChars, true
		}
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
		// A constant count read as MySQL's val_int reads it: 2.5 is 3,
		// '3x' 3, 0x03 3, 1e0 1; a negative one counts as none.
		v, ok := query.ConstantIntegerArgument(args[i])
		if !ok {
			v, ok = constantCallInteger(args[i])
		}
		if !ok || v > maxVarcharChars*4 {
			return 0, false
		}
		if v < 0 {
			v = 0
		}
		return int(v), true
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
	case "JSON_UNQUOTE":
		if len(args) != 1 {
			return 0, false
		}
		return operandLength(args[0], lookup, depth)
	case "JSON_PRETTY":
		return 16777216, true // 268435456 bytes on the wire, as MySQL sends it
	case "GTID_SUBTRACT":
		return jsonTextChars, true
	case "JSON_QUOTE":
		// Every character may become a six-character escape, plus the
		// quotes (JSON_QUOTE of a VARCHAR(10) is VARCHAR(62)).
		if len(args) == 1 {
			if n, ok := operandLength(args[0], lookup, depth); ok {
				return min(n*6+2, jsonTextChars), true
			}
		}
		return 0, false
	case "JSON_TYPE":
		return 17, true
	case "JSON_VALUE":
		if len(args) == 2 || query.JSONValueReturning(fc) == nil {
			return 512, true // without RETURNING: VARCHAR(512)
		}
		return 0, false
	case strings.ToUpper(query.CollateFunction):
		// x COLLATE c: x's length (t COLLATE utf8mb4_bin of a TEXT column
		// is MySQL's 65,535-character LONGTEXT, a CTAS longtext).
		if len(args) != 2 {
			return 0, false
		}
		return stringOperandLength(args[0], lookup, depth)
	case "UPPER", "LOWER", "UCASE", "LCASE", "TRIM", "LTRIM", "RTRIM", "REVERSE", "REPLACE", "MYSQL_TRIM":
		if len(args) == 0 {
			return 0, false
		}
		return stringOperandLength(args[0], lookup, depth)
	case "LEFT", "RIGHT":
		if len(args) != 2 {
			return 0, false
		}
		n, ok := stringOperandLength(args[0], lookup, depth)
		if !ok {
			return 0, false
		}
		if k, kok := intArg(1); kok && k < n {
			n = k // RIGHT(s, n) of a column n: the string's length
		}
		return n, true
	case "LPAD", "RPAD":
		if len(args) != 3 {
			return 0, false
		}
		if k, ok := query.ConstantIntegerArgument(args[1]); ok && k < 0 {
			return jsonTextChars, true // a negative length is NULL: LONGTEXT
		}
		if n, ok := intArg(1); ok {
			return n, true
		}
		return jsonTextChars, true // a length known per row: LONGTEXT
	case "SPACE":
		if n, ok := intArg(0); ok {
			return n, true
		}
		if len(args) == 1 && constantNull(args[0]) {
			return 0, true // SPACE(NULL), SPACE(UNHEX('%')): MySQL's 0
		}
		return jsonTextChars, true
	case "REPEAT":
		if len(args) == 2 {
			if k, kok := query.ConstantIntegerArgument(args[1]); kok && k < 0 {
				return jsonTextChars, true // REPEAT(s, -1): MySQL's LONGTEXT
			}
		}
		// A number or temporal column counts its text's length:
		// REPEAT(int_col, 2) is VARCHAR(22).
		n, ok := operandLength(firstArg(args), lookup, depth)
		if k, kok := intArg(1); ok && kok && len(args) == 2 {
			return min(n*k, jsonTextChars), true
		}
		return jsonTextChars, len(args) == 2
	case "REGEXP_REPLACE":
		return jsonTextChars, true
	case "REGEXP_SUBSTR", "SUBSTRING_INDEX":
		return stringOperandLength(firstArg(args), lookup, depth)
	case "QUOTE":
		if n, ok := stringOperandLength(firstArg(args), lookup, depth); ok && len(args) == 1 {
			return n*2 + 2, true
		}
	case "INSERT":
		if len(args) == 4 {
			n, ok := stringOperandLength(args[0], lookup, depth)
			m, mok := stringOperandLength(args[3], lookup, depth)
			return n + m, ok && mok
		}
	case "ELT", "MAKE_SET":
		if len(args) < 2 {
			return 0, false
		}
		longest, total := 0, len(args)-2 // MAKE_SET's commas
		for _, a := range args[1:] {
			n, ok := stringOperandLength(a, lookup, depth)
			if !ok {
				return 0, false
			}
			longest, total = maxInt(longest, n), total+n
		}
		if strings.EqualFold(fc.Name, "ELT") {
			return longest, true
		}
		return total, true
	case "EXPORT_SET":
		if len(args) < 3 {
			return 0, false
		}
		on, ok := stringOperandLength(args[1], lookup, depth)
		off, ok2 := stringOperandLength(args[2], lookup, depth)
		sep, ok3 := 1, true
		if len(args) > 3 {
			sep, ok3 = stringOperandLength(args[3], lookup, depth)
		}
		return maxInt(on, off)*64 + sep*63, ok && ok2 && ok3
	case "SOUNDEX":
		if n, ok := stringOperandLength(firstArg(args), lookup, depth); ok {
			return maxInt(n, 4), true
		}
	case "HEX":
		if len(args) != 1 {
			return 0, false
		}
		if n, ok := stringOperandLength(args[0], lookup, depth); ok && !numberOperand(args[0], lookup) {
			if !binaryOperand(args[0], lookup) {
				n *= 4 // a character's bytes
			}
			return n * 2, true
		}
		return 16, true // a number's 64 bits
	case "TO_BASE64":
		if n, ok := stringOperandLength(firstArg(args), lookup, depth); ok && len(args) == 1 {
			if !binaryOperand(args[0], lookup) {
				n *= 4
			}
			l := (n + 2) / 3 * 4
			if l > 0 {
				l += (l - 1) / 76 // a newline every 76 characters
			}
			return l, true
		}
	case "DATE_FORMAT", "TIME_FORMAT":
		if len(args) != 2 {
			return 0, false
		}
		if f, ok := args[1].(*query.StringLiteral); ok && !f.Hex {
			return dateFormatLength(f.Value), true
		}
		if n, ok := stringOperandLength(args[1], lookup, depth); ok {
			return n * 10, true // a format known per row: ten per character
		}
	case "MD5":
		return 32, true
	case "STATEMENT_DIGEST":
		return 64, true
	case "STATEMENT_DIGEST_TEXT":
		return jsonTextChars, true // LONGTEXT
	case "SHA", "SHA1":
		return 40, true
	case "SHA2":
		switch k, _ := intArg(1); {
		case len(args) != 2:
			return 0, false
		case !isNumberLiteral(args[1]):
			return 128, true
		case k == 224:
			return 56, true
		case k == 384:
			return 96, true
		case k == 512:
			return 128, true
		default:
			return 64, true
		}
	case "BIN", "OCT", "CONV":
		return 65, true
	case "DAYNAME", "MONTHNAME":
		return 9, true
	case "INET_NTOA":
		return 31, true
	case "INET6_NTOA":
		return 39, true
	case "BIN_TO_UUID":
		return 36, true
	case "GET_FORMAT":
		return 17, true
	case "FORMAT":
		// MySQL's Item_func_format: the number's characters, a separator
		// per three, sign and point, and 30 decimals.
		if n, ok := operandLength(firstArg(args), lookup, depth); ok && len(args) >= 2 {
			return n + n/3 + 2 + 30, true
		}
	case "SUBSTRING", "SUBSTR", "MID":
		if len(args) < 2 || len(args) > 3 {
			return 0, false
		}
		n, ok := stringOperandLength(args[0], lookup, depth)
		if !ok {
			return 0, false
		}
		// MySQL's Item_func_substr::resolve_type: a start past 0 drops
		// start - 1 characters, 0 leaves none, -k at most k.
		p, pok := query.ConstantIntegerArgument(args[1])
		if !pok {
			p, pok = constantCallInteger(args[1])
		}
		if !pok {
			return 0, false
		}
		switch {
		case p < 0:
			n = min(n, int(min(-p, int64(maxVarcharChars*4))))
		case p == 0:
			n = 0
		default:
			n -= int(min(p-1, int64(n)))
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
	case "NULLIF":
		// NULLIF(x, y) is x: NULLIF(0x61FF62, _binary 'Ab') is VARBINARY(3).
		if len(args) == 2 && (binaryOperand(args[0], lookup) || textByteOperand(args[0], lookup)) {
			return stringOperandLength(args[0], lookup, depth)
		}
		return 0, false
	case "GREATEST", "LEAST":
		// Of strings only (numbers make them compare as numbers): the
		// longest argument, GREATEST('ab', 'c') is VARCHAR(2).
		if !stringOnlyArguments(args, lookup) {
			return 0, false
		}
		fallthrough
	case "IFNULL", "COALESCE":
		if len(args) == 0 {
			return 0, false
		}
		// Each argument's length is worked out once: asking again for the
		// string test and the text lengths made nested COALESCE calls
		// cost 2^depth.
		lens := make([]int, len(args))
		oks := make([]bool, len(args))
		longest, all, anyString := 0, true, false
		for i, a := range args {
			lens[i], oks[i] = stringOperandLength(a, lookup, depth)
			if !oks[i] {
				all = false
				continue
			}
			if lens[i] > longest {
				longest = lens[i]
			}
			switch a.(type) {
			case *query.NullLiteral, *query.FunctionCall:
			default:
				anyString = true // anyStringOperand's test
			}
		}
		if all {
			return longest, true
		}
		if strings.EqualFold(fc.Name, "GREATEST") || strings.EqualFold(fc.Name, "LEAST") || !anyString {
			return 0, false // IFNULL(i, 0) is a number
		}
		// A number next to a string counts its text: IFNULL(code, 0) of
		// a CHAR(5) is VARCHAR(5).
		longest = 0
		for i, a := range args {
			n, ok := lens[i], oks[i]
			switch a.(type) {
			case *query.StringLiteral, *query.NullLiteral, *query.FunctionCall, *query.JSONPathExpr, *query.CastExpr:
				// stringOperandLength is operandLength for these
			default:
				n, ok = operandLength(a, lookup, depth)
			}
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
		if n, ok := operandLength(fc.Args[0], lookup, 0); ok {
			return n, true
		}
		return binaryStringLength(fc.Args[0], lookup) // FROM_BASE64(INET6_ATON(s))
	}
	varbinary := func(n int, ok bool) (string, bool) {
		if !ok || n > 65535 {
			return "LONGBLOB", true
		}
		return "VARBINARY(" + strconv.Itoa(n) + ")", true
	}
	// argBytes is the first argument's length in bytes, as MySQL sizes
	// UNHEX and FROM_BASE64: a character string's characters take four
	// bytes each (UNHEX of a VARCHAR(10) is VARBINARY(20)).
	argBytes := func() (int, bool) {
		n, ok := argLen()
		if ok && characterOperand(fc.Args[0], lookup) {
			n *= 4
		}
		return n, ok
	}
	switch strings.ToUpper(fc.Name) {
	case "UNHEX":
		n, ok := argBytes()
		return varbinary((n+1)/2, ok)
	case "FROM_BASE64":
		n, ok := argBytes()
		return varbinary(n*3/4, ok) // base64_needed_decoded_length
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
	case "CHAR":
		// CHAR(n, ...) without USING utf8mb4 (CHAR_UTF8): four bytes an
		// argument, MySQL's VARBINARY(4) for CHAR(65).
		return varbinary(4*len(fc.Args), len(fc.Args) > 0)
	case query.CollateFunction:
		// BINARY x (COLLATE 'binary'): a literal's bytes, else four bytes
		// a character.
		if len(fc.Args) != 2 {
			break
		}
		if name, ok := fc.Args[1].(*query.StringLiteral); !ok || !strings.EqualFold(name.Value, "binary") {
			break
		}
		n, ok := binaryCharsLength(fc.Args[0], lookup)
		if !ok && query.ApproximateExpr(fc.Args[0], nil) {
			n, ok = 23, true // a DOUBLE's text (BINARY 1e0), MySQL's VARBINARY
		}
		return varbinary(n, ok)
	}
	return "", false
}

// binaryBitResultType is the type of a bit operator (or ~) that works on
// binary strings (query.binaryStringBitOp's rule): VARBINARY of its
// first operand's length (& | ^: the longer one's).
func binaryBitResultType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	nonLiteral := func(x query.Expression) bool {
		switch v := x.(type) {
		case *query.StringLiteral:
			return !v.Hex
		case *query.NullLiteral:
			return false
		}
		return true
	}
	var n int
	var known bool
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenShiftLeft, query.TokenShiftRight:
			if !staticBinaryString(x.Left, lookup) || !nonLiteral(x.Left) {
				return "", false
			}
			n, known = binaryStringLength(x.Left, lookup)
		case query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor:
			if !staticBinaryString(x.Left, lookup) || !staticBinaryString(x.Right, lookup) ||
				!nonLiteral(x.Left) && !nonLiteral(x.Right) {
				return "", false
			}
			l, lok := binaryStringLength(x.Left, lookup)
			r, rok := binaryStringLength(x.Right, lookup)
			n, known = maxInt(l, r), lok && rok
		default:
			return "", false
		}
	case *query.UnaryExpr:
		if x.Operator != query.TokenBitNot || !staticBinaryString(x.Expr, lookup) || !nonLiteral(x.Expr) {
			return "", false
		}
		n, known = binaryStringLength(x.Expr, lookup)
	default:
		return "", false
	}
	if !known || n > 65535 {
		return "LONGBLOB", true
	}
	return "VARBINARY(" + strconv.Itoa(n) + ")", true
}

// staticBinaryString reports an expression whose value is a binary
// string by syntax and declared types.
func staticBinaryString(e query.Expression, lookup func(qualifier, column string) string) bool {
	switch x := e.(type) {
	case *query.StringLiteral:
		return x.Hex || strings.EqualFold(x.Introducer, "_binary")
	case *query.FunctionCall:
		if _, ok := binaryFunctionType(x, lookup); ok {
			return true
		}
		if t, ok := stringFunctionType(x, lookup); ok {
			u := strings.ToUpper(t)
			return strings.HasPrefix(u, "VARBINARY") || strings.HasSuffix(u, "BLOB")
		}
		return false
	case *query.BinaryExpr, *query.UnaryExpr:
		_, ok := binaryBitResultType(x, lookup)
		return ok
	}
	return binaryOperand(e, lookup)
}

// binaryStringLength is a binary string expression's length in bytes.
func binaryStringLength(e query.Expression, lookup func(qualifier, column string) string) (int, bool) {
	fromType := func(t string) (int, bool) {
		u := strings.ToUpper(strings.TrimSpace(t))
		switch hintBase(u) {
		case "VARBINARY", "BINARY":
			if n, ok := typeLength(u); ok {
				return n, true
			}
			return 1, hintBase(u) == "BINARY"
		}
		return declaredTextLength(t)
	}
	switch x := e.(type) {
	case *query.StringLiteral:
		return binaryCharsLength(x, lookup)
	case *query.Identifier:
		return fromType(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		return fromType(lookup(x.Table, x.Column))
	case *query.CastExpr:
		if x.Length > 0 {
			return x.Length, true
		}
		return binaryCharsLength(x.Expr, lookup)
	case *query.FunctionCall:
		if t, ok := binaryFunctionType(x, lookup); ok {
			return fromType(t)
		}
		if t, ok := stringFunctionType(x, lookup); ok {
			return fromType(t)
		}
	case *query.BinaryExpr, *query.UnaryExpr:
		if t, ok := binaryBitResultType(x, lookup); ok {
			return fromType(t)
		}
	}
	return 0, false
}

// binaryCharsLength is the byte length MySQL gives a binary string made
// of e: a hex literal's bytes, else four bytes a character (the utf8mb4
// connection's maximum: BINARY 'ab' is VARBINARY(8)).
func binaryCharsLength(e query.Expression, lookup func(qualifier, column string) string) (int, bool) {
	if lit, ok := e.(*query.StringLiteral); ok && lit.Hex {
		return len(lit.Value), true
	}
	n, ok := operandLength(e, lookup, 0)
	return 4 * n, ok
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

// firstArg is args[0], or nil.
func firstArg(args []query.Expression) query.Expression {
	if len(args) == 0 {
		return nil
	}
	return args[0]
}

// isNumberLiteral reports a number literal.
func isNumberLiteral(e query.Expression) bool {
	_, ok := e.(*query.NumberLiteral)
	return ok
}

// numberOperand reports a number literal or a numeric column, whose HEX
// is its 64-bit value's digits.
func numberOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	var typ string
	switch x := e.(type) {
	case *query.NumberLiteral:
		return true
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return false
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "DECIMAL", "NUMERIC",
		"FLOAT", "DOUBLE", "REAL", "BIT", "YEAR", "BOOLEAN", "BOOL":
		return true
	}
	return false
}

// dateFormatLength is MySQL's length of a DATE_FORMAT/TIME_FORMAT result
// for a constant format (Item_func_date_format::format_length): names 64
// (%M, %W) or 32 (%a, %b) characters, hours 7 (%H, %k: TIME values pass
// 23), every other character one.
func dateFormatLength(format string) int {
	size := 0
	rs := []byte(format) // MySQL walks the format's bytes: 'é' counts two
	for i := 0; i < len(rs); i++ {
		if rs[i] != '%' || i+1 == len(rs) {
			size++
			continue
		}
		i++
		switch rs[i] {
		case 'M', 'W':
			size += 64
		case 'D', 'Y', 'x', 'X':
			size += 4
		case 'a', 'b':
			size += 32
		case 'j':
			size += 3
		case 'U', 'u', 'V', 'v', 'y', 'm', 'd', 'h', 'I', 'i', 'l', 'p', 'S', 's', 'c', 'e':
			size += 2
		case 'k', 'H':
			size += 7
		case 'r':
			size += 11
		case 'T':
			size += 8
		case 'f':
			size += 6
		default:
			size++ // %w, %%, other characters
		}
	}
	return size
}

// constantCallFunctions are functions whose value depends on their
// arguments alone, so a call of them over literals is a constant MySQL
// reads while it types an expression (SPACE(HEX(1)) is VARCHAR(1)).
var constantCallFunctions = map[string]bool{
	"UNHEX": true, "HEX": true, "CONCAT": true, "LENGTH": true, "CHAR_LENGTH": true,
	"ABS": true, "CEIL": true, "CEILING": true, "FLOOR": true, "ROUND": true,
	"LEFT": true, "RIGHT": true, "SUBSTR": true, "SUBSTRING": true, "MID": true,
	"LOWER": true, "UPPER": true, "TRIM": true, "LTRIM": true, "RTRIM": true, "REVERSE": true, "IF": true,
	"TO_BASE64": true, "FROM_BASE64": true, "REPEAT": true, "SPACE": true, "LPAD": true, "RPAD": true,
	"IFNULL": true, "COALESCE": true, "NULLIF": true, "GREATEST": true, "LEAST": true,
}

// constantCallValue evaluates a call of constantCallFunctions over
// literals (nested ones too); ok is false for anything else.
func constantCallValue(e query.Expression) (interface{}, bool) {
	fc, isCall := e.(*query.FunctionCall)
	if !isCall {
		return nil, false
	}
	var check func(query.Expression) bool
	check = func(x query.Expression) bool {
		switch y := x.(type) {
		case *query.StringLiteral, *query.NumberLiteral, *query.NullLiteral, *query.BooleanLiteral:
			return true
		case *query.UnaryExpr:
			return check(y.Expr)
		case *query.FunctionCall:
			if !constantCallFunctions[strings.ToUpper(y.Name)] || y.Distinct {
				return false
			}
			for _, a := range y.Args {
				if !check(a) {
					return false
				}
			}
			return true
		}
		return false
	}
	if !check(fc) {
		return nil, false
	}
	v, err := catalog.EvalExpression(fc, nil)
	if err != nil {
		return nil, false
	}
	return v, true
}

// constantCallInteger is a constant call's value read as an integer
// argument (MySQL's val_int); a NULL value is no integer.
func constantCallInteger(e query.Expression) (int64, bool) {
	v, ok := constantCallValue(e)
	if !ok || v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case string:
		return query.ConstantIntegerArgument(&query.StringLiteral{Value: x})
	case []byte:
		return query.ConstantIntegerArgument(&query.StringLiteral{Value: string(x)})
	case int64:
		return x, true
	case float64:
		return query.ConstantIntegerArgument(&query.NumberLiteral{Value: x, Raw: strconv.FormatFloat(x, 'f', -1, 64)})
	}
	return 0, false
}

// constantNull reports a NULL literal or a constant call that is NULL.
func constantNull(e query.Expression) bool {
	if _, ok := e.(*query.NullLiteral); ok {
		return true
	}
	v, ok := constantCallValue(e)
	return ok && v == nil
}

// stringOnlyArguments reports arguments that are all strings: string
// literals, character or binary columns, string functions and NULL.
func stringOnlyArguments(args []query.Expression, lookup func(qualifier, column string) string) bool {
	value := false
	for _, a := range args {
		switch x := a.(type) {
		case *query.NullLiteral:
			continue
		case *query.StringLiteral:
			value = true
			continue
		case *query.Identifier, *query.QualifiedIdentifier:
			if !characterOperand(a, lookup) && !binaryOperand(a, lookup) {
				return false
			}
		case *query.FunctionCall:
			if _, ok := stringFunctionType(x, lookup); !ok {
				return false
			}
			if _, isInt := integerFunctionTypes[strings.ToUpper(x.Name)]; isInt {
				return false
			}
		default:
			return false
		}
		value = true
	}
	return value // GREATEST(NULL, NULL) has MySQL's NULL type
}

// binaryResultBytes is the byte length of a binary CONCAT, CONCAT_WS,
// IFNULL, COALESCE, GREATEST or LEAST: MySQL counts each character
// argument at four bytes a character (CONCAT('ab', 0x41) is
// VARBINARY(9), IFNULL('ab', 0x41) VARBINARY(8)).
func binaryResultBytes(fc *query.FunctionCall, lookup func(qualifier, column string) string) (int, bool) {
	name := strings.ToUpper(fc.Name)
	switch name {
	case "CONCAT", "CONCAT_WS", "IFNULL", "COALESCE", "GREATEST", "LEAST":
	default:
		return 0, false
	}
	if len(fc.Args) == 0 {
		return 0, false
	}
	total, longest := 0, 0
	for _, a := range fc.Args {
		n, ok := operandLength(a, lookup, 1)
		if !ok {
			return 0, false
		}
		if !binaryOperand(a, lookup) && textByteOperand(a, lookup) {
			n *= 4
		}
		total += n
		longest = maxInt(longest, n)
	}
	switch name {
	case "CONCAT":
		return total, true
	case "CONCAT_WS":
		sep, _ := operandLength(fc.Args[0], lookup, 1)
		if !binaryOperand(fc.Args[0], lookup) && textByteOperand(fc.Args[0], lookup) {
			sep *= 4
		}
		// Each separator once less than the values: the first argument
		// is counted once above as a value.
		return total - sep + sep*maxInt(len(fc.Args)-2, 0), true
	}
	return longest, true
}

// textByteOperand reports a character string operand (a string literal,
// a character column or a character string function), whose characters
// count four bytes each in a binary result.
func textByteOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	switch x := e.(type) {
	case *query.StringLiteral:
		return !x.Hex
	case *query.Identifier, *query.QualifiedIdentifier:
		return characterOperand(e, lookup)
	case *query.FunctionCall:
		if _, isInt := integerFunctionTypes[strings.ToUpper(x.Name)]; isInt {
			return false
		}
		t, ok := stringFunctionType(x, lookup)
		return ok && !strings.Contains(t, "BINARY") && !strings.Contains(t, "BLOB")
	}
	return false
}

// anyStringOperand reports an argument whose string length is known
// (stringOperandLength): a string literal or a character, binary or
// string function operand.
func anyStringOperand(args []query.Expression, lookup func(qualifier, column string) string, depth int) bool {
	for _, a := range args {
		if _, null := a.(*query.NullLiteral); null {
			continue
		}
		if _, ok := stringOperandLength(a, lookup, depth); ok {
			if _, fn := a.(*query.FunctionCall); !fn {
				return true
			}
		}
	}
	return false
}

// stringBranchType is the type of an IF, CASE or ELT whose result
// branches mix a string column or literal with numbers: MySQL's
// VARCHAR of the longest branch written as text (IF(c, s, id) of a
// VARCHAR(20) and an INT is VARCHAR(20), IF(c, ch, n) of a CHAR(4) and
// an INT VARCHAR(11)); false for other shapes, and for binary branches.
func stringBranchType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	var branches []query.Expression
	switch x := e.(type) {
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IF":
			if len(x.Args) != 3 {
				return "", false
			}
			branches = x.Args[1:]
		case "ELT":
			if len(x.Args) < 2 {
				return "", false
			}
			branches = x.Args[1:]
		default:
			return "", false
		}
	case *query.CaseExpr:
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
	default:
		return "", false
	}
	for _, b := range branches {
		if binaryOperand(b, lookup) {
			return "", false
		}
	}
	if !anyStringOperand(branches, lookup, 0) {
		return "", false
	}
	longest := 0
	for _, b := range branches {
		n, ok := operandLength(b, lookup, 0)
		if !ok {
			return "", false
		}
		if n > longest {
			longest = n
		}
	}
	if longest > maxVarcharChars {
		return longTextDecl(longest), true // IF(c, text_col, v): 65,535 characters
	}
	return "VARCHAR(" + strconv.Itoa(longest) + ")", true
}
