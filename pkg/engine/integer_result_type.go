package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Integer results. Predicates (a = b, IN, LIKE, IS NULL, NOT, AND, ...)
// and MySQL's integer functions (LENGTH, LOCATE, MONTH, JSON_LENGTH, ...)
// are typed by their values, so a column whose values were all NULL was
// declared VARCHAR, and CREATE TABLE ... AS SELECT made predicates and
// such columns TEXT. They are declared as MySQL types them: BIGINT on the
// wire (LONGLONG, as MySQL sends them), and in CTAS int or bigint by
// MySQL's display widths (intDecl is int there, BIGINT bigint).
const (
	intDecl         = "\x00INT"  // wire BIGINT, CTAS int
	intUnsignedDecl = "\x00INTU" // wire BIGINT UNSIGNED, CTAS int unsigned
)

// integerFunctionTypes maps MySQL functions whose result is always an
// integer (or NULL) to their declared type. Functions whose result can
// have a fraction (UNIX_TIMESTAMP of a fractional time, FLOOR of a
// DOUBLE) are left to their values.
var integerFunctionTypes = map[string]string{
	"LENGTH": intDecl, "CHAR_LENGTH": intDecl, "CHARACTER_LENGTH": intDecl,
	"OCTET_LENGTH": intDecl, "BIT_LENGTH": intDecl, "LOCATE": intDecl,
	"INSTR": intDecl, "POSITION": intDecl, "FIELD": intDecl,
	"FIND_IN_SET": intDecl, "ASCII": intDecl, "DATEDIFF": intDecl,
	"TO_DAYS": intDecl, "MONTH": intDecl, "DAY": intDecl, "DAYOFMONTH": intDecl,
	"DAYOFWEEK": intDecl, "DAYOFYEAR": intDecl, "WEEKDAY": intDecl,
	"WEEK": intDecl, "WEEKOFYEAR": intDecl, "YEARWEEK": intDecl,
	"QUARTER": intDecl, "HOUR": intDecl, "MINUTE": intDecl, "SECOND": intDecl,
	"STRCMP": intDecl, "ISNULL": intDecl, "REGEXP_LIKE": intDecl,
	"INTERVAL": intDecl, "XOR": intDecl, "MEMBER_OF": intDecl,
	"CRC32":       intUnsignedDecl,
	"JSON_LENGTH": "BIGINT", "JSON_DEPTH": "BIGINT", "ORD": "BIGINT",
	"TO_SECONDS": "BIGINT", "MICROSECOND": "BIGINT", "PERIOD_DIFF": "BIGINT",
	"PERIOD_ADD": "BIGINT", "BIT_COUNT": "BIGINT", "SIGN": "BIGINT",
	"JSON_CONTAINS": "BIGINT", "JSON_CONTAINS_PATH": "BIGINT",
	"JSON_VALID": "BIGINT", "REGEXP_INSTR": "BIGINT",
	"TIMESTAMPDIFF": "BIGINT", "INET_ATON": "BIGINT UNSIGNED",
}

// integerResultType is the declared type of an integer-valued
// expression, or false.
func integerResultType(e query.Expression) (string, bool) {
	switch x := e.(type) {
	case *query.FunctionCall:
		t, ok := integerFunctionTypes[strings.ToUpper(x.Name)]
		return t, ok
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte,
			query.TokenGte, query.TokenNullSafeEq, query.TokenAnd, query.TokenOr:
			return intDecl, true
		}
	case *query.InExpr, *query.BetweenExpr, *query.LikeExpr, *query.IsNullExpr, *query.ExistsExpr:
		return intDecl, true
	case *query.UnaryExpr:
		if x.Operator == query.TokenNot {
			return intDecl, true
		}
	}
	return "", false
}

// integerDeclHint is declaredHint for intDecl and intUnsignedDecl.
func integerDeclHint(declared string) (string, bool) {
	switch declared {
	case intDecl:
		return "BIGINT", true
	case intUnsignedDecl:
		return "BIGINT UNSIGNED", true
	}
	return "", false
}

// integerDeclColumnType is the column type CTAS gives intDecl and
// intUnsignedDecl results.
func integerDeclColumnType(declared string) (string, bool) {
	switch declared {
	case intDecl:
		return "INT", true
	case intUnsignedDecl:
		return "INT UNSIGNED", true
	}
	return "", false
}
