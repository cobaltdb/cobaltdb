package engine

import (
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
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
	// yearAggDecl is MIN/MAX of YEAR(d): MySQL sends a YEAR without
	// ZEROFILL (0 is 0, not 0000), while CTAS makes it bigint unsigned.
	yearAggDecl = "\x00YEARU"
	// yearColumnAggDecl is MIN/MAX of a YEAR column without GROUP BY: a
	// YEAR without ZEROFILL on the wire, a year in CTAS.
	yearColumnAggDecl = "\x00YEARC"
	// sysVar*Decl type a system variable select item (@@autocommit) by
	// its kind (catalog.SystemVariableKind): MySQL's nullable LONGLONG of
	// length 1 or 21, DOUBLE(23,6) and VAR_STRING of 21845 characters.
	sysVarDeclPrefix = "\x00SYSVAR"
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
	"TO_DAYS": intDecl, "YEAR": intUnsignedDecl, "MONTH": intDecl, "DAY": intDecl, "DAYOFMONTH": intDecl,
	"DAYOFWEEK": intDecl, "DAYOFYEAR": intDecl, "WEEKDAY": intDecl,
	"WEEK": intDecl, "WEEKOFYEAR": intDecl, "YEARWEEK": intDecl,
	"QUARTER": intDecl, "HOUR": intDecl, "MINUTE": intDecl, "SECOND": intDecl,
	"STRCMP": intDecl, "ISNULL": intDecl, "REGEXP_LIKE": intDecl,
	"INTERVAL": intDecl, "XOR": intDecl, "MEMBER_OF": intDecl,
	"CRC32":       intUnsignedDecl,
	"JSON_LENGTH": "BIGINT", "JSON_DEPTH": "BIGINT", "ORD": "BIGINT",
	"JSON_STORAGE_SIZE": "BIGINT", "JSON_STORAGE_FREE": "BIGINT",
	"TO_SECONDS": "BIGINT", "MICROSECOND": "BIGINT", "PERIOD_DIFF": "BIGINT",
	"PERIOD_ADD": "BIGINT", "BIT_COUNT": "BIGINT", "SIGN": "BIGINT",
	// BIT_AND/OR/XOR are BIGINT UNSIGNED, also over no rows (a
	// COM_STMT_PREPARE probe declared them VARCHAR).
	"BIT_AND": "BIGINT UNSIGNED", "BIT_OR": "BIGINT UNSIGNED", "BIT_XOR": "BIGINT UNSIGNED",
	"JSON_CONTAINS": "BIGINT", "JSON_CONTAINS_PATH": "BIGINT",
	"JSON_VALID": "BIGINT", "REGEXP_INSTR": "BIGINT", "JSON_SCHEMA_VALID": intDecl,
	"JSON_OVERLAPS": "BIGINT",
	"TIMESTAMPDIFF": "BIGINT", "INET_ATON": "BIGINT UNSIGNED",
	"VALIDATE_PASSWORD_STRENGTH": intDecl,
	"IS_IPV4":                    intDecl, "IS_IPV6": intDecl, "IS_IPV4_COMPAT": intDecl, "IS_IPV4_MAPPED": intDecl,
	"IS_UUID": intDecl, "TIME_TO_SEC": intDecl,
	"GTID_SUBSET": "BIGINT", "SOURCE_POS_WAIT": "BIGINT", "MASTER_POS_WAIT": "BIGINT",
	"WAIT_FOR_EXECUTED_GTID_SET": "BIGINT",
	"COUNT":                      "BIGINT", // also over no rows (a grouped join's empty result was VARCHAR)
}

// integerResultType is the declared type of an integer-valued
// expression, or false. Integer arithmetic (+ - * of integer columns,
// integer literals and integer results; INT + 1 is BIGINT in MySQL) is
// BIGINT: view and CTAS columns of a + 1 were TEXT.
func integerResultType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	if fc, ok := e.(*query.FunctionCall); ok && len(fc.Args) == 1 && len(fc.OrderBy) == 0 &&
		(strings.EqualFold(fc.Name, "MIN") || strings.EqualFold(fc.Name, "MAX")) {
		// MIN/MAX of an integer or DOUBLE expression have its type
		// (MAX(b + 0) is BIGINT, MIN(ROUND(f, 1)) DOUBLE), also over no
		// rows, which is what a COM_STMT_PREPARE probe reads.
		switch fc.Args[0].(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
		default:
			// MySQL widens an int argument to BIGINT there: CTAS of
			// MIN(MONTH(d)) is bigint, of MAX(CRC32(s)) bigint unsigned.
			t, ok := integerResultType(fc.Args[0], lookup)
			switch t {
			case intDecl:
				t = "BIGINT"
			case intUnsignedDecl:
				t = "BIGINT UNSIGNED"
				if yearCall(fc.Args[0]) {
					t = yearAggDecl
				}
			}
			return t, ok
		}
	}
	if t, ok := ifnullIntegerType(e, lookup); ok {
		return t, true
	}
	if fc, ok := e.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "NULLIF") && len(fc.Args) == 2 {
		// NULLIF(x, y) has x's type, also when it is NULL (NULLIF(a = b,
		// 0) of a false comparison went out as VARCHAR).
		if t, ok := integerResultType(fc.Args[0], lookup); ok {
			return t, true
		}
	}
	if t, ok := integerArithmeticType(e, lookup); ok {
		return t, true
	}
	if doubleArithmetic(e, lookup, 0) || doubleAggregate(e, lookup) || doubleFunction(e, lookup) || doubleLiteral(e) {
		return "DOUBLE", true // score * ? with a float argument, d + 1e0, SUM(g), 1e3
	}
	if _, ok := e.(*query.BooleanLiteral); ok {
		return intDecl, true // TRUE/FALSE are integers, also with no rows to read
	}
	if fc, ok := e.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "UNIX_TIMESTAMP") && unixTimestampIsInteger(fc, lookup) {
		return "BIGINT", true // UNIX_TIMESTAMP() and of whole-second values
	}
	if t, ok := integerLiteralType(e); ok {
		return t, true // 5 is int, 3000000000 bigint
	}
	if fc, isCall := e.(*query.FunctionCall); isCall && unsignedIntegerExpr(fc, lookup, 0) {
		// u DIV 2, MOD(u, 7) of an UNSIGNED column are BIGINT UNSIGNED.
		all := len(fc.Args) == 2
		for _, a := range fc.Args {
			all = all && integerValuedOperand(a, lookup, 0)
		}
		if all {
			// MOD(u, 7) and u DIV 2 keep int unsigned when their operands
			// fit an INT (MOD) or the dividend does (DIV), as MySQL types
			// them.
			switch {
			case strings.EqualFold(fc.Name, "INTDIV") && intSizedOperand(fc.Args[0], lookup),
				strings.EqualFold(fc.Name, "MOD") && intSizedOperand(fc.Args[0], lookup) && intSizedOperand(fc.Args[1], lookup):
				return intUnsignedDecl, true
			}
			return "BIGINT UNSIGNED", true
		}
	}
	if t, ok := unsignedBranchesType(e, lookup); ok {
		return t, true
	}
	if n, ok := integerFunctionLength(e, lookup, 0); ok {
		// ABS(i), a DIV b, a % b, COALESCE(i, 0), CASE of integers, ...
		if fc, isCall := e.(*query.FunctionCall); isCall && unsignedIntegerExpr(fc, lookup, 0) {
			if n <= 11 {
				return intUnsignedDecl, true
			}
			return "BIGINT UNSIGNED", true
		}
		if n <= 11 {
			return intDecl, true
		}
		return "BIGINT", true
	}
	switch x := e.(type) {
	case *query.FunctionCall:
		if strings.EqualFold(x.Name, query.ExtractTimeFunction) && len(x.Args) == 2 {
			// EXTRACT(HOUR ...) is int, EXTRACT(DAY_MICROSECOND ...) bigint.
			if unit, ok := x.Args[0].(*query.StringLiteral); ok && strings.HasSuffix(strings.ToUpper(unit.Value), "_MICROSECOND") {
				return "BIGINT", true
			}
			return intDecl, true
		}
		if x.Extract {
			return intDecl, true // EXTRACT(YEAR FROM d) is a signed int
		}
		t, ok := integerFunctionTypes[strings.ToUpper(x.Name)]
		return t, ok
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte,
			query.TokenGte, query.TokenNullSafeEq, query.TokenAnd, query.TokenOr:
			return intDecl, true
		case query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor, query.TokenShiftLeft, query.TokenShiftRight:
			if t, ok := binaryBitResultType(x, lookup); ok {
				return t, true // CHAR(65) << 1 is VARBINARY(4)
			}
			// flags & 4 is BIGINT UNSIGNED in MySQL, also with no rows
			// (a COM_STMT_PREPARE probe declared it VARCHAR).
			return "BIGINT UNSIGNED", true
		}
	case *query.InExpr, *query.BetweenExpr, *query.LikeExpr, *query.IsNullExpr, *query.ExistsExpr:
		return intDecl, true
	case *query.UnaryExpr:
		if x.Operator == query.TokenNot {
			return intDecl, true
		}
		if x.Operator == query.TokenBitNot {
			if t, ok := binaryBitResultType(x, lookup); ok {
				return t, true
			}
			return "BIGINT UNSIGNED", true
		}
	}
	return "", false
}

// integerDeclHint is declaredHint for intDecl and intUnsignedDecl.
func integerDeclHint(declared string) (string, bool) {
	if kind, ok := strings.CutPrefix(declared, sysVarDeclPrefix); ok {
		switch kind {
		case "b":
			return "BIGINT(1)", true
		case "u":
			return "BIGINT(21) UNSIGNED", true
		case "s":
			return "BIGINT(21)", true
		case "d":
			return "DOUBLE(23,6)", true
		}
		return "VARCHAR(21845)", true
	}
	switch declared {
	case intDecl:
		return "BIGINT", true
	case intUnsignedDecl:
		return "BIGINT UNSIGNED", true
	case yearAggDecl, yearColumnAggDecl:
		return "YEAR UNSIGNED", true // no ZEROFILL, unlike a YEAR column
	}
	return "", false
}

// integerDeclColumnType is the column type CTAS gives intDecl and
// intUnsignedDecl results.
func integerDeclColumnType(declared string) (string, bool) {
	if kind, ok := strings.CutPrefix(declared, sysVarDeclPrefix); ok {
		switch kind { // CREATE TABLE ... AS SELECT @@v, as MySQL types it
		case "b":
			return "INT", true
		case "u":
			return "BIGINT UNSIGNED", true
		case "s":
			return "BIGINT", true
		case "d":
			return "DOUBLE(22,6)", true
		}
		return "TEXT", true
	}
	switch declared {
	case intDecl:
		return "INT", true
	case intUnsignedDecl:
		return "INT UNSIGNED", true
	case yearAggDecl:
		return "BIGINT UNSIGNED", true
	case yearColumnAggDecl:
		return "YEAR", true
	}
	return "", false
}

// integerArithmeticLength is the display length MySQL gives + - * over
// signed integer operands (+/-: the longer operand's plus one, *: the
// sum), or false for other expressions.
func integerArithmeticLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	b, ok := e.(*query.BinaryExpr)
	if !ok || depth > 32 {
		return 0, false
	}
	switch b.Operator {
	case query.TokenPlus, query.TokenMinus, query.TokenStar:
	default:
		return 0, false
	}
	l, lok := arithmeticOperandLength(b.Left, lookup, depth+1)
	if !lok {
		l, lok = unsignedColumnLength(b.Left, lookup)
	}
	r, rok := arithmeticOperandLength(b.Right, lookup, depth+1)
	if !rok {
		r, rok = unsignedColumnLength(b.Right, lookup)
	}
	if !lok || !rok {
		return 0, false
	}
	if unsignedIntegerExpr(b, lookup, 0) {
		// An unsigned result has no sign: a signed column counts its
		// digits (i + c of INT and INT UNSIGNED is int unsigned).
		l, r = signDropped(b.Left, l, lookup), signDropped(b.Right, r, lookup)
	}
	if b.Operator == query.TokenStar {
		return l + r, true
	}
	return maxInt(l, r) + 1, true
}

// arithmeticOperandLength is integerOperandLength, or for a DATE,
// DATETIME, TIMESTAMP or TIME column without fractional seconds and a
// YEAR column the digits of the number arithmetic reads it as: d + 0 is
// int, t + 0 bigint, as MySQL types them also with no rows to read (a
// COM_STMT_PREPARE probe, CREATE TABLE ... AS SELECT over an empty table).
func arithmeticOperandLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	if n, ok := integerOperandLength(e, lookup, depth); ok {
		return n, true
	}
	e = minMaxColumnOperand(e)
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return 0, false
	}
	upper := strings.ToUpper(strings.TrimSpace(typ))
	if i := strings.IndexByte(upper, '('); i >= 0 && !strings.HasPrefix(upper[i:], "(0)") {
		return 0, false // fractional seconds: DECIMAL
	}
	switch hintBase(upper) {
	case "DATE":
		return 8, true
	case "DATETIME", "TIMESTAMP":
		return 14, true
	case "TIME":
		return 7, true
	case "YEAR":
		return 4, true
	}
	return 0, false
}

// signDropped is n less the sign position of a signed integer column e.
func signDropped(e query.Expression, n int, lookup func(qualifier, column string) string) int {
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return n
	}
	if m, ok := signedIntegerLength(typ); ok && m == n && n > 1 {
		return n - 1
	}
	return n
}

// unsignedColumnLength is the display length of an UNSIGNED integer
// column in arithmetic (TINYINT UNSIGNED 3, INT UNSIGNED 10), or false:
// u + 1 of a TINYINT UNSIGNED is int unsigned in MySQL's CTAS.
func unsignedColumnLength(e query.Expression, lookup func(qualifier, column string) string) (int, bool) {
	e = minMaxColumnOperand(e)
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return 0, false
	}
	upper := strings.ToUpper(strings.TrimSpace(typ))
	if !strings.Contains(upper, "UNSIGNED") || strings.Contains(upper, "ZEROFILL") {
		return 0, false
	}
	switch hintBase(upper) {
	case "TINYINT":
		return 3, true
	case "SMALLINT":
		return 5, true
	case "MEDIUMINT":
		return 8, true
	case "INT", "INTEGER":
		return 10, true
	case "BIGINT":
		return 20, true
	}
	return 0, false
}

// integerOperandLength is the display length of a signed integer-valued
// operand (MySQL's: INT 11, TINYINT 4, a literal its digits), or false.
func integerOperandLength(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	e = minMaxColumnOperand(e)
	switch x := e.(type) {
	case *query.NumberLiteral:
		if strings.ContainsAny(x.Raw, ".eExX") {
			return 0, false
		}
		return len(x.Raw), true
	case *query.UnaryExpr:
		if x.Operator == query.TokenMinus {
			return integerOperandLength(x.Expr, lookup, depth+1)
		}
	case *query.Identifier:
		return signedIntegerLength(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		return signedIntegerLength(lookup(x.Table, x.Column))
	case *query.BinaryExpr:
		return integerArithmeticLength(x, lookup, depth)
	case *query.FunctionCall:
		switch integerFunctionTypes[strings.ToUpper(x.Name)] {
		case intDecl:
			return 10, true
		case intUnsignedDecl:
			if strings.EqualFold(x.Name, "YEAR") {
				return 4, true // YEAR(d) + 1 is int unsigned
			}
			return 10, true
		case "BIGINT":
			return 21, true
		}
		if (strings.EqualFold(x.Name, "MIN") || strings.EqualFold(x.Name, "MAX")) && len(x.Args) == 1 && yearCall(x.Args[0]) {
			return 4, true // MAX(YEAR(d)) + 0 is int unsigned
		}
		return integerFunctionLength(x, lookup, depth+1)
	case *query.CaseExpr:
		return integerFunctionLength(x, lookup, depth+1)
	}
	return 0, false
}

// minMaxColumnOperand is col for MIN(col) or MAX(col), which arithmetic
// types as the column (MAX(i) + 0 is BIGINT, also over no rows), else e.
func minMaxColumnOperand(e query.Expression) query.Expression {
	fc, ok := e.(*query.FunctionCall)
	if !ok || len(fc.Args) != 1 || fc.Distinct || len(fc.OrderBy) > 0 ||
		!strings.EqualFold(fc.Name, "MIN") && !strings.EqualFold(fc.Name, "MAX") {
		return e
	}
	switch fc.Args[0].(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		return fc.Args[0]
	}
	return e
}

// signedIntegerLength is the display length of a declared signed integer
// column type, or false.
// intSizedOperand reports an integer operand of at most INT's length,
// signed or UNSIGNED.
func intSizedOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	if n, ok := unsignedColumnLength(e, lookup); ok {
		return n <= 10
	}
	n, ok := integerOperandLength(e, lookup, 0)
	return ok && n <= 11
}

func signedIntegerLength(sqlType string) (int, bool) {
	if sqlType == intDecl {
		return 11, true
	}
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	if upper == "" || strings.Contains(upper, "UNSIGNED") {
		return 0, false
	}
	switch hintBase(upper) {
	case "BOOLEAN", "BOOL":
		return 1, true
	case "TINYINT":
		if strings.HasPrefix(upper, "TINYINT(1)") {
			return 1, true
		}
		return 4, true
	case "SMALLINT":
		return 6, true
	case "MEDIUMINT":
		return 9, true
	case "INT", "INTEGER":
		return 11, true
	case "BIGINT":
		return 20, true
	}
	return 0, false
}

// integerArithmeticType is the declared type of integer arithmetic: int
// in CTAS up to MySQL's int display length (11), bigint past it; BIGINT
// on the wire either way.
func integerArithmeticType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	var n int
	var ok bool
	switch x := e.(type) {
	case *query.BinaryExpr:
		n, ok = integerArithmeticLength(x, lookup, 0)
	case *query.UnaryExpr:
		if x.Operator == query.TokenMinus { // -i is INT's length
			n, ok = integerOperandLength(x, lookup, 0)
			if !ok {
				// -u of an UNSIGNED column is signed, one longer (-a of a
				// TINYINT UNSIGNED is int).
				if m, uok := unsignedColumnLength(x.Expr, lookup); uok {
					if m+1 <= 11 {
						return intDecl, true
					}
					return "BIGINT", true
				}
			}
			if !ok && yearOperand(x.Expr, lookup) {
				n, ok = 5, true // -y is int
			}
		}
	}
	if !ok {
		// Integer arithmetic over an UNSIGNED column has no signed
		// display length; it is BIGINT UNSIGNED (u + 1).
		if _, literal := e.(*query.StringLiteral); !literal && integerValuedOperand(e, lookup, 0) && unsignedIntegerExpr(e, lookup, 0) {
			if b, isBin := e.(*query.BinaryExpr); isBin && b.Operator == query.TokenPercent &&
				intSizedOperand(b.Left, lookup) && intSizedOperand(b.Right, lookup) {
				return intUnsignedDecl, true // u % 3 is int unsigned, as MOD(u, 3)
			}
			return "BIGINT UNSIGNED", true
		}
		return "", false
	}
	if unsignedIntegerExpr(e, lookup, 0) {
		// An UNSIGNED operand makes + - * unsigned in MySQL (u + 1 of a
		// BIGINT UNSIGNED is BIGINT UNSIGNED; drivers read uint64).
		if n <= 11 {
			return intUnsignedDecl, true
		}
		return "BIGINT UNSIGNED", true
	}
	if n <= 11 {
		return intDecl, true
	}
	return "BIGINT", true
}

// integerValuedOperand reports + - * % over integer operands (literals,
// integer columns signed or not, CAST AS SIGNED/UNSIGNED).
func integerValuedOperand(e query.Expression, lookup func(qualifier, column string) string, depth int) bool {
	if depth > 16 {
		return false
	}
	switch x := e.(type) {
	case *query.NumberLiteral:
		return x.Raw != "" && !strings.ContainsAny(x.Raw, ".eExX")
	case *query.StringLiteral:
		return x.Hex // a hex or bit literal is an integer in arithmetic
	case *query.Identifier, *query.QualifiedIdentifier:
		var typ string
		if id, ok := x.(*query.Identifier); ok {
			typ = lookup("", id.Name)
		} else {
			q := x.(*query.QualifiedIdentifier)
			typ = lookup(q.Table, q.Column)
		}
		if typ == intDecl || typ == intUnsignedDecl {
			return true
		}
		switch hintBase(strings.ToUpper(typ)) {
		case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "YEAR", "BIT":
			return true // YEAR and BIT are integers in arithmetic
		}
	case *query.CastExpr:
		return strings.EqualFold(x.TypeName, "UNSIGNED") || strings.EqualFold(x.TypeName, "SIGNED")
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenPercent:
			return integerValuedOperand(x.Left, lookup, depth+1) && integerValuedOperand(x.Right, lookup, depth+1)
		}
	}
	return false
}

// unsignedIntegerExpr reports integer arithmetic MySQL types UNSIGNED:
// + - * % DIV with an UNSIGNED integer column, CAST AS UNSIGNED or such
// arithmetic as an operand (a unary minus is signed).
func unsignedIntegerExpr(e query.Expression, lookup func(qualifier, column string) string, depth int) bool {
	if depth > 16 {
		return false
	}
	switch x := e.(type) {
	case *query.NumberLiteral:
		return unsignedLiteral(x.Raw) // 18446744073709551615 + 0 is BIGINT UNSIGNED
	case *query.StringLiteral:
		return x.Hex && !x.Bit // a hex literal is an unsigned number: 0x41 - 1 is BIGINT UNSIGNED (b'1' - 2 is -1)
	case *query.Identifier, *query.QualifiedIdentifier:
		var typ string
		if id, ok := x.(*query.Identifier); ok {
			typ = lookup("", id.Name)
		} else {
			q := x.(*query.QualifiedIdentifier)
			typ = lookup(q.Table, q.Column)
		}
		if typ == intUnsignedDecl {
			return true
		}
		upper := strings.ToUpper(typ)
		if b := hintBase(upper); b == "YEAR" || b == "BIT" {
			return true // YEAR and BIT are unsigned in MySQL: y + 1 is BIGINT UNSIGNED
		}
		if !strings.Contains(upper, "UNSIGNED") {
			return false
		}
		switch hintBase(upper) {
		case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT":
			return true
		}
	case *query.CastExpr:
		return strings.EqualFold(x.TypeName, "UNSIGNED")
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenPercent:
			return unsignedIntegerExpr(x.Left, lookup, depth+1) || unsignedIntegerExpr(x.Right, lookup, depth+1)
		}
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "INTDIV", "MOD":
			for _, a := range x.Args {
				if unsignedIntegerExpr(a, lookup, depth+1) {
					return true
				}
			}
		case "YEAR":
			// YEAR(d) is a YEAR, unsigned in MySQL: YEAR(d) + 0 is BIGINT
			// UNSIGNED; EXTRACT(YEAR FROM d) is signed.
			return len(x.Args) == 1 && !x.Extract
		case "MIN", "MAX":
			if c := minMaxColumnOperand(x); c != x {
				return unsignedIntegerExpr(c, lookup, depth+1) // MAX(u) + 0 is BIGINT UNSIGNED
			}
			return len(x.Args) == 1 && yearCall(x.Args[0]) // MAX(YEAR(d)) + 0 is int unsigned
		case "CRC32":
			return len(x.Args) == 1 // CRC32(s) + 1 is int unsigned
		case "ABS", "ROUND", "TRUNCATE", "CEIL", "CEILING", "FLOOR":
			// ABS(u), ROUND(u, 1) of an UNSIGNED integer stay unsigned.
			if len(x.Args) >= 1 {
				_, ok := unsignedColumnLength(x.Args[0], lookup)
				return ok
			}
		}
	}
	return false
}

// integerDecimalPrecision is the number of digits MySQL's DECIMAL
// arithmetic counts for an integer column type (INT 10, BIGINT 19).
func integerDecimalPrecision(sqlType string) (int, bool) {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	if sqlType == intDecl {
		return 10, true
	}
	switch hintBase(upper) {
	case "TINYINT", "BOOLEAN", "BOOL":
		return 3, true
	case "SMALLINT":
		return 5, true
	case "MEDIUMINT":
		return 8, true
	case "INT", "INTEGER":
		return 10, true
	case "BIGINT":
		if strings.Contains(upper, "UNSIGNED") {
			return 20, true
		}
		return 19, true
	}
	return 0, false
}

// doubleArithmetic reports + - * / with a DOUBLE operand (a FLOAT/DOUBLE
// column, an argument bound to a float, an exponent literal or another
// such expression), which MySQL types DOUBLE whatever the other operand.
func doubleArithmetic(e query.Expression, lookup func(qualifier, column string) string, depth int) bool {
	if u, isUnary := e.(*query.UnaryExpr); isUnary && u.Operator == query.TokenMinus && depth == 0 {
		// -s of a text column and -d of a temporal one are DOUBLE.
		if _, ok := arithmeticOperandLength(u.Expr, lookup, 1); ok && !yearOperand(u.Expr, lookup) {
			if _, integer := integerOperandLength(u.Expr, lookup, 1); !integer {
				return true
			}
		}
		return doubleOperand(u.Expr, lookup, 1)
	}
	b, ok := e.(*query.BinaryExpr)
	if !ok || depth > 32 {
		return false
	}
	switch b.Operator {
	case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent:
	default:
		return false
	}
	return doubleOperand(b.Left, lookup, depth+1) || doubleOperand(b.Right, lookup, depth+1)
}

func doubleOperand(e query.Expression, lookup func(qualifier, column string) string, depth int) bool {
	switch x := e.(type) {
	case *query.NumberLiteral:
		return strings.ContainsAny(x.Raw, "eE")
	case *query.Identifier:
		return doubleType(lookup("", x.Name)) || stringValuedColumn(x, lookup)
	case *query.QualifiedIdentifier:
		return doubleType(lookup(x.Table, x.Column)) || stringValuedColumn(x, lookup)
	case *query.StringLiteral:
		// Text in arithmetic is a DOUBLE in MySQL (d + '0.0001').
		return !x.Hex
	case *query.PlaceholderExpr:
		return lookup(paramQualifier, strconv.Itoa(x.Index)) == "DOUBLE"
	case *query.UnaryExpr:
		return x.Operator == query.TokenMinus && doubleOperand(x.Expr, lookup, depth+1)
	case *query.BinaryExpr:
		return doubleArithmetic(x, lookup, depth)
	case *query.FunctionCall:
		// EXP(a) + 1 is DOUBLE, and so is 0.1 - CONCAT(a): a string
		// function's text in arithmetic (also without rows to infer it).
		return depth < 32 && (doubleFunction(x, lookup) || stringBranchesOperand(x, lookup) || textFunctionOperand(x, lookup))
	case *query.CaseExpr:
		return stringBranchesOperand(x, lookup)
	}
	return false
}

// stringBranchesOperand reports an IF, CASE, IFNULL or COALESCE whose
// branches MySQL aggregates to a string: a hex or bit literal, or a
// temporal value next to another kind (IF(1, 2, 0x41), IF(1, 1,
// CURDATE())). Arithmetic reads it as a DOUBLE (IF(1, 2, 0x41) * 1.5 is
// 3, not the DECIMAL 3.0).
func stringBranchesOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	if fc, ok := e.(*query.FunctionCall); ok {
		switch strings.ToUpper(fc.Name) {
		case "IF", "IFNULL", "COALESCE":
		default:
			return false
		}
	}
	branches, ok := valueBranches(e)
	if !ok {
		return false
	}
	temporal, other := false, false
	for _, b := range branches {
		if s, lit := b.(*query.StringLiteral); lit && s.Hex {
			return true
		}
		if stringColumnBranch(b, lookup) {
			return true // IF(c, tx, NULL) + 1 reads the text as a DOUBLE
		}
		if staticTemporalType(b, lookup, 1) != "" {
			temporal = true
		} else {
			other = true
		}
	}
	return temporal && other
}

// doubleType reports a FLOAT, DOUBLE or REAL column type, or an ENUM or
// SET, which MySQL's arithmetic and SUM/AVG read as DOUBLE (e + 0 is
// DOUBLE).
func doubleType(sqlType string) bool {
	switch hintBase(strings.ToUpper(strings.TrimSpace(sqlType))) {
	case "FLOAT", "DOUBLE", "REAL", "ENUM", "SET":
		return true
	}
	return false
}

// doubleAggregate reports SUM/AVG of a DOUBLE operand and the statistical
// aggregates, which MySQL types DOUBLE (also over no rows, which typed
// them VARCHAR).
func doubleAggregate(e query.Expression, lookup func(qualifier, column string) string) bool {
	fc, ok := e.(*query.FunctionCall)
	if !ok || len(fc.Args) != 1 {
		return false
	}
	switch strings.ToUpper(fc.Name) {
	case "SUM", "AVG":
		// A DOUBLE operand, a function of one (ROUND(f, 1), IF(c, d,
		// f)) or a string column: MySQL sums text as doubles.
		return doubleOperand(fc.Args[0], lookup, 1) || doubleFunction(fc.Args[0], lookup) || stringValuedColumn(fc.Args[0], lookup)
	case "STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP":
		return true
	}
	return false
}

// textColumnOperand reports a CHAR/VARCHAR/TEXT column, which SUM and
// AVG read as DOUBLE in MySQL (SUM(name) is DOUBLE).
// stringValuedColumn reports a column MySQL reads as a DOUBLE in
// arithmetic and SUM/AVG: character and binary strings, BLOB and TEXT
// types, ENUM, SET and JSON (b + 1, SUM(bl), e % 2, ABS(j)).
func stringValuedColumn(e query.Expression, lookup func(qualifier, column string) string) bool {
	if textColumnOperand(e, lookup) {
		return true
	}
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return false
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
	case "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB", "ENUM", "SET", "JSON":
		return true
	}
	return false
}

func textColumnOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return false
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
	case "CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT":
		return true
	}
	return false
}

// doubleLiteral reports a number literal with an exponent (1e3), MySQL's
// DOUBLE literal.
func doubleLiteral(e query.Expression) bool {
	n, ok := e.(*query.NumberLiteral)
	return ok && strings.ContainsAny(n.Raw, "eE")
}

// unixTimestampIsInteger reports UNIX_TIMESTAMP() and UNIX_TIMESTAMP of
// an integer literal or a DATE/DATETIME/TIMESTAMP column without
// fractional seconds, which MySQL types BIGINT (fractional ones are
// DECIMALs, typed by decimalScale first).
func unixTimestampIsInteger(fc *query.FunctionCall, lookup func(qualifier, column string) string) bool {
	if len(fc.Args) == 0 {
		return true
	}
	if len(fc.Args) != 1 {
		return false
	}
	var typ string
	switch a := fc.Args[0].(type) {
	case *query.NumberLiteral:
		return !strings.ContainsAny(a.Raw, ".eE")
	case *query.Identifier:
		typ = lookup("", a.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(a.Table, a.Column)
	}
	switch up := strings.ToUpper(strings.TrimSpace(typ)); up {
	case "DATE", "DATETIME", "TIMESTAMP", "DATETIME(0)", "TIMESTAMP(0)", "YEAR":
		return true
	default:
		// An integer column is a date number: UNIX_TIMESTAMP(n) is BIGINT.
		_, integer := integerColumnRank[hintBase(up)]
		return integer
	}
}

// integerColumnRank orders MySQL's integer column types by width.
var integerColumnRank = map[string]int{"TINYINT": 1, "SMALLINT": 2, "MEDIUMINT": 3, "INT": 4, "INTEGER": 4, "BIGINT": 5}

// ifnullIntegerType is IFNULL(a, b) of integers as MySQL types it, by
// aggregating its arguments' field types: an integer literal is a BIGINT
// (IFNULL(int_col, 0) and IFNULL(tinyint_col, 0) are bigint), two columns
// give the wider (IFNULL(int_col, tinyint_col) is int, IFNULL(b, b) b's).
func ifnullIntegerType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	fc, ok := e.(*query.FunctionCall)
	if !ok {
		return "", false
	}
	coalesce := strings.EqualFold(fc.Name, "COALESCE")
	if !(strings.EqualFold(fc.Name, "IFNULL") && len(fc.Args) == 2) && !(coalesce && len(fc.Args) > 0) {
		return "", false
	}
	// signedRank and unsignedRank are the widest signed and unsigned
	// arguments; a NULL argument has no type (COALESCE(n, NULL) is n's).
	signedRank, unsignedRank := 0, 0
	literal := false
	for _, a := range fc.Args {
		var declared string
		switch x := a.(type) {
		case *query.NullLiteral:
			continue
		case *query.NumberLiteral:
			if strings.ContainsAny(x.Raw, ".eE") || x.Raw == "" {
				return "", false
			}
			declared = "BIGINT"
			if coalesce && len(x.Raw) < 10 {
				// COALESCE merges a literal by its field type: COALESCE(u,
				// 0) of an INT UNSIGNED is int.
				literal = true
				continue
			}
		case *query.UnaryExpr:
			if n, isNum := x.Expr.(*query.NumberLiteral); !isNum || x.Operator != query.TokenMinus || strings.ContainsAny(n.Raw, ".eE") {
				return "", false
			}
			declared = "BIGINT"
			if n, _ := x.Expr.(*query.NumberLiteral); coalesce && len(n.Raw) < 10 {
				literal = true
				continue
			}
		case *query.Identifier:
			declared = lookup("", x.Name)
		case *query.QualifiedIdentifier:
			declared = lookup(x.Table, x.Column)
		default:
			return "", false
		}
		upper := strings.ToUpper(strings.TrimSpace(declared))
		base := hintBase(upper)
		if base == "YEAR" {
			base = "BIGINT" // a YEAR next to an integer: MySQL's bigint
			upper = base
		}
		rank, isInt := integerColumnRank[base]
		if !isInt || strings.HasPrefix(upper, "TINYINT(1)") {
			return "", false
		}
		if strings.Contains(upper, "UNSIGNED") {
			unsignedRank = maxInt(unsignedRank, rank)
		} else {
			signedRank = maxInt(signedRank, rank)
		}
	}
	best, unsigned := maxInt(signedRank, unsignedRank), signedRank == 0
	if literal {
		if unsignedRank == 5 {
			return "", false
		}
		unsigned = false
	}
	if signedRank > 0 && unsignedRank >= signedRank {
		// A signed type one size wider holds both: TINYINT and SMALLINT
		// UNSIGNED make a MEDIUMINT.
		if unsignedRank == 5 {
			return "", false
		}
		best = unsignedRank + 1
	}
	if best == 0 || coalesce && best < 4 {
		// CREATE TABLE ... SELECT makes a small COALESCE an int.
		return "", false
	}
	if literal && best == 4 && !unsigned {
		return intDecl, true // a LONGLONG on the wire, an int in CTAS
	}
	names := []string{"", "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT"}
	t := names[best]
	if unsigned {
		t += " UNSIGNED"
	}
	return t, true
}

// unsignedLiteral reports an integer literal past BIGINT that BIGINT
// UNSIGNED holds (9223372036854775808 to 18446744073709551615): MySQL
// types it BIGINT UNSIGNED, and only larger ones DECIMAL.
func unsignedLiteral(raw string) bool {
	if !query.BigIntegerLiteral(raw) || strings.HasPrefix(raw, "-") {
		return false
	}
	_, err := strconv.ParseUint(raw, 10, 64)
	return err == nil
}

// yearOperand reports a YEAR column.
func yearOperand(e query.Expression, lookup func(qualifier, column string) string) bool {
	var typ string
	switch x := e.(type) {
	case *query.Identifier:
		typ = lookup("", x.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(x.Table, x.Column)
	default:
		return false
	}
	return hintBase(strings.ToUpper(strings.TrimSpace(typ))) == "YEAR"
}

// unsignedBranchesType is the type of COALESCE/IF/CASE/GREATEST/... whose
// branches are integers, one of them BIGINT UNSIGNED: BIGINT UNSIGNED
// when all are (IF(c, NULL, ~0), also when the row's value is NULL), else
// MySQL's DECIMAL(21,0), which holds both ranges (IF(c, -1, ~0)).
func unsignedBranchesType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	branches, ok := valueBranches(e)
	if !ok {
		return "", false
	}
	unsigned, signed, wide, int32 := 0, 0, false, false
	bigintColumn := false
	for _, b := range branches {
		if n, ok := unsignedColumnLength(b, lookup); ok && n <= 10 && b == minMaxColumnOperand(b) {
			// An INT UNSIGNED (or smaller) column merges by its field
			// type: IF(c, u, -1) is int, IF(c, u, b) of a BIGINT b bigint.
			unsigned++
			continue
		}
		if _, isNull := b.(*query.NullLiteral); isNull {
			continue
		}
		switch x := b.(type) {
		case *query.Identifier:
			bigintColumn = bigintColumn || hintBase(strings.ToUpper(lookup("", x.Name))) == "BIGINT"
		case *query.QualifiedIdentifier:
			bigintColumn = bigintColumn || hintBase(strings.ToUpper(lookup(x.Table, x.Column))) == "BIGINT"
		}
		t, ok := integerResultType(b, lookup)
		if !ok {
			return "", false
		}
		switch t {
		case "BIGINT UNSIGNED":
			unsigned++
			wide = true
		case intUnsignedDecl:
			unsigned++
			if fc, isCall := b.(*query.FunctionCall); !isCall || !strings.EqualFold(fc.Name, "YEAR") {
				int32 = true // ten digits, no room for a sign in INT
			}
		case intDecl, "BIGINT":
			signed++
		default:
			return "", false
		}
	}
	ifnull := false
	if fc, ok := e.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "IFNULL") {
		ifnull = true // MySQL's IFNULL widens an INT UNSIGNED to BIGINT
	}
	switch {
	case unsigned == 0:
		return "", false
	case signed == 0 && (wide || ifnull):
		return "BIGINT UNSIGNED", true
	case signed == 0:
		return intUnsignedDecl, true
	case !wide && int32:
		return "DECIMAL(10,0)", true // COALESCE(CRC32(s), 1)
	case !wide && (ifnull || bigintColumn):
		return "BIGINT", true
	case !wide:
		// An INT UNSIGNED next to a signed integer fits BIGINT:
		// COALESCE(YEAR(d), -1) is int.
		return intDecl, true
	}
	return "DECIMAL(21,0)", true
}

// yearCall reports YEAR(d).
func yearCall(e query.Expression) bool {
	fc, ok := e.(*query.FunctionCall)
	return ok && strings.EqualFold(fc.Name, "YEAR") && len(fc.Args) == 1 && !fc.Extract
}

// systemVariableDecl is the declared type of a system variable select
// item: an @@v identifier, or the literal a session's value of it was
// substituted as.
func systemVariableDecl(e query.Expression) (string, bool) {
	name := ""
	switch x := e.(type) {
	case *query.Identifier:
		if strings.HasPrefix(x.Name, "@@") {
			name = x.Name
		}
	case *query.NumberLiteral:
		name = x.SysVar
		if name == "" && x.UserVar != "" && !strings.ContainsAny(x.Raw, ".eE") {
			// An integer user variable: BIGINT of length 21, as MySQL
			// types it (unsigned past BIGINT).
			if _, err := strconv.ParseInt(x.Raw, 10, 64); err == nil {
				return sysVarDeclPrefix + "s", true
			}
			if _, err := strconv.ParseUint(x.Raw, 10, 64); err == nil {
				return sysVarDeclPrefix + "u", true
			}
		}
	case *query.StringLiteral:
		name = x.SysVar
	}
	if name == "" {
		return "", false
	}
	return sysVarDeclPrefix + string(catalog.SystemVariableKind(name)), true
}

// predicateLengthFunctions are the integer functions MySQL sends with a
// display length below BIGINT's (its max_length): truth values 1,
// STRCMP and INTERVAL 2.
var predicateLengthFunctions = map[string]int{
	"ISNULL": 1, "REGEXP_LIKE": 1, "MEMBER_OF": 1, "XOR": 1, "IS_IPV4": 1,
	"IS_IPV6": 1, "IS_IPV4_COMPAT": 1, "IS_IPV4_MAPPED": 1, "IS_UUID": 1,
	"JSON_OVERLAPS": 1, "JSON_SCHEMA_VALID": 1, "IS_FREE_LOCK": 1,
	"IS_TRUE": 1, "IS_FALSE": 1, "IS_UNKNOWN": 1, "STRCMP": 2, "INTERVAL": 2,
}

// predicateDisplayLength is the display length MySQL sends for a select
// item that is a truth value (a = b, IN, LIKE, IS NULL, NOT, AND, TRUE,
// EXISTS, ...), or 0: they are LONGLONG of length 1, not 20.
func predicateDisplayLength(e query.Expression) int {
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte,
			query.TokenGte, query.TokenNullSafeEq, query.TokenAnd, query.TokenOr:
			return 1
		}
	case *query.InExpr, *query.BetweenExpr, *query.LikeExpr, *query.IsNullExpr, *query.ExistsExpr, *query.BooleanLiteral:
		return 1
	case *query.UnaryExpr:
		if x.Operator == query.TokenNot {
			return 1
		}
	case *query.FunctionCall:
		if len(x.OrderBy) == 0 && !x.Distinct {
			return predicateLengthFunctions[strings.ToUpper(x.Name)]
		}
	}
	return 0
}

// predicateLengths is predicateDisplayLength per result column of a
// select list without stars, or nil.
func predicateLengths(stmt *query.SelectStmt, n int) []int {
	if stmt == nil || len(stmt.Columns) != n {
		return nil
	}
	var out []int
	for i, col := range stmt.Columns {
		expr := col
		if a, ok := col.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		if l := predicateDisplayLength(expr); l > 0 {
			if out == nil {
				out = make([]int, n)
			}
			out[i] = l
		}
	}
	return out
}

// textFunctionOperand reports a string function, whose result MySQL
// reads as a DOUBLE in arithmetic (CONCAT(a) + 1, CONCAT(0x41) + 1).
func textFunctionOperand(fc *query.FunctionCall, _ func(qualifier, column string) string) bool {
	return query.TextTypedExpression(fc)
}

// functionDisplayLengths are the display lengths MySQL 8.4 sends for
// integer functions (LENGTH(s) is 10, MONTH(d) 3, JSON_LENGTH(j) 21).
var functionDisplayLengths = map[string]int{
	"SIGN": 21, "COUNT": 21, "UNIX_TIMESTAMP": 21, "BIT_AND": 21, "BIT_OR": 21, "BIT_XOR": 21,
	"YEARWEEK": 7, "WEEKOFYEAR": 3, "WEEKDAY": 2, "WEEK": 3, "VALIDATE_PASSWORD_STRENGTH": 10,
	"TO_SECONDS": 21, "TO_DAYS": 8, "TIME_TO_SEC": 10, "TIMESTAMPDIFF": 21, "SECOND": 3,
	"REGEXP_INSTR": 21, "QUARTER": 2, "POSITION": 11, "PERIOD_DIFF": 21, "PERIOD_ADD": 21,
	"ORD": 21, "OCTET_LENGTH": 10, "MONTH": 3, "MINUTE": 3, "MICROSECOND": 21, "LOCATE": 11,
	"LENGTH": 10, "JSON_VALID": 21, "JSON_STORAGE_SIZE": 21, "JSON_STORAGE_FREE": 21,
	"JSON_LENGTH": 21, "JSON_DEPTH": 21, "JSON_CONTAINS_PATH": 21, "JSON_CONTAINS": 21,
	"INSTR": 11, "INET_ATON": 21, "HOUR": 4, "GTID_SUBSET": 21, "FIND_IN_SET": 3, "FIELD": 3,
	"DAYOFYEAR": 4, "DAYOFWEEK": 2, "DAYOFMONTH": 3, "DAY": 3, "DATEDIFF": 9, "CRC32": 10,
	"CHAR_LENGTH": 10, "CHARACTER_LENGTH": 10, "BIT_LENGTH": 10, "BIT_COUNT": 21, "ASCII": 3,
}

// unsignedLengthFunctions are the functions of functionDisplayLengths
// whose length has no sign position.
var unsignedLengthFunctions = map[string]bool{
	"LENGTH": true, "OCTET_LENGTH": true, "CHAR_LENGTH": true, "CHARACTER_LENGTH": true,
	"BIT_LENGTH": true, "CRC32": true, "ASCII": true, "VALIDATE_PASSWORD_STRENGTH": true, "TIME_TO_SEC": true,
}

// integerDisplayLength is the display length MySQL sends for an integer
// expression: its decimal precision plus a sign position when signed (1
// is 2, v + 1 of an INT 12, v * v 21, u + 1 of an INT UNSIGNED 11), and
// 21 for bit operations; false for other expressions and plain columns,
// which keep their column's length.
func integerDisplayLength(e query.Expression, lookup func(qualifier, column string) string) (int, bool) {
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		return 0, false
	case *query.UnaryExpr:
		if x.Operator == query.TokenBitNot {
			return 21, true
		}
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor, query.TokenShiftLeft, query.TokenShiftRight:
			return 21, true
		}
	case *query.FunctionCall:
		up := strings.ToUpper(x.Name)
		if n := functionDisplayLengths[up]; n > 0 {
			return n, true
		}
		switch up {
		case "CEIL", "CEILING", "FLOOR", "ROUND", "TRUNCATE":
			return 21, true // of an integer (others are no integer hint)
		case "MIN", "MAX", "ANY_VALUE":
			if len(x.Args) == 1 && len(x.OrderBy) == 0 {
				switch x.Args[0].(type) {
				case *query.Identifier, *query.QualifiedIdentifier:
					return 0, false // the column's own length
				}
				return integerDisplayLength(x.Args[0], lookup)
			}
		}
	case *query.WindowExpr:
		switch strings.ToUpper(x.Function) {
		case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT", "BIT_AND", "BIT_OR", "BIT_XOR":
			return 21, true
		case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "LAG", "LEAD":
			// The argument's length; a column's its type's, not its
			// display width (MAX(t) OVER () of a TINYINT is 4).
			if len(x.Args) == 0 {
				return 0, false
			}
			switch a := x.Args[0].(type) {
			case *query.Identifier, *query.QualifiedIdentifier:
				var typ string
				if id, ok := a.(*query.Identifier); ok {
					typ = lookup("", id.Name)
				} else {
					q := a.(*query.QualifiedIdentifier)
					typ = lookup(q.Table, q.Column)
				}
				switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
				case "YEAR", "BOOL", "BOOLEAN":
					return 4, true // MAX(y) OVER () of a YEAR or BOOL is 4 long
				}
				if n, ok := unsignedColumnLength(a, lookup); ok {
					return n, true
				}
				if n, ok := signedIntegerLength(typ); ok && n > 1 && typ != intDecl {
					return n, true
				}
				return 0, false
			}
			return integerDisplayLength(x.Args[0], lookup)
		}
		return 0, false
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "SIGNED", "SIGNED INTEGER", "INTEGER", "INT", "UNSIGNED", "UNSIGNED INTEGER":
			return 21, true
		}
	}
	if branches := lengthBranches(e); branches != nil {
		// IF, CASE, IFNULL, COALESCE, GREATEST, LEAST, NULLIF: the
		// longest branch (IF(v, 1, 0) is 2, IFNULL(v, 0) of an INT 11).
		best := 0
		for _, b := range branches {
			if l, isNull := b.(*query.NullLiteral); isNull && l != nil {
				continue
			}
			n, ok := branchDisplayLength(b, lookup)
			if !ok {
				return 0, false
			}
			best = maxInt(best, n)
		}
		return best, best > 0
	}
	p, unsigned, ok := integerPrecision(e, lookup, 0)
	if !ok {
		return 0, false
	}
	if !unsigned {
		p++
	}
	return p, true
}

// lengthBranches are the value branches of an IF, CASE (a missing ELSE
// is NULL), IFNULL, COALESCE, GREATEST, LEAST or NULLIF, or nil.
func lengthBranches(e query.Expression) []query.Expression {
	switch x := e.(type) {
	case *query.CaseExpr:
		var out []query.Expression
		for _, w := range x.Whens {
			out = append(out, w.Result)
		}
		if x.Else != nil {
			out = append(out, x.Else)
		}
		return out
	case *query.FunctionCall:
		if branches, ok := valueBranches(x); ok {
			return branches
		}
	}
	return nil
}

// branchDisplayLength is a branch's display length: an integer column's
// type's (INT 11, TINYINT UNSIGNED 3), else integerDisplayLength's.
func branchDisplayLength(e query.Expression, lookup func(qualifier, column string) string) (int, bool) {
	switch a := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		if n, ok := unsignedColumnLength(a, lookup); ok {
			return n, true
		}
		var typ string
		if id, ok := a.(*query.Identifier); ok {
			typ = lookup("", id.Name)
		} else {
			q := a.(*query.QualifiedIdentifier)
			typ = lookup(q.Table, q.Column)
		}
		if n, ok := signedIntegerLength(typ); ok && typ != intDecl {
			return n, true
		}
		return 0, false
	}
	return integerDisplayLength(e, lookup)
}

// integerPrecision is the decimal precision and signedness MySQL gives an
// integer expression (Item::decimal_precision: + and - one more digit
// than the longer operand, * the sum, % the longer, unary minus its
// operand's, signed), or false.
func integerPrecision(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool, bool) {
	if depth > 32 {
		return 0, false, false
	}
	switch x := e.(type) {
	case *query.NumberLiteral:
		if x.Raw == "" || strings.ContainsAny(x.Raw, ".eExX") {
			return 0, false, false
		}
		digits := strings.TrimLeft(x.Raw, "+-")
		if u, err := strconv.ParseUint(digits, 10, 64); err == nil && u > math.MaxInt64 {
			return len(digits), true, true
		}
		return len(digits), false, true
	case *query.Identifier, *query.QualifiedIdentifier:
		var typ string
		if id, ok := x.(*query.Identifier); ok {
			typ = lookup("", id.Name)
		} else {
			q := x.(*query.QualifiedIdentifier)
			typ = lookup(q.Table, q.Column)
		}
		if n, ok := unsignedColumnLength(x, lookup); ok {
			return n, true, true
		}
		switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
		case "BOOLEAN", "BOOL", "TINYINT":
			if !strings.Contains(strings.ToUpper(typ), "UNSIGNED") {
				return 3, false, true // TINYINT(1) has TINYINT's precision
			}
		case "YEAR":
			return 4, true, true
		}
		if n, ok := arithmeticOperandLength(x, lookup, depth+1); ok {
			if _, plain := signedIntegerLength(typ); !plain {
				return n, false, true // d + 0 reads a date as its number's digits
			}
		}
		if n, ok := signedIntegerLength(typ); ok && n > 1 && typ != intDecl {
			return n - 1, false, true
		}
		return 0, false, false
	case *query.UnaryExpr:
		if x.Operator != query.TokenMinus {
			return 0, false, false
		}
		p, _, ok := integerPrecision(x.Expr, lookup, depth+1)
		return p, false, ok
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenPercent:
		default:
			return 0, false, false
		}
		lp, lu, lok := integerPrecision(x.Left, lookup, depth+1)
		rp, ru, rok := integerPrecision(x.Right, lookup, depth+1)
		if !lok || !rok {
			return 0, false, false
		}
		switch x.Operator {
		case query.TokenStar:
			return lp + rp, lu || ru, true
		case query.TokenPercent:
			return maxInt(lp, rp), lu, true
		}
		return maxInt(lp, rp) + 1, lu || ru, true
	case *query.FunctionCall:
		if len(x.OrderBy) > 0 || x.Distinct {
			return 0, false, false
		}
		up := strings.ToUpper(x.Name)
		if up == "YEAR" && len(x.Args) == 1 && !x.Extract {
			return 4, true, true // YEAR(d) + 1 is 5
		}
		if n := functionDisplayLengths[up]; n > 0 {
			if unsignedLengthFunctions[up] {
				return n, true, true // LENGTH(s) + 1 is 11
			}
			return n - 1, false, true // MONTH(d) + 1 is 4, COUNT(*) + 1 22
		}
		switch up {
		case "ABS":
			if len(x.Args) == 1 {
				return integerPrecision(x.Args[0], lookup, depth+1)
			}
		case "MOD":
			if len(x.Args) == 2 {
				return integerPrecision(&query.BinaryExpr{Left: x.Args[0], Operator: query.TokenPercent, Right: x.Args[1]}, lookup, depth)
			}
		case "INTDIV":
			if len(x.Args) == 2 {
				if _, _, ok := integerPrecision(x.Args[1], lookup, depth+1); ok {
					return integerPrecision(x.Args[0], lookup, depth+1)
				}
			}
		}
	}
	return 0, false, false
}
