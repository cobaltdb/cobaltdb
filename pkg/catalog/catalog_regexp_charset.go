package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// binaryResultFunctions always return a binary string in MySQL.
var binaryResultFunctions = map[string]bool{
	"UNHEX": true, "FROM_BASE64": true, "COMPRESS": true, "UNCOMPRESS": true,
	"UUID_TO_BIN": true, "AES_ENCRYPT": true, "AES_DECRYPT": true, "RANDOM_BYTES": true,
	"INET6_ATON": true, "ST_ASBINARY": true, "ST_ASWKB": true, "ST_BUFFER_STRATEGY": true,
	"CHAR": true, // CHAR(n, ...) without USING utf8mb4 (CHAR_UTF8)
}

// geometryResultFunctions return a geometry, a binary string in MySQL:
// CHARSET(POINT(1, 1)) is binary and REGEXP_LIKE(POINT(1, 1), 'x') 3995.
var geometryResultFunctions = map[string]bool{
	"POINT": true, "LINESTRING": true, "POLYGON": true, "MULTIPOINT": true, "MULTILINESTRING": true,
	"MULTIPOLYGON": true, "GEOMETRYCOLLECTION": true, "GEOMCOLLECTION": true, "ST_GEOMFROMGEOJSON": true,
	"ST_ENVELOPE": true, "ST_CENTROID": true, "ST_MAKEENVELOPE": true, "ST_STARTPOINT": true,
	"ST_ENDPOINT": true, "ST_POINTN": true, "ST_GEOMETRYN": true, "ST_EXTERIORRING": true,
	"ST_INTERIORRINGN": true, "ST_POINTFROMGEOHASH": true, "ST_SWAPXY": true, "ST_VALIDATE": true,
	"ST_CONVEXHULL": true, "ST_SIMPLIFY": true, "ST_BUFFER": true, "ST_LINEINTERPOLATEPOINT": true,
	"ST_LINEINTERPOLATEPOINTS": true, "ST_POINTATDISTANCE": true, "ST_COLLECT": true, "ST_UNION": true,
	"ST_INTERSECTION": true, "ST_DIFFERENCE": true, "ST_SYMDIFFERENCE": true, "ST_TRANSFORM": true,
	"ST_GEOMCOLLFROMTXT": true,
}

// geometryResultCall reports a call returning a geometry: the functions
// above, ST_xFROMTEXT/ST_xFROMWKB, and the setter forms of ST_SRID, ST_X,
// ST_Y, ST_LATITUDE and ST_LONGITUDE.
func geometryResultCall(name string, args int) bool {
	switch name {
	case "ST_SRID", "ST_X", "ST_Y", "ST_LATITUDE", "ST_LONGITUDE":
		return args == 2
	}
	return geometryResultFunctions[name] || (strings.HasPrefix(name, "ST_") &&
		(strings.HasSuffix(name, "FROMTEXT") || strings.HasSuffix(name, "FROMWKB")))
}

// binaryArgPositions are the arguments whose character set decides a
// string function's, as MySQL aggregates them (the others are converted
// to it): LPAD('a', 3, 0x62) and REPLACE('a', 0x61, 'b') are utf8mb4,
// EXPORT_SET(5, 'a', 0x62) and ELT(1, 'a', 0x61) binary. A negative entry
// -n means every argument from n on; NULL arguments do not count.
var binaryArgPositions = map[string][]int{
	"LEFT": {0}, "RIGHT": {0}, "SUBSTRING": {0}, "SUBSTR": {0}, "MID": {0},
	"LPAD": {0}, "RPAD": {0}, "REPEAT": {0}, "INSERT": {0}, "REPLACE": {0},
	"NULLIF": {0}, "SUBSTRING_INDEX": {0}, "SOUNDEX": {0}, "REVERSE": {0},
	"MYSQL_TRIM": {0}, "EXPORT_SET": {1, 2, 3}, "MAKE_SET": {-1}, "ELT": {-1},
}

// positionedArgs lists args at positions (binaryArgPositions' form).
func positionedArgs(args []query.Expression, positions []int) []query.Expression {
	var out []query.Expression
	for _, p := range positions {
		if p < 0 {
			if -p < len(args) {
				out = append(out, args[-p:]...)
			}
			continue
		}
		if p < len(args) {
			out = append(out, args[p])
		}
	}
	return out
}

// nullStringCall reports a string function whose arguments deciding its
// character set (binaryArgPositions, else collationArgs) are all NULL
// literals or such calls: NULL is a binary string in MySQL, so
// CHARSET(LEFT(NULL, 2)) is binary and REGEXP_LIKE(LOWER(NULL), 'a')
// 3995. IFNULL, COALESCE, NULLIF and IF fold to a NULL constant, and
// aggregates and GREATEST/LEAST are left out.
func nullStringCall(e query.Expression, depth int) bool {
	fc, ok := unaliased(e).(*query.FunctionCall)
	if !ok || depth > 16 {
		return false
	}
	name := strings.ToUpper(fc.Name)
	switch name {
	case "IFNULL", "COALESCE", "NULLIF", "IF", "IIF", "MIN", "MAX", "ANY_VALUE", "GREATEST", "LEAST":
		return false
	}
	var args []query.Expression
	if positions, ok := binaryArgPositions[name]; ok {
		args = positionedArgs(fc.Args, positions)
	} else if collationKeepingFunctions[name] {
		args = collationArgs(fc)
	}
	if len(args) == 0 {
		return false
	}
	for _, a := range args {
		if _, null := unaliased(a).(*query.NullLiteral); !null && !nullStringCall(a, depth+1) {
			return false
		}
	}
	return true
}

// binaryStringExpr reports an expression MySQL types as a binary string
// in a regular expression call: hex and _binary literals, CAST AS
// BINARY, BINARY/VARBINARY columns (a BLOB is matched as text there),
// the functions that return one, and string functions and
// IF/CASE/COALESCE with such an argument.
// With blob, BLOB columns count too (string functions work on their
// bytes; regular expressions read them as text).
func binaryStringExpr(e query.Expression, ctx *EvalContext, depth int, blob bool) bool {
	if depth > 16 {
		return false
	}
	binaryColumn := func(col *ColumnDef) bool {
		if col == nil {
			return false
		}
		d, ok := mysqlDeclaredColumnType(col.SQLType)
		if blob {
			return ok && binaryDataType(d.dataType)
		}
		return ok && (d.dataType == "binary" || d.dataType == "varbinary")
	}
	switch x := unaliased(e).(type) {
	case *query.StringLiteral:
		return x.Hex || strings.EqualFold(x.Introducer, "_binary")
	case *query.CastExpr:
		return strings.EqualFold(x.TypeName, "BINARY")
	case *query.Identifier:
		return binaryColumn(ctx.columnNamed("", x.Name))
	case *query.QualifiedIdentifier:
		return binaryColumn(ctx.columnNamed(x.Table, x.Column))
	case *query.SubqueryExpr:
		return binaryColumn(subqueryItemColumn(x, ctx))
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if binaryResultFunctions[name] || geometryResultCall(name, len(x.Args)) || nullStringCall(x, 0) {
			return true
		}
		if blob || depth > 0 {
			// A search function's number is a string of its comparison's
			// character set in string functions: LOCATE('x', 0xE2) next to
			// a binary string converts nothing (INSERT(LOCATE(0xC3, 0xE2),
			// 1, 1, 0xFF) is 0xFF, CHARSET(CONCAT(INSTR(0xC3, 'x'), 'a'))
			// binary, and REGEXP_INSTR(CONCAT(FIELD(0x61, 'a')), 'a') 3995),
			// while a regular expression given the number itself reads it
			// as text.
			if i := searchedArgument(name, len(x.Args)); i >= 0 {
				return binaryStringExpr(x.Args[i], ctx, depth+1, blob)
			}
		}
		if name == query.CollateFunction && len(x.Args) == 2 {
			// BINARY x is a binary string (CHARSET 'binary'), as CAST(x AS
			// BINARY): LEFT(BINARY 'ß', 1) is 0xC3. The parser writes it as
			// COLLATE 'binary', a name COLLATE itself refuses.
			lit, ok := x.Args[1].(*query.StringLiteral)
			return ok && strings.EqualFold(lit.Value, "binary")
		}
		if positions, ok := binaryArgPositions[name]; ok {
			args := positionedArgs(x.Args, positions)
			implicit := ctx.implicitTextAmong(args)
			for _, a := range args {
				if _, null := a.(*query.NullLiteral); !null && !nullStringCall(a, 0) && binaryStringExpr(a, ctx, depth+1, blob) &&
					!(implicit && ctx.binaryLiteralOperand(unaliased(a))) {
					return true
				}
			}
			return false
		}
		if collationKeepingFunctions[name] {
			args := collationArgs(x)
			implicit := ctx.implicitTextAmong(args)
			for _, a := range args {
				// A NULL argument, or a string function of NULLs, gives way
				// to the others: CONCAT(LOWER(NULL), 'a') is utf8mb4.
				if !nullStringCall(a, 0) && binaryStringExpr(a, ctx, depth+1, blob) && !(implicit && ctx.binaryLiteralOperand(unaliased(a))) {
					return true
				}
			}
		}
	case *query.CaseExpr:
		for _, w := range x.Whens {
			if w != nil && binaryStringExpr(w.Result, ctx, depth+1, blob) {
				return true
			}
		}
		if x.Else != nil && binaryStringExpr(x.Else, ctx, depth+1, blob) {
			return true
		}
	}
	return false
}

// implicitTextAmong reports a character string of implicit derivation
// among args (a CHAR/VARCHAR/TEXT/ENUM/SET column, CAST(x AS CHAR), a
// string function of one): its collation beats a coercible binary
// literal's in MySQL's aggregation, so CONCAT(c, 0x41) is c's collation,
// not binary.
func (ctx *EvalContext) implicitTextAmong(args []query.Expression) bool {
	if ctx == nil {
		return false
	}
	for _, a := range args {
		a = unaliased(a)
		if ctx.IsTextColumn(a) || ctx.implicitCharOperand(a) {
			return true
		}
		if fc, ok := a.(*query.FunctionCall); ok {
			if n := strings.ToUpper(fc.Name); collationKeepingFunctions[n] && n != "MIN" && n != "MAX" && n != "ANY_VALUE" &&
				ctx.implicitTextAmong(collationArgs(fc)) {
				return true
			}
		}
	}
	return false
}

// ImplicitText implements query.ImplicitTextEvaluator.
func (ctx *EvalContext) ImplicitText(e query.Expression) bool {
	return ctx.implicitTextAmong([]query.Expression{e})
}

// searchedArgument is the position of the string a search function
// searches, which decides its comparison's character set in MySQL 8.4
// (FIELD's first argument), or -1.
func searchedArgument(name string, n int) int {
	switch name {
	case "LOCATE", "POSITION":
		if n >= 2 {
			return 1
		}
	case "INSTR", "FIELD":
		if n >= 2 {
			return 0
		}
	}
	return -1
}

// RegexpOperandCharset implements query.RegexpCharsetEvaluator.
func (ctx *EvalContext) RegexpOperandCharset(e query.Expression) (string, bool, bool) {
	if ctx != nil && foldsToNullPad(e, ctx) {
		return "", false, false
	}
	if fc, ok := unaliased(e).(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "REGEXP_REPLACE") {
		// A LONGTEXT MySQL matches against binary and character strings
		// alike: REGEXP_LIKE(REGEXP_REPLACE('a', 'a', 'b'), 0x62) is 1.
		return "", false, false
	}
	if binaryStringExpr(e, ctx, 0, false) {
		return "binary", true, true
	}
	if ctx == nil || ctx.Catalog == nil {
		return "", false, false
	}
	if name, ok := ctx.ReportedCollationName(unaliased(e)); ok && name != "binary" {
		return name, false, true
	}
	return "", false, false
}

// IsBinaryString implements query.BinaryStringEvaluator.
func (ctx *EvalContext) IsBinaryString(e query.Expression) bool {
	if ctx == nil {
		return false
	}
	return binaryStringExpr(e, ctx, 0, true)
}

// foldsToNullPad reports an LPAD/RPAD whose length, or a REPEAT whose
// count, is a constant that is NULL or below zero: MySQL folds the call
// to a constant when it resolves it, so a regular expression function
// meets no binary operand there (REGEXP_INSTR(RPAD(0x61, -1, 'x'), 'a')
// is NULL, not 3995).
func foldsToNullPad(e query.Expression, ctx *EvalContext) bool {
	fc, ok := unaliased(e).(*query.FunctionCall)
	if !ok {
		return false
	}
	switch name := strings.ToUpper(fc.Name); {
	case (name == "LPAD" || name == "RPAD") && len(fc.Args) == 3, name == "REPEAT" && len(fc.Args) == 2:
	default:
		return false
	}
	var literal func(query.Expression) bool
	literal = func(a query.Expression) bool {
		switch x := a.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral, *query.NullLiteral:
			return true
		case *query.UnaryExpr:
			return literal(x.Expr)
		case *query.BinaryExpr:
			return literal(x.Left) && literal(x.Right)
		}
		return false
	}
	if !literal(fc.Args[1]) {
		return false
	}
	v, err := evaluateExpression(ctx.Catalog, nil, nil, fc.Args[1], nil)
	if err != nil {
		return false
	}
	if v == nil {
		return true
	}
	n, ok := toFloat64(quietArithmeticOperand(v))
	return ok && n < 0
}
