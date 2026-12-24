package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// binaryResultFunctions always return a binary string in MySQL.
var binaryResultFunctions = map[string]bool{
	"UNHEX": true, "FROM_BASE64": true, "COMPRESS": true, "UNCOMPRESS": true,
	"UUID_TO_BIN": true, "AES_ENCRYPT": true, "AES_DECRYPT": true, "RANDOM_BYTES": true,
	"CHAR": true, // CHAR(n, ...) without USING utf8mb4 (CHAR_UTF8)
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
		if binaryResultFunctions[name] {
			return true
		}
		if name == query.CollateFunction && len(x.Args) == 2 {
			// BINARY x is a binary string (CHARSET 'binary'), as CAST(x AS
			// BINARY): LEFT(BINARY 'ß', 1) is 0xC3. The parser writes it as
			// COLLATE 'binary', a name COLLATE itself refuses.
			lit, ok := x.Args[1].(*query.StringLiteral)
			return ok && strings.EqualFold(lit.Value, "binary")
		}
		if positions, ok := binaryArgPositions[name]; ok {
			for _, a := range positionedArgs(x.Args, positions) {
				if _, null := a.(*query.NullLiteral); !null && binaryStringExpr(a, ctx, depth+1, blob) {
					return true
				}
			}
			return false
		}
		if collationKeepingFunctions[name] {
			for _, a := range collationArgs(x) {
				if binaryStringExpr(a, ctx, depth+1, blob) {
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

// RegexpOperandCharset implements query.RegexpCharsetEvaluator.
func (ctx *EvalContext) RegexpOperandCharset(e query.Expression) (string, bool, bool) {
	if binaryStringExpr(e, ctx, 0, false) {
		return "binary", true, true
	}
	if ctx == nil || ctx.Catalog == nil {
		return "", false, false
	}
	if name, ok := ctx.ExprCollationName(unaliased(e)); ok && name != "binary" {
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
