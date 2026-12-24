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
