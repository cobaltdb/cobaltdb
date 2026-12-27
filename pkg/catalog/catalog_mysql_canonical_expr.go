package catalog

import (
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// mysqlCanonicalExpr writes an expression as MySQL 8.4 prints generated
// columns and functional key parts in SHOW CREATE TABLE: every binary
// operation parenthesized, function names and keywords in lower case,
// columns backquoted, strings with the _utf8mb4 introducer, commas without
// spaces, `j->>'$.k'` as json_unquote(json_extract(...)). ok is false for
// a shape it does not know; callers then keep the stored text
// (mysqlExprText).
func mysqlCanonicalExpr(text string) (string, bool) {
	expr, err := query.ParseExpression(text)
	if err != nil {
		return "", false
	}
	var b strings.Builder
	if !writeCanonicalExpr(&b, expr) {
		return "", false
	}
	return b.String(), true
}

// mysqlGeneratedText is a generated column's or functional key part's
// expression as SHOW CREATE TABLE prints it.
func mysqlGeneratedText(text string) string {
	if out, ok := mysqlCanonicalExpr(text); ok {
		return out
	}
	return mysqlExprText(text)
}

var canonicalBinaryOps = map[query.TokenType]string{
	query.TokenPlus: "+", query.TokenMinus: "-", query.TokenStar: "*", query.TokenSlash: "/",
	query.TokenPercent: "%", query.TokenEq: "=", query.TokenNeq: "<>", query.TokenLt: "<",
	query.TokenGt: ">", query.TokenLte: "<=", query.TokenGte: ">=", query.TokenAnd: "and",
	query.TokenOr: "or", query.TokenNullSafeEq: "<=>", query.TokenBitAnd: "&", query.TokenBitOr: "|",
}

// canonicalNegated are the comparisons MySQL prints for NOT (a op b).
var canonicalNegated = map[query.TokenType]string{
	query.TokenEq: "<>", query.TokenNeq: "=", query.TokenLt: ">=", query.TokenGt: "<=",
	query.TokenLte: ">", query.TokenGte: "<",
}

func canonicalString(s string) string {
	return "_utf8mb4'" + strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(s) + "'"
}

// canonicalBinaryString is a _binary string as MySQL's SHOW CREATE TABLE
// prints it: bytes that are no UTF-8 as '?', NUL as \0.
func canonicalBinaryString(s string) string {
	var b strings.Builder
	b.WriteString("_binary'")
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size <= 1:
			b.WriteByte('?')
		case r == 0:
			b.WriteString(`\0`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\'':
			b.WriteString(`\'`)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	b.WriteByte('\'')
	return b.String()
}

func writeCanonicalListCtx(b *strings.Builder, ctx *viewWriter, list []query.Expression) bool {
	for i, e := range list {
		if i > 0 {
			b.WriteByte(',')
		}
		if !writeCanonicalExprCtx(b, ctx, e) {
			return false
		}
	}
	return true
}

func writeCanonicalExprCtx(b *strings.Builder, ctx *viewWriter, expr query.Expression) bool {
	if ctx != nil {
		if done, ok := ctx.writeExpr(b, expr); done {
			return ok
		}
	}
	switch e := expr.(type) {
	case *query.Identifier:
		if strings.HasPrefix(e.Name, "@") || strings.Contains(e.Name, ".") {
			return false
		}
		b.WriteString(mysqlQuote(e.Name))
	case *query.NumberLiteral:
		if text := numberLiteralSQL(e); strings.HasPrefix(text, "-") {
			b.WriteString("-(" + text[1:] + ")") // MySQL prints -5 as -(5)
		} else {
			b.WriteString(text)
		}
	case *query.StringLiteral:
		if e.Hex {
			return false
		}
		if ctx != nil {
			b.WriteString(e.Introducer)                                                           // as written: 'x' or _utf8mb4'x'
			b.WriteString("'" + strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(e.Value) + "'") // views print no introducer
		} else if strings.EqualFold(e.Introducer, "_binary") {
			b.WriteString(canonicalBinaryString(e.Value))
		} else {
			b.WriteString(canonicalString(e.Value))
		}
	case *query.NullLiteral:
		b.WriteString("NULL")
	case *query.BooleanLiteral:
		if e.Value {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case *query.BinaryExpr:
		if iv, ok := e.Right.(*query.IntervalExpr); ok && (e.Operator == query.TokenPlus || e.Operator == query.TokenMinus) {
			b.WriteByte('(')
			if !writeCanonicalExprCtx(b, ctx, e.Left) {
				return false
			}
			b.WriteString(" " + canonicalBinaryOps[e.Operator] + " interval ")
			if !writeCanonicalExprCtx(b, ctx, iv.Value) {
				return false
			}
			b.WriteString(" " + strings.ToLower(iv.Unit) + ")")
			return true
		}
		op, ok := canonicalBinaryOps[e.Operator]
		if !ok {
			return false
		}
		b.WriteByte('(')
		if !writeCanonicalExprCtx(b, ctx, e.Left) {
			return false
		}
		b.WriteString(" " + op + " ")
		if !writeCanonicalExprCtx(b, ctx, e.Right) {
			return false
		}
		b.WriteByte(')')
	case *query.UnaryExpr:
		switch e.Operator {
		case query.TokenMinus:
			b.WriteString("-(")
			if !writeCanonicalExprCtx(b, ctx, e.Expr) {
				return false
			}
			b.WriteByte(')')
		case query.TokenNot:
			if be, ok := e.Expr.(*query.BinaryExpr); ok {
				if neg, ok := canonicalNegated[be.Operator]; ok {
					b.WriteByte('(')
					if !writeCanonicalExprCtx(b, ctx, be.Left) {
						return false
					}
					b.WriteString(" " + neg + " ")
					if !writeCanonicalExprCtx(b, ctx, be.Right) {
						return false
					}
					b.WriteByte(')')
					return true
				}
			}
			b.WriteString("(not(")
			if !writeCanonicalExprCtx(b, ctx, e.Expr) {
				return false
			}
			b.WriteString("))")
		default:
			return false
		}
	case *query.IsNullExpr:
		b.WriteByte('(')
		if !writeCanonicalExprCtx(b, ctx, e.Expr) {
			return false
		}
		if e.Not {
			b.WriteString(" is not null)")
		} else {
			b.WriteString(" is null)")
		}
	case *query.InExpr:
		if e.Subquery != nil || e.Compare != 0 || e.All {
			return false
		}
		b.WriteByte('(')
		if !writeCanonicalExprCtx(b, ctx, e.Expr) {
			return false
		}
		if len(e.List) == 1 {
			// MySQL's parser makes x IN (v) x = v (NOT IN: <>).
			if e.Not {
				b.WriteString(" <> ")
			} else {
				b.WriteString(" = ")
			}
			if !writeCanonicalExprCtx(b, ctx, e.List[0]) {
				return false
			}
			b.WriteByte(')')
			break
		}
		if e.Not {
			b.WriteString(" not in (")
		} else {
			b.WriteString(" in (")
		}
		if !writeCanonicalListCtx(b, ctx, e.List) {
			return false
		}
		b.WriteString("))")
	case *query.BetweenExpr:
		b.WriteByte('(')
		if !writeCanonicalExprCtx(b, ctx, e.Expr) {
			return false
		}
		if e.Not {
			b.WriteString(" not between ")
		} else {
			b.WriteString(" between ")
		}
		if !writeCanonicalExprCtx(b, ctx, e.Lower) {
			return false
		}
		b.WriteString(" and ")
		if !writeCanonicalExprCtx(b, ctx, e.Upper) {
			return false
		}
		b.WriteByte(')')
	case *query.LikeExpr:
		if e.Not {
			b.WriteString("(not(")
		}
		b.WriteByte('(')
		if !writeCanonicalExprCtx(b, ctx, e.Expr) {
			return false
		}
		b.WriteString(" like ")
		if !writeCanonicalExprCtx(b, ctx, e.Pattern) {
			return false
		}
		if e.Escape != nil {
			b.WriteString(" escape ")
			if !writeCanonicalExprCtx(b, ctx, e.Escape) {
				return false
			}
		}
		b.WriteByte(')')
		if e.Not {
			b.WriteString("))")
		}
	case *query.CaseExpr:
		b.WriteString("(case")
		if e.Expr != nil {
			b.WriteByte(' ')
			if !writeCanonicalExprCtx(b, ctx, e.Expr) {
				return false
			}
		}
		for _, w := range e.Whens {
			b.WriteString(" when ")
			if !writeCanonicalExprCtx(b, ctx, simpleCaseValue(e, w.Condition)) {
				return false
			}
			b.WriteString(" then ")
			if !writeCanonicalExprCtx(b, ctx, w.Result) {
				return false
			}
		}
		if e.Else != nil {
			b.WriteString(" else ")
			if !writeCanonicalExprCtx(b, ctx, e.Else) {
				return false
			}
		}
		b.WriteString(" end)")
	case *query.CastExpr:
		t := strings.ToLower(e.TypeName)
		if t == "" {
			return false
		}
		if e.Using {
			b.WriteString("convert(")
			if !writeCanonicalExprCtx(b, ctx, e.Expr) {
				return false
			}
			b.WriteString(" using " + e.Charset + ")")
			break
		}
		b.WriteString("cast(")
		if !writeCanonicalExprCtx(b, ctx, e.Expr) {
			return false
		}
		b.WriteString(" as " + t)
		if e.Length >= 0 {
			b.WriteString("(" + strconv.Itoa(e.Length))
			if e.Scale >= 0 {
				b.WriteString("," + strconv.Itoa(e.Scale))
			}
			b.WriteByte(')')
		}
		if t == "char" {
			cs := e.Charset
			switch cs {
			case "", "utf8":
				cs = "utf8mb4"
			}
			b.WriteString(" charset " + cs)
		}
		if e.Array {
			b.WriteString(" array")
		}
		b.WriteByte(')')
	case *query.JSONPathExpr:
		if e.AsText {
			b.WriteString("json_unquote(")
		}
		b.WriteString("json_extract(")
		if !writeCanonicalExprCtx(b, ctx, e.Column) {
			return false
		}
		b.WriteString("," + canonicalString(e.Path) + ")")
		if e.AsText {
			b.WriteByte(')')
		}
	case *query.FunctionCall:
		if ctx != nil && strings.EqualFold(e.Name, "GROUP_CONCAT") && e.Filter == nil {
			return writeCanonicalGroupConcat(b, ctx, e)
		}
		if (e.Distinct && ctx == nil) || len(e.OrderBy) > 0 || e.Filter != nil {
			return false
		}
		name := strings.ToLower(e.Name)
		if e.Extract && len(e.Args) == 1 {
			b.WriteString("extract(" + name + " from ")
			if !writeCanonicalExprCtx(b, ctx, e.Args[0]) {
				return false
			}
			b.WriteByte(')')
			return true
		}
		if name == "intdiv" && len(e.Args) == 2 {
			b.WriteByte('(')
			if !writeCanonicalExprCtx(b, ctx, e.Args[0]) {
				return false
			}
			b.WriteString(" DIV ")
			if !writeCanonicalExprCtx(b, ctx, e.Args[1]) {
				return false
			}
			b.WriteByte(')')
			return true
		}
		switch name {
		case "current_timestamp", "localtime", "localtimestamp":
			name = "now" // MySQL prints CURRENT_TIMESTAMP in an expression as now()
		case "current_date":
			name = "curdate"
		case "current_time":
			name = "curtime"
		}
		b.WriteString(name + "(")
		if e.Distinct {
			b.WriteString("distinct ")
		}
		if len(e.Args) == 1 && name == "count" {
			if _, star := e.Args[0].(*query.StarExpr); star {
				b.WriteString("0)") // MySQL stores COUNT(*) as count(0)
				return true
			}
		}
		if !writeCanonicalListCtx(b, ctx, e.Args) {
			return false
		}
		b.WriteByte(')')
	default:
		return false
	}
	return true
}

// writeCanonicalGroupConcat writes GROUP_CONCAT as MySQL's view text does:
// its expressions as a list, ORDER BY items with ASC or DESC and the
// separator always (group_concat(`t`.`a`,`t`.`b` order by `t`.`a` ASC
// separator ',')).
func writeCanonicalGroupConcat(b *strings.Builder, ctx *viewWriter, e *query.FunctionCall) bool {
	if len(e.Args) == 0 || len(e.Args) > 2 {
		return false
	}
	sep := ","
	if len(e.Args) == 2 {
		lit, ok := e.Args[1].(*query.StringLiteral)
		if !ok || lit.Hex {
			return false
		}
		sep = lit.Value
	}
	b.WriteString("group_concat(")
	if e.Distinct {
		b.WriteString("distinct ")
	}
	list := e.Args[:1]
	if c, ok := e.Args[0].(*query.FunctionCall); ok && c.GroupConcatList {
		list = c.Args
	}
	if !writeCanonicalListCtx(b, ctx, list) {
		return false
	}
	for i, o := range e.OrderBy {
		if o.NullsSpecified {
			return false
		}
		if i == 0 {
			b.WriteString(" order by ")
		} else {
			b.WriteByte(',')
		}
		if !writeCanonicalExprCtx(b, ctx, o.Expr) {
			return false
		}
		if o.Desc {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
	}
	b.WriteString(" separator '" + strings.NewReplacer(`\`, `\\`, "'", `\'`).Replace(sep) + "')")
	return true
}

func writeCanonicalExpr(b *strings.Builder, expr query.Expression) bool {
	return writeCanonicalExprCtx(b, nil, expr)
}

// simpleCaseValue is the value a WHEN of a simple CASE compares with: the
// parser turns `CASE x WHEN v` into the condition `x = v`, and writing
// that condition back gave `CASE x WHEN (x = v)`, which reads x = (x = v)
// (stored generated columns and CHECKs matched only the first WHEN).
func simpleCaseValue(e *query.CaseExpr, cond query.Expression) query.Expression {
	if e.Expr == nil {
		return cond
	}
	if be, ok := cond.(*query.BinaryExpr); ok && be.Operator == query.TokenEq && exprToSQL(be.Left) == exprToSQL(e.Expr) {
		return be.Right
	}
	return cond
}

// repairSimpleCase undoes, in a freshly parsed stored expression, the
// doubled comparison older versions wrote for a simple CASE: `CASE x WHEN
// (x = v)` parses to x = (x = v), and is read as x = v again.
func repairSimpleCase(expr query.Expression) bool {
	changed := false
	var visit func(v reflect.Value)
	visit = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			if ce, ok := v.Interface().(*query.CaseExpr); ok && ce.Expr != nil {
				base := exprToSQL(ce.Expr)
				for _, w := range ce.Whens {
					outer, ok := w.Condition.(*query.BinaryExpr)
					if !ok || outer.Operator != query.TokenEq || exprToSQL(outer.Left) != base {
						continue
					}
					if inner, ok := outer.Right.(*query.BinaryExpr); ok && inner.Operator == query.TokenEq && exprToSQL(inner.Left) == base {
						outer.Right = inner.Right
						changed = true
					}
				}
			}
			visit(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					visit(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				visit(v.Index(i))
			}
		}
	}
	visit(reflect.ValueOf(&expr).Elem())
	return changed
}

// repairStoredCaseTexts rewrites a loaded table's CHECK and generated
// expression texts that hold the doubled simple-CASE comparison
// (repairSimpleCase), so displays and later parses read them right.
func repairStoredCaseTexts(t *TableDef) {
	if t == nil {
		return
	}
	fix := func(text *string) {
		if !strings.Contains(strings.ToUpper(*text), "CASE") {
			return
		}
		if parsed, err := query.ParseExpression(*text); err == nil && repairSimpleCase(parsed) {
			*text = exprToSQL(parsed)
		}
	}
	for i := range t.Columns {
		fix(&t.Columns[i].CheckStr)
		fix(&t.Columns[i].Generated)
	}
	for i := range t.Checks {
		fix(&t.Checks[i].CheckStr)
	}
}
