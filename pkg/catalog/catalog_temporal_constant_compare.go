package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// WrongTemporalValueError is a string constant compared with a DATE,
// DATETIME or TIMESTAMP column that is no value of the column's type:
// MySQL 8.4 refuses the statement when it resolves it (1525,
// ER_WRONG_VALUE).
type WrongTemporalValueError struct {
	Type, Value string
}

func (e *WrongTemporalValueError) Error() string {
	return fmt.Sprintf("Incorrect %s value: '%s'", e.Type, e.Value)
}

// checkTemporalConstantComparisons refuses, in MySQL sessions, a
// comparison (=, <>, <=>, <, <=, >, >=) of a DATE, DATETIME or TIMESTAMP
// column of the statement's base tables, or of a DATE/DATETIME-typed
// expression (CURDATE(), DATE(x), NOW(), CAST(x AS DATE), ...), with a
// string constant that is no value of that type ('abc', ”, '2012-02-30',
// '12121x', and a zero date or zero part the session's sql_mode refuses),
// as MySQL does even when no row is read; comparisons inside function
// arguments and CASE count too. BETWEEN, IN lists, subqueries and
// TIME/YEAR values are not checked, as in MySQL.
func (c *Catalog) checkTemporalConstantComparisons(stmt *query.SelectStmt) error {
	if stmt == nil || !updateSetSequential() {
		return nil
	}
	refs := []*query.TableRef{stmt.From}
	exprs := append([]query.Expression{stmt.Where, stmt.Having}, stmt.Columns...)
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
			exprs = append(exprs, j.Condition)
		}
	}
	return c.temporalConstantCheck(refs, exprs, temporalCheckQuery)
}

// temporalCheckMode is how a statement treats a string constant of no
// date compared with a temporal column.
type temporalCheckMode int

const (
	// temporalCheckQuery: comparisons are 1525 (a SELECT).
	temporalCheckQuery temporalCheckMode = iota
	// temporalCheckStrict: comparisons, IN list items and BETWEEN bounds
	// are 1292 "Incorrect date value: 'abc' for column 'd' at row 1"
	// (a data change in a strict session).
	temporalCheckStrict
	// temporalCheckLenient: comparisons are 1525 after a 1292 warning
	// (a non-strict or IGNORE data change).
	temporalCheckLenient
)

// CheckDataChangeTemporalConstants is checkTemporalConstantComparisons
// for UPDATE, DELETE and INSERT ... SELECT of a MySQL session: MySQL
// 8.4 fails a strict data change with 1292 "Incorrect date value: 'abc'
// for column 'd' at row 1" for a comparison, IN list item or BETWEEN
// bound of a DATE, DATETIME or TIMESTAMP column of the statement's tables
// with a string of no date, and a non-strict one (or IGNORE) with 1525
// for a comparison. Subqueries are not checked.
func (c *Catalog) CheckDataChangeTemporalConstants(stmt query.Statement, strict bool) error {
	mode := temporalCheckLenient
	if strict {
		mode = temporalCheckStrict
	}
	var refs []*query.TableRef
	var exprs []query.Expression
	joins := func(js []*query.JoinClause) {
		for _, j := range js {
			if j != nil {
				refs = append(refs, j.Table)
				exprs = append(exprs, j.Condition)
			}
		}
	}
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		if s.Ignore {
			mode = temporalCheckLenient
		}
		refs = append(refs, &query.TableRef{Name: s.Table, Alias: s.Alias})
		if s.From != nil {
			refs = append(refs, s.From)
		}
		joins(s.Joins)
		exprs = append(exprs, s.Where)
	case *query.DeleteStmt:
		if s.Truncate {
			return nil
		}
		if s.Ignore {
			mode = temporalCheckLenient
		}
		refs = append(refs, &query.TableRef{Name: s.Table, Alias: s.Alias})
		refs = append(refs, s.Using...)
		joins(s.Joins)
		exprs = append(exprs, s.Where)
	case *query.InsertStmt:
		sel := s.Select
		if sel == nil || sel.From == nil {
			return nil
		}
		if s.ConflictAction == query.ConflictIgnore {
			mode = temporalCheckLenient
		}
		refs = append(refs, sel.From)
		joins(sel.Joins)
		exprs = append(exprs, sel.Where, sel.Having)
		exprs = append(exprs, sel.Columns...)
	default:
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.temporalConstantCheck(refs, exprs, mode)
}

// temporalConstantCheck walks exprs, whose column references read the
// tables refs name, for the comparisons mode refuses.
func (c *Catalog) temporalConstantCheck(refs []*query.TableRef, exprs []query.Expression, mode temporalCheckMode) error {
	tables := map[string]*TableDef{}
	var order []*TableDef
	for _, ref := range refs {
		if ref == nil || ref.Name == "" || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			continue
		}
		t, err := c.getTableLocked(ref.Name)
		if err != nil {
			continue
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		if _, dup := tables[strings.ToLower(name)]; dup {
			continue
		}
		tables[strings.ToLower(name)] = t
		order = append(order, t)
	}
	if len(order) == 0 && mode != temporalCheckQuery {
		return nil
	}
	lookup := func(qualifier, name string) string {
		if qualifier != "" {
			if t := tables[strings.ToLower(qualifier)]; t != nil {
				if i := t.GetColumnIndex(name); i >= 0 {
					return t.Columns[i].SQLType
				}
			}
			return ""
		}
		for _, t := range order {
			if i := t.GetColumnIndex(name); i >= 0 {
				return t.Columns[i].SQLType
			}
		}
		return ""
	}
	column := func(e query.Expression) *ColumnDef {
		if mode == temporalCheckQuery {
			if col := temporalExprColumn(e, lookup); col != nil {
				return col
			}
		}
		switch x := e.(type) {
		case *query.QualifiedIdentifier:
			if t := tables[strings.ToLower(x.Table)]; t != nil {
				if i := t.GetColumnIndex(x.Column); i >= 0 {
					return &t.Columns[i]
				}
			}
		case *query.Identifier:
			var found *ColumnDef
			for _, t := range order {
				if i := t.GetColumnIndex(x.Name); i >= 0 {
					if found != nil {
						return nil // ambiguous: reported elsewhere
					}
					found = &t.Columns[i]
				}
			}
			return found
		}
		return nil
	}
	check := func(col *ColumnDef, e query.Expression) error {
		err := c.checkTemporalConstant(col, e)
		if err == nil || mode == temporalCheckQuery {
			return err
		}
		w := err.(*WrongTemporalValueError)
		conv := fmt.Errorf("Incorrect %s value: '%s' for column '%s' at row 1", strings.ToLower(w.Type), w.Value, col.Name) //nolint:staticcheck // MySQL's message (1292)
		if mode == temporalCheckStrict {
			return conv
		}
		noteWarning(conv)
		return err
	}
	var walk func(e query.Expression) error
	walk = func(e query.Expression) error {
		switch x := e.(type) {
		case *query.AliasExpr:
			return walk(x.Expr)
		case *query.UnaryExpr:
			return walk(x.Expr)
		case *query.IsNullExpr:
			if mode == temporalCheckQuery {
				return walk(x.Expr)
			}
		case *query.FunctionCall:
			if mode == temporalCheckQuery && (strings.EqualFold(x.Name, "NULLIF") || strings.EqualFold(x.Name, "STRCMP")) && len(x.Args) == 2 {
				// NULLIF(a, b) compares a = b: NULLIF('abc', LAST_DAY(d))
				// is 1525 too, and so is STRCMP(CURDATE(), 'abc').
				if stringConstantSyntax(x.Args[1]) {
					if err := check(column(x.Args[0]), x.Args[1]); err != nil {
						return err
					}
				}
				if stringConstantSyntax(x.Args[0]) {
					if err := check(column(x.Args[1]), x.Args[0]); err != nil {
						return err
					}
				}
			}
			if mode == temporalCheckQuery {
				for _, a := range x.Args {
					if err := walk(a); err != nil {
						return err
					}
				}
			}
		case *query.CaseExpr:
			if mode == temporalCheckQuery {
				parts := []query.Expression{x.Expr, x.Else}
				for _, w := range x.Whens {
					if w != nil {
						parts = append(parts, w.Condition, w.Result)
					}
				}
				for _, part := range parts {
					if part != nil {
						if err := walk(part); err != nil {
							return err
						}
					}
				}
			}
		case *query.InExpr:
			if mode == temporalCheckQuery && len(x.List) == 1 && x.Subquery == nil && x.Compare == 0 && stringConstantSyntax(x.List[0]) {
				// MySQL's parser makes a one-value IN (v) e = v (NOT IN
				// e <> v), checked as such.
				return check(column(x.Expr), x.List[0])
			}
			if mode != temporalCheckStrict || x.Not || x.Subquery != nil {
				return nil
			}
			if col := column(x.Expr); col != nil {
				for _, item := range x.List {
					if err := check(col, item); err != nil {
						return err
					}
				}
			}
		case *query.BetweenExpr:
			if mode != temporalCheckStrict {
				return nil
			}
			if col := column(x.Expr); col != nil {
				if err := check(col, x.Lower); err != nil {
					return err
				}
				return check(col, x.Upper)
			}
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenEq, query.TokenNeq, query.TokenNullSafeEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
				if stringConstantSyntax(x.Right) {
					if err := check(column(x.Left), x.Right); err != nil {
						return err
					}
				}
				if stringConstantSyntax(x.Left) {
					if err := check(column(x.Right), x.Left); err != nil {
						return err
					}
				}
				if mode != temporalCheckQuery {
					return nil
				}
				// An operand that is itself a comparison is resolved too:
				// 1 < (DATE(x) > '12x') is 1525.
				if err := walk(x.Left); err != nil {
					return err
				}
				return walk(x.Right)
			}
			if err := walk(x.Left); err != nil {
				return err
			}
			return walk(x.Right)
		}
		return nil
	}
	for _, e := range exprs {
		if e == nil {
			continue
		}
		if err := walk(e); err != nil {
			return err
		}
	}
	return nil
}

// checkTemporalConstant is the 1525 error for a string literal compared
// with col, a DATE, DATETIME or TIMESTAMP column, when the literal is no
// value of col's type.
func (c *Catalog) checkTemporalConstant(col *ColumnDef, e query.Expression) error {
	if col == nil || col.SQLType == "" {
		return nil
	}
	lit, ok := e.(*query.StringLiteral)
	if !ok {
		if lit = c.constantStringCall(e); lit == nil {
			return nil
		}
	}
	// A hex literal is read as its bytes, as MySQL reads a binary
	// string: d = 0x31 is 1525 ('1'), d = 0x323032342D30312D3031 a date.
	l := declaredLimitsFor(col.SQLType)
	var typ string
	switch l.temporal {
	case temporalDate:
		typ = "DATE"
	case temporalDatetime:
		typ = "DATETIME"
	case temporalTimestamp:
		typ = "TIMESTAMP"
	default:
		return nil
	}
	text := strings.TrimLeft(lit.Value, " \t\n\r")
	v, err := normalizeTemporalValue(text, temporalDatetime, 6)
	if err != nil {
		if t, ok := parseTruncatedDatetime(text); ok {
			// A delimited date with junk after it is read up to the
			// junk ('2024-01-01 junk', '2024-01-01 10'), with a
			// truncation note; compact digits with junk are no date.
			v, err = t.Format("2006-01-02 15:04:05"), nil
		}
	}
	if err == nil {
		if s, isText := v.(string); isText && zeroPartsRefused(s) {
			err = fmt.Errorf("zero date")
		}
	}
	if err != nil {
		return &WrongTemporalValueError{Type: typ, Value: lit.Value}
	}
	return nil
}

// zeroPartsRefused reports a date text that is the zero date or has a
// zero month or day while the statement's sql_mode refuses it
// (NO_ZERO_DATE, NO_ZERO_IN_DATE).
func zeroPartsRefused(s string) bool {
	if len(s) < 10 {
		return false
	}
	mode := boundZeroDateMode()
	if strings.HasPrefix(s, "0000-00-00") && strings.Trim(s[10:], " 0:.") == "" {
		return mode.noZeroDate
	}
	return mode.noZeroInDate && (s[5:7] == "00" || s[8:10] == "00")
}

// constantStringFunctions are deterministic string functions MySQL folds
// to a constant when all their arguments are literals.
var constantStringFunctions = map[string]bool{
	"CONCAT": true, "CONCAT_WS": true, "LOWER": true, "UPPER": true, "LCASE": true, "UCASE": true,
	"TRIM": true, "LTRIM": true, "RTRIM": true, "SUBSTRING": true, "SUBSTR": true, "LEFT": true,
	"RIGHT": true, "REPLACE": true, "LPAD": true, "RPAD": true, "REPEAT": true, "REVERSE": true,
	"QUOTE": true, "MID": true, "INSERT": true, "SUBSTRING_INDEX": true, "SPACE": true, "ELT": true,
	"HEX": true, "OCT": true, "BIN": true, "CONV": true, "MD5": true, "SHA1": true, "SHA": true,
	"SHA2": true, "FORMAT": true, "SOUNDEX": true, "TO_BASE64": true, "FROM_BASE64": true,
	"EXPORT_SET": true, "MAKE_SET": true, "CHAR": true, "UNHEX": true, "INET_NTOA": true,
	"INET6_NTOA": true, "DAYNAME": true, "MONTHNAME": true, "DATE_FORMAT": true, "TIME_FORMAT": true,
}

// constantStringCall is the value of e, a constantStringFunctions call
// of literals (CONCAT('2024-', '01-05')), as a string literal; nil for
// other expressions.
func (c *Catalog) constantStringCall(e query.Expression) *query.StringLiteral {
	fc, ok := e.(*query.FunctionCall)
	if !ok || !constantStringFunctions[strings.ToUpper(fc.Name)] {
		return nil
	}
	for _, a := range fc.Args {
		switch x := a.(type) {
		case *query.NumberLiteral:
		case *query.StringLiteral:
		case *query.FunctionCall:
			if c.constantStringCall(x) == nil && !constantNumberCall(x, 0) {
				return nil // RIGHT(RIGHT('10:30:00', 0), -1) folds too
			}
		default:
			return nil
		}
	}
	v, err := evaluateExpression(c, nil, nil, fc, nil)
	if err != nil {
		return nil
	}
	switch x := v.(type) {
	case string:
		return &query.StringLiteral{Value: x}
	case []byte:
		return &query.StringLiteral{Value: string(x)} // CONCAT(0x31)
	}
	return nil
}

// stringConstantSyntax reports an operand checkTemporalConstant may find
// a string constant in: a literal or a function call.
func stringConstantSyntax(e query.Expression) bool {
	switch e.(type) {
	case *query.StringLiteral, *query.FunctionCall:
		return true
	}
	return false
}

// temporalExprColumn stands for e, an expression that is not a column
// MySQL types DATE or DATETIME (CURDATE(), FROM_DAYS(n), NOW(),
// CAST(x AS DATE), date arithmetic on such values), as a column of that
// type, or nil.
func temporalExprColumn(e query.Expression, lookup func(qualifier, column string) string) *ColumnDef {
	switch x := e.(type) {
	case nil, *query.Identifier, *query.QualifiedIdentifier:
		return nil
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "DATE":
			return &ColumnDef{SQLType: "DATE"}
		case "DATETIME":
			return &ColumnDef{SQLType: "DATETIME"}
		}
		return nil
	}
	if temporalExprTyper == nil {
		return nil
	}
	t := strings.ToUpper(temporalExprTyper(e, lookup))
	switch {
	case t == "DATE":
		return &ColumnDef{SQLType: "DATE"}
	case strings.HasPrefix(t, "DATETIME"):
		return &ColumnDef{SQLType: "DATETIME"}
	}
	return nil
}

// StaticTemporalType is DATE or DATETIME for an expression that is not a
// column MySQL types so (query.StaticTemporalEvaluator), else "".
func (ctx *EvalContext) StaticTemporalType(e query.Expression) string {
	if sq, ok := e.(*query.SubqueryExpr); ok {
		return ctx.subqueryTemporalType(sq.Query)
	}
	col := temporalExprColumn(e, func(qualifier, name string) string {
		if c := ctx.columnNamed(qualifier, name); c != nil {
			return c.SQLType
		}
		return ""
	})
	if col == nil {
		return ""
	}
	return col.SQLType
}

// subqueryTemporalType is DATE or DATETIME for a scalar subquery whose
// one item MySQL types so: a column of its base tables, MIN/MAX of one,
// or a temporal expression over them ((SELECT d FROM t ...), (SELECT
// MAX(d) ...)); else "".
func (ctx *EvalContext) subqueryTemporalType(q *query.SelectStmt) string {
	if q == nil || len(q.Columns) != 1 || q.From == nil || ctx.Catalog == nil || temporalExprTyper == nil {
		return ""
	}
	type source struct {
		alias string
		cols  []ColumnDef
	}
	var sources []source
	refs := []*query.TableRef{q.From}
	for _, j := range q.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref == nil || ref.Name == "" {
			return ""
		}
		t, ok := ctx.Catalog.tables[ref.Name]
		if !ok {
			return ""
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		sources = append(sources, source{alias, t.Columns})
	}
	lookup := func(qualifier, name string) string {
		for _, src := range sources {
			if qualifier != "" && !strings.EqualFold(qualifier, src.alias) {
				continue
			}
			for i := range src.cols {
				if strings.EqualFold(src.cols[i].Name, name) {
					return src.cols[i].SQLType
				}
			}
		}
		return ""
	}
	item := q.Columns[0]
	if a, ok := item.(*query.AliasExpr); ok {
		item = a.Expr
	}
	if f, ok := item.(*query.FunctionCall); ok && len(f.Args) == 1 {
		switch strings.ToUpper(f.Name) {
		case "MIN", "MAX", "ANY_VALUE":
			item = f.Args[0]
		}
	}
	t := strings.ToUpper(temporalExprTyper(item, lookup))
	switch {
	case t == "DATE":
		return "DATE"
	case strings.HasPrefix(t, "DATETIME"), strings.HasPrefix(t, "TIMESTAMP"):
		return "DATETIME"
	}
	return ""
}

// constantNumberFunctions are deterministic number functions MySQL folds
// over constants inside a constant string function
// (QUOTE(DAYOFWEEK(...)) is 'NULL').
var constantNumberFunctions = map[string]bool{
	"DAYOFWEEK": true, "DAYOFMONTH": true, "DAY": true, "MONTH": true, "YEAR": true,
	"WEEKDAY": true, "DAYOFYEAR": true, "QUARTER": true, "LENGTH": true, "CHAR_LENGTH": true,
	"ABS": true, "ROUND": true, "FLOOR": true, "CEIL": true, "CEILING": true, "TRUNCATE": true,
	"MOD": true, "ASCII": true, "ORD": true, "CRC32": true, "SIGN": true,
}

// constantNumberCall reports a constantNumberFunctions call of literals
// (nested ones included).
func constantNumberCall(fc *query.FunctionCall, depth int) bool {
	if depth > 8 || !constantNumberFunctions[strings.ToUpper(fc.Name)] {
		return false
	}
	for _, a := range fc.Args {
		switch x := a.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.NullLiteral:
		case *query.UnaryExpr:
			if _, ok := x.Expr.(*query.NumberLiteral); !ok || x.Operator != query.TokenMinus {
				return false
			}
		case *query.FunctionCall:
			if !constantNumberCall(x, depth+1) {
				return false
			}
		default:
			return false
		}
	}
	return true
}
