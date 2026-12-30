package catalog

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// DATE values of a set operation column that is DATETIME. A column with a
// DATE on one side and a DATETIME or TIMESTAMP on the other is a
// DATETIME in MySQL, whose DATE values read with a midnight time before
// rows are compared: '2024-01-05' and '2024-01-05 00:00:00' are one row
// of a UNION and meet in an INTERSECT. Derived set operations compared
// the texts and returned both. The engine types top-level set operations
// by their declared types (widenSetOpDates); here a column's type is
// worked out from the statement (selectTemporalTypes: column references,
// CAST AS DATE/DATETIME, NULL and the temporal expressions the engine's
// typer knows, through derived tables, views and nested set operations),
// and a column whose type is unknown on a side is left alone.

// temporalExprTyper gives the DATE, DATETIME(fsp) or TIME(fsp) type of a
// temporal expression ("" when unknown); lookup gives a column's type.
// The engine sets it (SetTemporalExprTyper) to its static typing.
var temporalExprTyper func(e query.Expression, lookup func(qualifier, column string) string) string

// SetTemporalExprTyper sets the typing of temporal expressions that
// derived set operations use to find DATETIME columns.
func SetTemporalExprTyper(fn func(e query.Expression, lookup func(qualifier, column string) string) string) {
	temporalExprTyper = fn
}

// temporalType is a result column's DATE or DATETIME type, or "NULL"
// (a NULL literal, which takes the other side's type), or "" (another or
// an unknown type).
type temporalType struct {
	kind string
	fsp  int
}

const maxTemporalTypeDepth = 32

// setOpDateWidening returns, per column of stmt, the fractional digits
// plus one of a DATETIME column whose DATE values are widened or whose
// sides have different digits, minus that for a TIME column whose sides
// have different digits (0 for the other columns), or nil when no column
// is.
func (c *Catalog) setOpDateWidening(stmt *query.UnionStmt) []int {
	left := c.statementTemporalTypes(stmt.Left, 1)
	right := c.statementTemporalTypes(stmt.Right, 1)
	text := c.setOpTextOf(stmt).noWiden // no temporal column over the whole tree
	var out []int
	for i := 0; i < len(left) && i < len(right); i++ {
		if i < len(text) && text[i] {
			continue
		}
		t := combineTemporal(left[i], right[i])
		w := 0
		switch {
		case t.kind == "DATETIME" && (left[i].kind == "DATE" || right[i].kind == "DATE" || left[i].kind == "TIME" || right[i].kind == "TIME" || left[i].fsp != right[i].fsp):
			w = t.fsp + 1
		case t.kind == "TIME" && left[i].kind == "TIME" && right[i].kind == "TIME" && left[i].fsp != right[i].fsp:
			w = -(t.fsp + 1)
		}
		if w != 0 {
			if out == nil {
				out = make([]int, len(left))
			}
			out[i] = w
		}
	}
	return out
}

// combineTemporal is the type of a set operation column of types a and b.
func combineTemporal(a, b temporalType) temporalType {
	switch {
	case a.kind == "NULL":
		return b
	case b.kind == "NULL":
		return a
	case a.kind == "" || b.kind == "":
		return temporalType{}
	case a.kind == "DATE" && b.kind == "DATE":
		return a
	case a.kind == "TIME" && b.kind == "TIME":
		return temporalType{kind: "TIME", fsp: max(a.fsp, b.fsp)}
	}
	// A TIME beside a DATE or DATETIME makes a DATETIME whose TIME values
	// read on the statement's day (PadTemporalDigits), as in MySQL.
	return temporalType{kind: "DATETIME", fsp: max(a.fsp, b.fsp)}
}

// statementTemporalTypes returns the temporal types of s's result
// columns, or nil when they cannot be told.
func (c *Catalog) statementTemporalTypes(s query.Statement, depth int) []temporalType {
	if depth > maxTemporalTypeDepth {
		return nil
	}
	switch x := s.(type) {
	case *query.SelectStmt:
		return c.selectTemporalTypes(x, depth)
	case *query.SelectStmtWithCTE:
		return c.selectTemporalTypes(x.Select, depth)
	case *query.UnionStmt:
		left := c.statementTemporalTypes(x.Left, depth+1)
		right := c.statementTemporalTypes(x.Right, depth+1)
		if len(left) != len(right) {
			return nil
		}
		out := make([]temporalType, len(left))
		for i := range left {
			out[i] = combineTemporal(left[i], right[i])
		}
		return out
	}
	return nil
}

type temporalSource struct {
	alias string
	names []string
	types []temporalType
}

// refTemporalTypes returns the column names and temporal types of a FROM
// item (nil names when unknown).
func (c *Catalog) refTemporalTypes(ref *query.TableRef, depth int) ([]string, []temporalType) {
	var sub query.Statement
	switch {
	case ref.Subquery != nil:
		sub = ref.Subquery
	case ref.SubqueryStmt != nil:
		sub = ref.SubqueryStmt
	case ref.JSONTable != nil || ref.JoinGroup != nil:
		return nil, nil
	default:
		if t, ok := c.tables[ref.Name]; ok {
			names := make([]string, len(t.Columns))
			types := make([]temporalType, len(t.Columns))
			for i, col := range t.Columns {
				names[i] = col.Name
				types[i] = declaredTemporal(col.SQLType)
			}
			return names, types
		}
		if v, ok := c.viewNamed(ref.Name); ok {
			sub = v
		}
	}
	if sub == nil {
		return nil, nil
	}
	named := c.resultColumnCollations(sub, depth)
	types := c.statementTemporalTypes(sub, depth+1)
	if named == nil || len(named) != len(types) {
		return nil, nil
	}
	names := make([]string, len(named))
	for i, n := range named {
		names[i] = n.name
	}
	return names, types
}

func (c *Catalog) selectTemporalTypes(s *query.SelectStmt, depth int) []temporalType {
	if s == nil {
		return nil
	}
	var sources []temporalSource
	refs := []*query.TableRef{s.From}
	for _, j := range s.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		names, types := c.refTemporalTypes(ref, depth)
		sources = append(sources, temporalSource{alias, names, types})
	}
	column := func(table, name string) temporalType {
		var found *temporalType
		for _, src := range sources {
			if table != "" && !strings.EqualFold(table, src.alias) {
				continue
			}
			for i, n := range src.names {
				if strings.EqualFold(n, name) {
					if found != nil {
						return temporalType{} // ambiguous
					}
					found = &src.types[i]
				}
			}
		}
		if found == nil {
			return temporalType{}
		}
		return *found
	}
	var out []temporalType
	for _, col := range s.Columns {
		switch e := unaliased(col).(type) {
		case *query.StarExpr:
			for _, src := range sources {
				if e.Table != "" && !strings.EqualFold(e.Table, src.alias) {
					continue
				}
				if src.names == nil {
					return nil
				}
				out = append(out, src.types...)
			}
		case *query.Identifier:
			out = append(out, column("", e.Name))
		case *query.QualifiedIdentifier:
			out = append(out, column(e.Table, e.Column))
		case *query.NullLiteral:
			if e.Session == "" {
				out = append(out, temporalType{kind: "NULL"})
			} else {
				out = append(out, temporalType{})
			}
		case *query.CastExpr:
			out = append(out, castTemporal(e))
		case *query.FunctionCall:
			// MIN/MAX of a column are that column's type (MAX(dt) UNION
			// d is a string column of the DATE's text).
			if name := strings.ToUpper(e.Name); (name == "MIN" || name == "MAX") && len(e.Args) == 1 && !e.Distinct {
				switch a := e.Args[0].(type) {
				case *query.Identifier:
					out = append(out, column("", a.Name))
					continue
				case *query.QualifiedIdentifier:
					out = append(out, column(a.Table, a.Column))
					continue
				}
			}
			out = append(out, c.exprTemporal(e, column))
		default:
			out = append(out, c.exprTemporal(e, column))
		}
	}
	return out
}

// exprTemporal is the static temporal type of expression e
// (temporalExprTyper over column's types).
func (c *Catalog) exprTemporal(e query.Expression, column func(table, name string) temporalType) temporalType {
	if temporalExprTyper == nil {
		return temporalType{}
	}
	return declaredTemporal(temporalExprTyper(e, func(q, name string) string {
		c := column(q, name)
		switch c.kind {
		case "DATE":
			return "DATE"
		case "DATETIME":
			if c.fsp > 0 {
				return "DATETIME(" + strconv.Itoa(c.fsp) + ")"
			}
			return "DATETIME"
		}
		return ""
	}))
}

// declaredTemporal is the temporal type of a declared column type.
func declaredTemporal(sqlType string) temporalType {
	u := strings.ToUpper(strings.TrimSpace(sqlType))
	base, args := u, ""
	if i := strings.IndexByte(u, '('); i >= 0 {
		base, args = strings.TrimSpace(u[:i]), strings.TrimSuffix(strings.TrimSpace(u[i+1:]), ")")
	}
	switch base {
	case "DATE":
		return temporalType{kind: "DATE"}
	case "DATETIME", "TIMESTAMP":
		fsp, _ := strconv.Atoi(strings.TrimSpace(args))
		return temporalType{kind: "DATETIME", fsp: fsp}
	case "TIME":
		fsp, _ := strconv.Atoi(strings.TrimSpace(args))
		return temporalType{kind: "TIME", fsp: fsp}
	}
	return temporalType{}
}

// castTemporal is the temporal type of a CAST.
func castTemporal(e *query.CastExpr) temporalType {
	switch strings.ToUpper(e.TypeName) {
	case "DATE":
		return temporalType{kind: "DATE"}
	case "DATETIME", "TIMESTAMP":
		return temporalType{kind: "DATETIME", fsp: max(e.Length, 0)}
	case "TIME":
		return temporalType{kind: "TIME", fsp: max(e.Length, 0)}
	}
	return temporalType{}
}

// widenDates returns row with the values of the columns widen marks
// (setOpDateWidening) in their column's type: DATE values ('YYYY-MM-DD')
// as midnight date-times, and date-times and times with their digits (a
// copy when one changes).
func widenDates(row []interface{}, widen []int) []interface{} {
	copied := false
	for i, w := range widen {
		if w == 0 || i >= len(row) {
			continue
		}
		var text string
		switch v := row[i].(type) {
		case string:
			text = v
		case StringBox:
			text = v.String()
		default:
			continue
		}
		isTime, fsp := w < 0, w-1
		if isTime {
			fsp = -w - 1
		}
		out, ok := PadTemporalDigits(text, isTime, fsp)
		if !ok {
			continue
		}
		if !copied {
			row = append([]interface{}(nil), row...)
			copied = true
		}
		row[i] = out
	}
	return row
}

// PadTemporalDigits is text, a value of a set operation column typed
// DATETIME(fsp) (TIME(fsp) when isTime), in that type: a DATE
// ('YYYY-MM-DD') as its midnight, a TIME as that time on the statement's
// day, and a date-time or time of fewer fractional digits padded with
// zeros. ok is false when text needs no
// change or is no such value.
func PadTemporalDigits(text string, isTime bool, fsp int) (string, bool) {
	if !isTime && timeText(text) {
		// A TIME beside dates: the date-time it is on the statement's
		// day, at the column's digits.
		t, ok := timeOnStatementDay(text)
		if !ok {
			return "", false
		}
		layout := "2006-01-02 15:04:05"
		if fsp > 0 {
			layout += "." + strings.Repeat("0", fsp)
		}
		return t.Format(layout), true
	}
	if !isTime && len(text) == 10 && text[4] == '-' && text[7] == '-' {
		text += " 00:00:00"
		if fsp > 0 {
			text += "." + strings.Repeat("0", fsp)
		}
		return text, true
	}
	if fsp <= 0 {
		return "", false
	}
	if isTime {
		if !timeText(text) {
			return "", false
		}
	} else if !isDatetimeText(text) || len(text) > 26 {
		return "", false
	}
	digits := 0
	if dot := strings.IndexByte(text, '.'); dot >= 0 {
		digits = len(text) - dot - 1
	} else {
		text += "."
	}
	if digits >= fsp {
		return "", false
	}
	return text + strings.Repeat("0", fsp-digits), true
}

// timeText reports a '[-]h...h:mm:ss[.f]' text.
func timeText(s string) bool {
	s = strings.TrimPrefix(s, "-")
	colon := strings.IndexByte(s, ':')
	if colon < 1 || len(s) < colon+6 || s[colon+3] != ':' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
		case (i == colon || i == colon+3) && c == ':':
		case i == colon+6 && c == '.' && i < len(s)-1:
		default:
			return false
		}
	}
	return true
}

// HybridTimeAsDatetime is the value a TIME text of a hybrid item (MIN,
// MAX, ANY_VALUE, IFNULL, COALESCE, IF, CASE, GREATEST, LEAST, a scalar
// subquery) takes in a set operation column typed DATETIME(fsp): MySQL
// stores such an item through its string, which names no date-time, so
// the column gets the zero date-time with warning 1292 (an error in a
// strict CREATE TABLE ... SELECT); row counts the rows met so far.
func HybridTimeAsDatetime(v interface{}, column string, row, fsp int) (string, bool) {
	text, ok := v.(string)
	if !ok {
		if s, isStringer := v.(fmt.Stringer); isStringer {
			text, ok = s.String(), true
		}
	}
	if !ok || !timeText(text) {
		return "", false
	}
	noteConversion(fmt.Errorf("Incorrect datetime value: '%s' for column '%s' at row %d", text, column, row)) //nolint:staticcheck // MySQL's message (1292)
	out := "0000-00-00 00:00:00"
	if fsp > 0 {
		out += "." + strings.Repeat("0", fsp)
	}
	return out, true
}

// HybridSetOpItems marks the select items of s, a set operation branch,
// that MySQL evaluates as hybrid items (MIN, MAX, ANY_VALUE, IFNULL,
// COALESCE, IF, CASE, GREATEST, LEAST, scalar subqueries), whose TIME
// values reach a DATETIME column through their text
// (HybridTimeAsDatetime); nil for other sides.
func HybridSetOpItems(s query.Statement) []bool {
	sel, ok := s.(*query.SelectStmt)
	if !ok {
		return nil
	}
	var out []bool
	for i, c := range sel.Columns {
		e := c
		if a, isAlias := e.(*query.AliasExpr); isAlias {
			e = a.Expr
		}
		hybrid := false
		switch x := e.(type) {
		case *query.StarExpr:
			return nil
		case *query.SubqueryExpr, *query.CaseExpr:
			hybrid = true
		case *query.FunctionCall:
			switch strings.ToUpper(x.Name) {
			case "MIN", "MAX", "ANY_VALUE", "IFNULL", "COALESCE", "IF", "GREATEST", "LEAST":
				hybrid = true
			}
		}
		if hybrid {
			if out == nil {
				out = make([]bool, len(sel.Columns))
			}
			out[i] = true
		}
	}
	return out
}

// setOpItemName is the name of column i of a set operation: its first
// branch's item's, for warnings.
func setOpItemName(s query.Statement, i int) string {
	for depth := 0; depth < maxTemporalTypeDepth; depth++ {
		switch x := s.(type) {
		case *query.UnionStmt:
			s = x.Left
			continue
		case *query.SelectStmt:
			if i >= len(x.Columns) {
				return ""
			}
			switch e := x.Columns[i].(type) {
			case *query.AliasExpr:
				return e.Alias
			case *query.Identifier:
				return e.Name
			case *query.QualifiedIdentifier:
				return e.Column
			}
			if i < len(x.ColumnText) {
				return x.ColumnText[i]
			}
		}
		return ""
	}
	return ""
}

// zeroHybridDates is row with the TIME values of hybrid items in
// DATETIME columns of widen (setOpDateWidening) the zero date-time
// (HybridTimeAsDatetime; a copy when one changes); n numbers the row.
func zeroHybridDates(row []interface{}, widen []int, hybrid []bool, stmt query.Statement, n int) []interface{} {
	copied := false
	for i, h := range hybrid {
		if !h || i >= len(widen) || widen[i] <= 0 || i >= len(row) {
			continue
		}
		if out, ok := HybridTimeAsDatetime(row[i], setOpItemName(stmt, i), n, widen[i]-1); ok {
			if !copied {
				row = append([]interface{}(nil), row...)
				copied = true
			}
			row[i] = out
		}
	}
	return row
}
