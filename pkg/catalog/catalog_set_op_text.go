package catalog

import (
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A set operation column with text on one side and numbers on the other
// is a string column in MySQL: the numbers become their text before rows
// are compared (1 and '1' are one row; a DECIMAL(5,2) side is '1.50').
// The engine's top-level set operations do this with declared types
// (pkg/engine/set_op_text_columns.go); derived tables and CTEs here.

const (
	setOpSideOther = iota
	setOpSideText
	setOpSideNumber
)

// setOpValueKind is the kind of column i's first non-NULL value.
func setOpValueKind(rows [][]interface{}, i int) int {
	for _, row := range rows {
		if i >= len(row) || row[i] == nil {
			continue
		}
		switch row[i].(type) {
		case string, StringBox:
			return setOpSideText
		case int64, int, float64, uint64, query.Decimal:
			return setOpSideNumber
		}
		return setOpSideOther
	}
	return setOpSideOther
}

// setOpNumberToText is v as text; scale is a DECIMAL column's (-1: none).
func setOpNumberToText(v interface{}, scale int) interface{} {
	switch x := v.(type) {
	case int64:
		if scale > 0 {
			return strconv.FormatInt(x, 10) + "." + strings.Repeat("0", scale)
		}
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		if scale >= 0 {
			return strconv.FormatFloat(x, 'f', scale, 64)
		}
		return query.MySQLDoubleText(x)
	case query.Decimal:
		if scale >= 0 {
			if text, ok := query.FormatDecimalText(string(x), scale); ok {
				return text
			}
		}
		return string(x)
	}
	return v
}

// textSetOpSides converts the number side of each text/number column to
// text (copying the rows it changes).
func (c *Catalog) textSetOpSides(stmt *query.UnionStmt, n int, left, right [][]interface{}) ([][]interface{}, [][]interface{}) {
	leftTexted, rightTexted := map[int]bool{}, map[int]bool{}
	left, right = c.textSetOpSidesMarked(stmt, n, left, right, leftTexted, rightTexted)
	return unscaleSetOpSide(stmt.Left, left, n, leftTexted), unscaleSetOpSide(stmt.Right, right, n, rightTexted)
}

// textSetOpSidesMarked is textSetOpSides before SetOpScaledItem values of
// other columns go back to numbers; leftTexted and rightTexted collect
// the columns whose numbers became text.
func (c *Catalog) textSetOpSidesMarked(stmt *query.UnionStmt, n int, left, right [][]interface{}, leftTexted, rightTexted map[int]bool) ([][]interface{}, [][]interface{}) {
	var static []bool
	toText := func(isRight bool, i int) {
		if isRight {
			rightTexted[i] = true
			right = c.setOpSideToText(stmt.Right, right, i)
		} else {
			leftTexted[i] = true
			left = c.setOpSideToText(stmt.Left, left, i)
		}
	}
	treeStr := c.setOpTextOf(stmt).str
	for i := 0; i < n; i++ {
		lk, rk := setOpValueKind(left, i), setOpValueKind(right, i)
		if i < len(treeStr) && treeStr[i] && (lk == setOpSideNumber || rk == setOpSideNumber) {
			// A string column of the whole tree: every number side
			// becomes text with its own digits (setOpTreeColumns).
			if lk == setOpSideNumber {
				toText(false, i)
			}
			if rk == setOpSideNumber {
				toText(true, i)
			}
			continue
		}
		if !(lk == setOpSideText && rk == setOpSideNumber) && !(lk == setOpSideNumber && rk == setOpSideText) {
			if lk != setOpSideNumber && rk != setOpSideNumber {
				continue
			}
			// No text values met the numbers, but a branch makes the
			// column a string (a text column or a string literal whose
			// rows an INTERSECT dropped): MySQL's numbers are text then.
			if static == nil {
				static = c.setOpStringColumns(stmt, n)
			}
			if !static[i] || (lk == setOpSideNumber && rk == setOpSideNumber) {
				continue
			}
			if lk == setOpSideNumber {
				toText(false, i)
			}
			if rk == setOpSideNumber {
				toText(true, i)
			}
			continue
		}
		if rk == setOpSideNumber {
			toText(true, i)
		} else {
			toText(false, i)
		}
	}
	return left, right
}

// setOpSideToText is rows, side's rows, with column i's numbers as text
// (copying the rows it changes).
func (c *Catalog) setOpSideToText(side query.Statement, rows [][]interface{}, i int) [][]interface{} {
	cv := c.setOpTextConvFor(side, i)
	converted := make([][]interface{}, len(rows))
	for j, row := range rows {
		copied := append([]interface{}(nil), row...)
		if i < len(copied) && copied[i] != nil {
			copied[i] = storedNumberText(copied[i], cv.scale, cv.stored)
		}
		converted[j] = copied
	}
	return converted
}

// setOpTextConv is how column col of a set operation side becomes text:
// the side's DECIMAL scale (-1: none) and its branch's stored text
// (branchStoredText; nil for a set operation side).
type setOpTextConv struct {
	col    int
	scale  int
	stored func(interface{}) (string, bool)
	// unscale takes a SetOpScaledItem's values back as numbers instead
	// (UnscaledBranchValue): the column is no string column.
	unscale bool
}

// setOpTextConvFor is setOpTextConv of column i of side.
func (c *Catalog) setOpTextConvFor(side query.Statement, i int) setOpTextConv {
	if SetOpScaledItem(side, i) {
		// The chosen branch's own digits: IFNULL(d, 0) is '0' or '-3.50'.
		return setOpTextConv{col: i, scale: -1}
	}
	scale := literalDecimalScale(side, i)
	if colls := c.resultCollations(side); i < len(colls) && strings.HasPrefix(colls[i], decimalMarker) {
		_, s := decimalPrecisionScaleOf(strings.TrimPrefix(colls[i], decimalMarker))
		scale = s
	}
	return setOpTextConv{col: i, scale: scale, stored: c.branchStoredText(side, i)}
}

// SetOpScaledItem reports that select item i of side, a set operation
// branch (inside its parentheses), is an IF, CASE, IFNULL or COALESCE
// returning its chosen DECIMAL branch at that branch's scale
// (query.FunctionCall.ScaledResult). A string column takes those
// values' text as they are; any other column takes them back as numbers
// (UnscaledBranchValue), or -3.50 and -3.5 were two rows of a UNION.
func SetOpScaledItem(side query.Statement, i int) bool {
	sel, ok := side.(*query.SelectStmt)
	for depth := 0; ok && sel != nil && depth < 32; depth++ {
		inner := parenthesizedQueryOf(sel)
		if inner == nil {
			break
		}
		sel, ok = inner.(*query.SelectStmt)
	}
	if !ok || sel == nil || i >= len(sel.Columns) {
		return false
	}
	for _, col := range sel.Columns {
		if _, star := col.(*query.StarExpr); star {
			return false
		}
	}
	switch x := unaliased(sel.Columns[i]).(type) {
	case *query.CaseExpr:
		return x.ScaledResult
	case *query.FunctionCall:
		return x.ScaledResult
	}
	return false
}

// UnscaledBranchValue is v, a value of a SetOpScaledItem, as the number
// the item gives unmarked: a Decimal of a double's digits becomes a
// float64, or an int64 when whole.
func UnscaledBranchValue(v interface{}) interface{} {
	d, ok := v.(query.Decimal)
	if !ok {
		return v
	}
	text := string(d)
	digits := 0
	for i := 0; i < len(text); i++ {
		if text[i] >= '0' && text[i] <= '9' {
			digits++
		}
	}
	if digits > 15 {
		return v
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return v
	}
	if f == float64(int64(f)) && math.Abs(f) < 1e15 {
		return int64(f)
	}
	return f
}

// unscaleSetOpSide is rows, side's rows, with the values of its
// SetOpScaledItem columns that text conversions skip (texted) as
// numbers again (copying the rows it changes).
func unscaleSetOpSide(side query.Statement, rows [][]interface{}, n int, texted map[int]bool) [][]interface{} {
	var cols []int
	for i := 0; i < n; i++ {
		if !texted[i] && SetOpScaledItem(side, i) {
			cols = append(cols, i)
		}
	}
	if len(cols) == 0 {
		return rows
	}
	out := make([][]interface{}, len(rows))
	for j, row := range rows {
		copied := append([]interface{}(nil), row...)
		for _, i := range cols {
			if i < len(copied) {
				copied[i] = UnscaledBranchValue(copied[i])
			}
		}
		out[j] = copied
	}
	return out
}

// storedNumberText is v as the text of a string column: the branch's
// stored DECIMAL text when stored gives one, else setOpNumberToText.
func storedNumberText(v interface{}, scale int, stored func(interface{}) (string, bool)) interface{} {
	if stored != nil {
		switch v.(type) {
		case int64, float64, query.Decimal:
			if text, ok := stored(v); ok {
				return text
			}
		}
	}
	return setOpNumberToText(v, scale)
}

// setOpStaticText reports, per column of stmt, a branch whose column is
// a string by its definition: a text column (a collation or a character
// type), a string literal or a string function (LEFT(t, 1)).
func (c *Catalog) setOpStaticText(stmt *query.UnionStmt, n int) []bool {
	out := make([]bool, n)
	var blocks []*query.SelectStmt
	var add func(s query.Statement, depth int)
	add = func(s query.Statement, depth int) {
		for _, b := range statementBlocks(s, depth) {
			if inner := parenthesizedQueryOf(b); inner != nil && depth < 32 {
				add(inner, depth+1) // (SELECT c ... LIMIT 1)
				continue
			}
			blocks = append(blocks, b)
		}
	}
	add(stmt, 0)
	for _, b := range blocks {
		colls := c.resultCollations(b)
		for i := 0; i < n; i++ {
			if i < len(colls) && colls[i] != "" && !isResultMarker(colls[i]) {
				out[i] = true
			}
			if i < len(b.Columns) && (query.TextTypedExpression(unaliased(b.Columns[i])) || c.characterColumnItem(b, b.Columns[i])) {
				out[i] = true
			}
		}
	}
	return out
}

// characterColumnItem reports a select item of s naming a CHAR, VARCHAR,
// TEXT, ENUM or SET column of one of its base tables.
func (c *Catalog) characterColumnItem(s *query.SelectStmt, item query.Expression) bool {
	t, ok := c.baseColumnItemType(s, item)
	return ok && characterSQLType(t)
}

// baseColumnItemType is the declared type of a select item of s naming
// one column of one of its base tables.
func (c *Catalog) baseColumnItemType(s *query.SelectStmt, item query.Expression) (string, bool) {
	var qualifier, name string
	switch e := unaliased(item).(type) {
	case *query.Identifier:
		name = e.Name
	case *query.QualifiedIdentifier:
		qualifier, name = e.Table, e.Column
	default:
		return "", false
	}
	refs := []*query.TableRef{s.From}
	for _, j := range s.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	found := 0
	sqlType := ""
	for _, ref := range refs {
		if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JSONTable != nil || ref.JoinGroup != nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		if qualifier != "" && !strings.EqualFold(qualifier, alias) {
			continue
		}
		t, ok := c.tables[ref.Name]
		if !ok {
			continue
		}
		for _, col := range t.Columns {
			if strings.EqualFold(col.Name, name) {
				found++
				sqlType = col.SQLType
			}
		}
	}
	return sqlType, found == 1 && sqlType != ""
}

// characterSQLType reports a declared character type: CHAR, VARCHAR,
// TEXT, ENUM or SET (not BINARY or BLOB).
func characterSQLType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	for _, p := range []string{"CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET", "NCHAR", "NVARCHAR"} {
		if t == p || strings.HasPrefix(t, p+"(") || strings.HasPrefix(t, p+" ") {
			return true
		}
	}
	return false
}

// decimalPrecisionScaleOf reads DECIMAL(p,s) (scale 0 without one).
func decimalPrecisionScaleOf(t string) (int, int) {
	_, args, ok := strings.Cut(t, "(")
	if !ok {
		return 10, 0
	}
	args = strings.TrimSuffix(strings.TrimSpace(args), ")")
	p, s, _ := strings.Cut(args, ",")
	pi, _ := strconv.Atoi(strings.TrimSpace(p))
	si, _ := strconv.Atoi(strings.TrimSpace(s))
	return pi, si
}

// literalDecimalScale is the scale of a decimal literal that is item i of
// side's select list (SELECT 1.0 is DECIMAL(2,1)), -1 otherwise.
func literalDecimalScale(side query.Statement, i int) int {
	sel, ok := side.(*query.SelectStmt)
	if !ok || i >= len(sel.Columns) {
		return -1
	}
	e := sel.Columns[i]
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	n, ok := e.(*query.NumberLiteral)
	if !ok || strings.ContainsAny(n.Raw, "eExX") {
		return -1
	}
	if dot := strings.IndexByte(n.Raw, '.'); dot >= 0 {
		return len(n.Raw) - dot - 1
	}
	return -1
}

// setOpStringColumns is setOpStaticText with the columns a DATE,
// DATETIME or TIME branch types too: beside numbers such a column is a
// string in MySQL (TIME UNION DOUBLE is VARCHAR), so the numbers are its
// text even when the temporal branch read no rows.
func (c *Catalog) setOpStringColumns(stmt *query.UnionStmt, n int) []bool {
	out := c.setOpStaticText(stmt, n)
	var add func(s query.Statement, depth int)
	add = func(s query.Statement, depth int) {
		for _, b := range statementBlocks(s, depth) {
			if inner := parenthesizedQueryOf(b); inner != nil && depth < 32 {
				add(inner, depth+1)
				continue
			}
			for i, t := range c.selectTemporalTypes(b, depth+1) {
				switch t.kind {
				case "DATE", "DATETIME", "TIME":
					if i < n {
						out[i] = true
					}
				}
			}
		}
	}
	add(stmt, 0)
	return out
}
