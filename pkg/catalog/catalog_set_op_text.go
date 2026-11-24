package catalog

import (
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
	for i := 0; i < n; i++ {
		lk, rk := setOpValueKind(left, i), setOpValueKind(right, i)
		if !(lk == setOpSideText && rk == setOpSideNumber) && !(lk == setOpSideNumber && rk == setOpSideText) {
			continue
		}
		rows, side := left, stmt.Left
		if rk == setOpSideNumber {
			rows, side = right, stmt.Right
		}
		scale := literalDecimalScale(side, i)
		if colls := c.resultCollations(side); i < len(colls) && strings.HasPrefix(colls[i], decimalMarker) {
			_, s := decimalPrecisionScaleOf(strings.TrimPrefix(colls[i], decimalMarker))
			scale = s
		}
		converted := make([][]interface{}, len(rows))
		for j, row := range rows {
			copied := append([]interface{}(nil), row...)
			if i < len(copied) && copied[i] != nil {
				copied[i] = setOpNumberToText(copied[i], scale)
			}
			converted[j] = copied
		}
		if rk == setOpSideNumber {
			right = converted
		} else {
			left = converted
		}
	}
	return left, right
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
