package engine

import (
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A set operation column whose one side is text and other side numbers
// is a string column in MySQL: every value is converted to its text
// first, so `SELECT id ... UNION SELECT name ...` de-duplicates 1 and '1'
// as one row and a DECIMAL(5,2) branch is '1.50'. The engine compared
// the number with the string (two rows) and sent 1.5.

const (
	setOpOther = iota
	setOpText
	setOpNumber
)

// setOpSideKind is whether column i of r is text, numbers or neither, by
// its declared type, else by its first value.
func setOpSideKind(r *Rows, i int) int {
	if i < len(r.declTypes) && r.declTypes[i] != "" {
		t := strings.ToUpper(r.declTypes[i])
		switch {
		case isTemporalDecl(r.declTypes[i]) || strings.HasPrefix(t, "DATE") || strings.HasPrefix(t, "TIME"):
			// A date or time beside a number makes the column a string
			// too (DATE UNION INT is VARCHAR).
			return setOpText
		case strings.Contains(t, "CHAR"), strings.Contains(t, "TEXT"),
			strings.HasPrefix(t, "ENUM"), strings.HasPrefix(t, "SET"):
			return setOpText
		case strings.Contains(t, "INT"), strings.HasPrefix(t, "DECIMAL"), strings.HasPrefix(t, "NUMERIC"),
			strings.HasPrefix(t, "FLOAT"), strings.HasPrefix(t, "DOUBLE"), strings.HasPrefix(t, "REAL"):
			return setOpNumber
		}
		return setOpOther
	}
	for _, row := range r.rows {
		if i >= len(row) || row[i] == nil {
			continue
		}
		switch row[i].(type) {
		case string, catalog.StringBox:
			return setOpText
		case int64, int, float64, uint64, query.Decimal:
			return setOpNumber
		}
		return setOpOther
	}
	return setOpOther
}

// setOpNumberText is v as MySQL converts a number to a string column's
// text; scale is a DECIMAL column's (-1: none).
func setOpNumberText(v interface{}, scale int) interface{} {
	switch x := v.(type) {
	case int64:
		if scale > 0 { // a whole DECIMAL value reads back as an integer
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

// setOpConv is a set operation column whose number side becomes text.
type setOpConv struct {
	col   int
	scale int  // the number side's DECIMAL scale (-1: none)
	right bool // the right side is the number side
	// stored is the text MySQL stores for a value of the number side's
	// item (catalog.SetOpStoredText: SUM(d) keeps d's scale, AVG and
	// quotients nine digits), nil when none.
	stored func(interface{}) (string, bool)
	// unscale takes the values of a catalog.SetOpScaledItem (IFNULL(d,
	// 0) gives d's DECIMAL at its scale) back as numbers: the column is
	// no string column.
	unscale bool
}

// textSetOpConversions lists the text/number columns of stmt, a set
// operation whose sides read left and right.
// str marks the string columns of the whole tree (catalog.
// SetOpTreeColumns): every number side of one becomes text.
func (db *DB) textSetOpConversions(stmt *query.UnionStmt, left, right *Rows, str []bool) []setOpConv {
	out := db.textSetOpTextConversions(stmt, left, right, str)
	if stmt == nil {
		return out
	}
	texted := map[[2]int]bool{}
	for _, cv := range out {
		texted[[2]int{cv.col, boolInt(cv.right)}] = true
	}
	for i := range left.columns {
		for _, right := range []bool{false, true} {
			side := stmt.Left
			if right {
				side = stmt.Right
			}
			if !texted[[2]int{i, boolInt(right)}] && catalog.SetOpScaledItem(side, i) {
				out = append(out, setOpConv{col: i, right: right, unscale: true})
			}
		}
	}
	return out
}

// textSetOpTextConversions is textSetOpConversions' columns whose
// numbers become text.
func (db *DB) textSetOpTextConversions(stmt *query.UnionStmt, left, right *Rows, str []bool) []setOpConv {
	var out []setOpConv
	for i := range left.columns {
		lk, rk := setOpSideKind(left, i), setOpSideKind(right, i)
		if i < len(str) && str[i] && (lk == setOpNumber || rk == setOpNumber) {
			if lk == setOpNumber {
				out = append(out, db.setOpConvFor(stmt, left, i, false))
			}
			if rk == setOpNumber {
				out = append(out, db.setOpConvFor(stmt, right, i, true))
			}
			continue
		}
		if !(lk == setOpText && rk == setOpNumber) && !(lk == setOpNumber && rk == setOpText) {
			continue
		}
		side := left
		if rk == setOpNumber {
			side = right
		}
		out = append(out, db.setOpConvFor(stmt, side, i, rk == setOpNumber))
	}
	return out
}

// setOpConvFor is the conversion of column i of side, stmt's right side
// when right.
func (db *DB) setOpConvFor(stmt *query.UnionStmt, side *Rows, i int, right bool) setOpConv {
	cv := setOpConv{col: i, scale: -1, right: right}
	if stmt != nil {
		branch := stmt.Left
		if right {
			branch = stmt.Right
		}
		if catalog.SetOpScaledItem(branch, i) {
			return cv // the chosen branch's own digits: IFNULL(d, 0) is '0'
		}
	}
	if i < len(side.declTypes) {
		if s, ok := decimalTypeScale(side.declTypes[i]); ok {
			cv.scale = s
		}
	}
	if stmt != nil {
		branch := stmt.Left
		if cv.right {
			branch = stmt.Right
		}
		cv.stored = db.catalog.SetOpStoredText(branch, i)
	}
	return cv
}

// convertRow applies cv to row in place.
func (cv setOpConv) convertRow(row []interface{}) {
	if cv.unscale {
		if cv.col < len(row) {
			row[cv.col] = catalog.UnscaledBranchValue(row[cv.col])
		}
		return
	}
	if cv.col < len(row) && row[cv.col] != nil {
		if cv.stored != nil {
			switch row[cv.col].(type) {
			case int64, float64, query.Decimal:
				if text, ok := cv.stored(row[cv.col]); ok {
					row[cv.col] = text
					return
				}
			}
		}
		row[cv.col] = setOpNumberText(row[cv.col], cv.scale)
	}
}

// textSetOpColumns converts the number side of each text/number column
// of a set operation to text (copying the rows it changes).
func (db *DB) textSetOpColumns(stmt *query.UnionStmt, left, right *Rows, str []bool) (*Rows, *Rows) {
	for _, cv := range db.textSetOpConversions(stmt, left, right, str) {
		side := left
		if cv.right {
			side = right
		}
		converted := &Rows{columns: side.columns, declTypes: side.declTypes, rows: make([][]interface{}, len(side.rows))}
		for j, row := range side.rows {
			copied := append([]interface{}(nil), row...)
			cv.convertRow(copied)
			converted.rows[j] = copied
		}
		if cv.right {
			right = converted
		} else {
			left = converted
		}
	}
	return left, right
}
