package catalog

import (
	"hash/maphash"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// UNION (distinct) of derived tables and CTEs (executeCTEUnion) held both
// sides' rows and a key string per distinct row: SELECT COUNT(*) FROM
// (SELECT * FROM t UNION SELECT * FROM t) u over 1M rows peaked at 2.9 GB.
// unionDistinct keeps the rows it returns and, per row, a 64-bit hash of
// its key in a chained table (a candidate's key is computed again to
// confirm a match), and reads a right side that is a single SELECT
// through a row sink, one batch at a time, instead of holding it whole.
//
// textSetOpSides converts the number side of a text/number column from
// the first non-NULL value of each side, so the right side's rows are
// held until each column that may need it has one (usually the first
// row); then the left rows are converted if needed and entered, and the
// right rows follow.

var unionHashSeed = maphash.MakeSeed()

var unionStreamOff atomic.Bool

// SetUnionStreaming turns the streamed UNION of derived results on (the
// default) or off, for tests comparing it with the full pass; it returns
// a function restoring the previous setting.
func SetUnionStreaming(on bool) func() {
	prev := !unionStreamOff.Swap(!on)
	return func() { unionStreamOff.Store(!prev) }
}

// rowDedupe keeps the first of equal rows (equal keys:
// rowKeyForDedup(FoldRowForCompare(row, folds))).
type rowDedupe struct {
	folds RowFolds
	rows  [][]interface{}
	head  map[uint64]int32 // key hash -> index+1 of the last row with it
	next  []int32          // per row: index+1 of the previous row with its hash
}

func newRowDedupe(folds RowFolds, n int) *rowDedupe {
	return &rowDedupe{folds: folds, rows: make([][]interface{}, 0, n), head: make(map[uint64]int32, n), next: make([]int32, 0, n)}
}

func (d *rowDedupe) key(row []interface{}) string {
	return rowKeyForDedup(FoldRowForCompare(row, d.folds))
}

// add keeps row unless an equal row was kept.
func (d *rowDedupe) add(row []interface{}) {
	k := d.key(row)
	h := maphash.String(unionHashSeed, k)
	first := d.head[h]
	for i := first; i != 0; i = d.next[i-1] {
		if d.key(d.rows[i-1]) == k {
			return
		}
	}
	d.rows = append(d.rows, row)
	d.next = append(d.next, first)
	d.head[h] = int32(len(d.rows)) // #nosec G115 -- bounded by maxRecursiveCTERows-scale results
}

// unionDistinct is UNION (not ALL) of leftRows and stmt's right side. It
// returns the right side's columns (for the column count check).
func (c *Catalog) unionDistinct(stmt *query.UnionStmt, leftCols []string, leftRows [][]interface{}, args []interface{}, folds RowFolds) ([]string, [][]interface{}, error) {
	n := len(leftCols)
	leftKind := make([]int, n)
	rightKind := make([]int, n)
	unknown := 0 // columns whose right kind still decides a conversion
	for i := range leftKind {
		leftKind[i] = setOpValueKind(leftRows, i)
		rightKind[i] = -1
		if leftKind[i] == setOpSideText || leftKind[i] == setOpSideNumber {
			unknown++
		} else {
			rightKind[i] = setOpSideOther
		}
	}
	d := newRowDedupe(folds, len(leftRows))
	var pending [][]interface{}
	started := false
	var convertRight []int // columns whose right values become text
	rightScale := map[int]int{}
	start := func() {
		started = true
		for i := 0; i < n; i++ {
			lk, rk := leftKind[i], rightKind[i]
			if !(lk == setOpSideText && rk == setOpSideNumber) && !(lk == setOpSideNumber && rk == setOpSideText) {
				continue
			}
			side := stmt.Left
			if rk == setOpSideNumber {
				side = stmt.Right
			}
			scale := literalDecimalScale(side, i)
			if colls := c.resultCollations(side); i < len(colls) && len(colls[i]) > len(decimalMarker) && colls[i][:len(decimalMarker)] == decimalMarker {
				_, s := decimalPrecisionScaleOf(colls[i][len(decimalMarker):])
				scale = s
			}
			if rk == setOpSideNumber {
				convertRight = append(convertRight, i)
				rightScale[i] = scale
				continue
			}
			converted := make([][]interface{}, len(leftRows))
			for j, row := range leftRows {
				copied := append([]interface{}(nil), row...)
				if i < len(copied) && copied[i] != nil {
					copied[i] = setOpNumberToText(copied[i], scale)
				}
				converted[j] = copied
			}
			leftRows = converted
		}
		for _, row := range leftRows {
			d.add(row)
		}
		leftRows = nil
	}
	enter := func(row []interface{}) {
		if len(convertRight) > 0 {
			row = append([]interface{}(nil), row...)
		}
		for _, i := range convertRight {
			if i < len(row) && row[i] != nil {
				row[i] = setOpNumberToText(row[i], rightScale[i])
			}
		}
		d.add(row)
	}
	take := func(row []interface{}) {
		if started {
			enter(row)
			return
		}
		for i := 0; i < n && unknown > 0; i++ {
			if rightKind[i] >= 0 || i >= len(row) || row[i] == nil {
				continue
			}
			rightKind[i] = setOpValueKind([][]interface{}{row}, i)
			unknown--
		}
		pending = append(pending, row)
		if unknown == 0 {
			start()
			for _, r := range pending {
				enter(r)
			}
			pending = nil
		}
	}
	finish := func() {
		if !started {
			for i := range rightKind {
				if rightKind[i] < 0 {
					rightKind[i] = setOpSideOther
				}
			}
			start()
			for _, r := range pending {
				enter(r)
			}
			pending = nil
		}
	}

	right, single := stmt.Right.(*query.SelectStmt)
	if !single {
		rightCols, rightRows, err := c.executeCTEUnion(stmt.Right.(*query.UnionStmt), args)
		if err != nil {
			return nil, nil, err
		}
		if len(rightCols) != n {
			return nil, nil, ErrSetOpColumnCount
		}
		for _, row := range rightRows {
			take(row)
		}
		finish()
		return rightCols, d.rows, nil
	}
	var sinkCols []string
	called := false
	sink := func(cols []string, rows [][]interface{}) error {
		called, sinkCols = true, cols
		if len(cols) != n {
			return ErrSetOpColumnCount
		}
		for _, row := range rows {
			take(detachRow(row, nil))
		}
		return nil
	}
	unbind := BindRowSink(right, sink)
	rightCols, rightRows, err := c.selectLocked(right, args)
	unbind()
	if err != nil {
		return nil, nil, err
	}
	if called {
		rightCols = sinkCols
	} else {
		if len(rightCols) != n {
			return nil, nil, ErrSetOpColumnCount
		}
		for _, row := range rightRows {
			take(row)
		}
	}
	finish()
	return rightCols, d.rows, nil
}
