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
// right rows follow (unionMerge). A derived UNION read a batch at a time
// passes its rows on instead of holding them (catalog_union_spill.go).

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

// unionMerge combines a UNION's two sides in order. textSetOpSides
// converts the number side of a text/number column from the first
// non-NULL value of each side, so the left side's rows are held (hold)
// and the right side's first rows too (pending) until each column that
// may need it has a right value; then the left rows go out converted if
// needed, followed by the right rows. put takes each row of the result in
// order (UNION's callers drop repeats there).
type unionMerge struct {
	c            *Catalog
	stmt         *query.UnionStmt
	n            int
	leftKind     []int // -1 until a non-NULL value
	rightKind    []int
	unknown      int // columns whose right kind still decides a conversion
	hold         *unionHold
	pending      [][]interface{}
	started      bool
	convertLeft  []setOpTextConv // columns whose left values become text
	convertRight []setOpTextConv // columns whose right values become text
	widen        []int           // DATE columns read as DATETIME (setOpDateWidening)
	hybridLeft   []bool          // HybridSetOpItems of each side
	hybridRight  []bool
	rowsMet      int // rows converted, numbering hybrid TIME warnings
	put          func(row []interface{}) error
	putRight     func(row []interface{}) error // set: right rows go here, left rows wait for eachLeft
}

func newUnionMerge(c *Catalog, stmt *query.UnionStmt, n int, hold *unionHold, put func([]interface{}) error) *unionMerge {
	m := &unionMerge{c: c, stmt: stmt, n: n, leftKind: make([]int, n), rightKind: make([]int, n), hold: hold, put: put, widen: c.setOpDateWidening(stmt), hybridLeft: HybridSetOpItems(stmt.Left), hybridRight: HybridSetOpItems(stmt.Right)}
	for i := range m.leftKind {
		m.leftKind[i] = -1
	}
	return m
}

// left takes the next left row.
func (m *unionMerge) left(row []interface{}) error {
	for i := 0; i < m.n; i++ {
		if m.leftKind[i] < 0 && i < len(row) && row[i] != nil {
			m.leftKind[i] = setOpValueKind([][]interface{}{row}, i)
		}
	}
	return m.hold.add(row)
}

// endLeft follows the last left row.
func (m *unionMerge) endLeft() {
	var static []bool
	for i := range m.leftKind {
		if m.leftKind[i] < 0 {
			m.leftKind[i] = setOpSideOther
			// A left side without values whose column is a string by
			// its definition still makes the right side's numbers text.
			if static == nil {
				static = m.c.setOpStringColumns(m.stmt, m.n)
			}
			if static[i] {
				m.leftKind[i] = setOpSideText
			}
		}
		m.rightKind[i] = -1
		if m.leftKind[i] == setOpSideText || m.leftKind[i] == setOpSideNumber {
			m.unknown++
		} else {
			m.rightKind[i] = setOpSideOther
		}
	}
}

// right takes the next right row.
func (m *unionMerge) right(row []interface{}) error {
	if m.started {
		return m.enter(row)
	}
	for i := 0; i < m.n && m.unknown > 0; i++ {
		if m.rightKind[i] >= 0 || i >= len(row) || row[i] == nil {
			continue
		}
		m.rightKind[i] = setOpValueKind([][]interface{}{row}, i)
		m.unknown--
	}
	m.pending = append(m.pending, row)
	if m.unknown == 0 {
		return m.start()
	}
	return nil
}

// finish follows the last right row.
func (m *unionMerge) finish() error {
	if m.started {
		return nil
	}
	for i := range m.rightKind {
		if m.rightKind[i] < 0 {
			m.rightKind[i] = setOpSideOther
		}
	}
	return m.start()
}

func (m *unionMerge) start() error {
	m.started = true
	var static []bool
	treeStr := m.c.setOpTextOf(m.stmt).str
	for i := 0; i < m.n; i++ {
		lk, rk := m.leftKind[i], m.rightKind[i]
		if i < len(treeStr) && treeStr[i] && (lk == setOpSideNumber || rk == setOpSideNumber) {
			// A string column of the whole tree: every number side
			// becomes text with its own digits (setOpTreeColumns).
			if lk == setOpSideNumber {
				m.convertLeft = append(m.convertLeft, m.c.setOpTextConvFor(m.stmt.Left, i))
			}
			if rk == setOpSideNumber {
				m.convertRight = append(m.convertRight, m.c.setOpTextConvFor(m.stmt.Right, i))
			}
			continue
		}
		if !(lk == setOpSideText && rk == setOpSideNumber) && !(lk == setOpSideNumber && rk == setOpSideText) {
			if lk != setOpSideNumber && rk != setOpSideNumber {
				continue
			}
			// No text value met the numbers, but a branch makes the
			// column a string (textSetOpSides).
			if static == nil {
				static = m.c.setOpStringColumns(m.stmt, m.n)
			}
			if !static[i] || (lk == setOpSideNumber && rk == setOpSideNumber) {
				continue
			}
		}
		if rk == setOpSideNumber {
			m.convertRight = append(m.convertRight, m.c.setOpTextConvFor(m.stmt.Right, i))
		} else {
			m.convertLeft = append(m.convertLeft, m.c.setOpTextConvFor(m.stmt.Left, i))
		}
	}
	m.convertLeft = appendUnscaled(m.convertLeft, m.stmt.Left, m.n)
	m.convertRight = appendUnscaled(m.convertRight, m.stmt.Right, m.n)
	if m.putRight == nil {
		if err := m.eachLeft(m.put); err != nil {
			return err
		}
	}
	for _, r := range m.pending {
		if err := m.enter(r); err != nil {
			return err
		}
	}
	m.pending = nil
	return nil
}

func (m *unionMerge) enter(row []interface{}) error {
	row = m.zeroHybrid(row, m.hybridRight)
	if m.putRight != nil {
		return m.putRight(m.convert(row, m.convertRight))
	}
	return m.put(m.convert(row, m.convertRight))
}

// eachLeft passes the held left rows, converted, to fn and drops them.
func (m *unionMerge) eachLeft(fn func([]interface{}) error) error {
	err := m.hold.each(func(row []interface{}) error {
		return fn(m.convert(m.zeroHybrid(row, m.hybridLeft), m.convertLeft))
	})
	m.hold.close()
	return err
}

// zeroHybrid numbers row and gives the TIME values of its side's hybrid
// items in DATETIME columns the zero date-time (zeroHybridDates).
func (m *unionMerge) zeroHybrid(row []interface{}, hybrid []bool) []interface{} {
	m.rowsMet++
	if hybrid == nil || m.widen == nil {
		return row
	}
	return zeroHybridDates(row, m.widen, hybrid, m.stmt, m.rowsMet)
}

// convert returns row with the values of cols as text and its DATE
// values widened (a copy when one changes).
func (m *unionMerge) convert(row []interface{}, cols []setOpTextConv) []interface{} {
	row = widenDates(row, m.widen)
	if len(cols) == 0 {
		return row
	}
	row = append([]interface{}(nil), row...)
	for _, cv := range cols {
		if cv.col < len(row) && row[cv.col] != nil {
			if cv.unscale {
				row[cv.col] = UnscaledBranchValue(row[cv.col])
			} else {
				row[cv.col] = storedNumberText(row[cv.col], cv.scale, cv.stored)
			}
		}
	}
	return row
}

// appendUnscaled adds to convs the SetOpScaledItem columns of side
// among its n that no conversion makes text, as numbers again.
func appendUnscaled(convs []setOpTextConv, side query.Statement, n int) []setOpTextConv {
	texted := map[int]bool{}
	for _, cv := range convs {
		texted[cv.col] = true
	}
	for i := 0; i < n; i++ {
		if !texted[i] && SetOpScaledItem(side, i) {
			convs = append(convs, setOpTextConv{col: i, unscale: true})
		}
	}
	return convs
}

// rightSide passes stmt's right side to take a row at a time (a single
// SELECT through a row sink, its rows detached), returning its columns.
func (c *Catalog) rightSide(stmt *query.UnionStmt, n int, args []interface{}, take func([]interface{}) error) ([]string, error) {
	right, single := stmt.Right.(*query.SelectStmt)
	if !single {
		rightCols, rightRows, err := c.executeCTEUnion(stmt.Right.(*query.UnionStmt), args)
		if err != nil {
			return nil, err
		}
		if len(rightCols) != n {
			return nil, ErrSetOpColumnCount
		}
		for _, row := range rightRows {
			if err := take(row); err != nil {
				return nil, err
			}
		}
		return rightCols, nil
	}
	var sinkCols []string
	called := false
	sink := func(cols []string, rows [][]interface{}) error {
		called, sinkCols = true, cols
		if len(cols) != n {
			return ErrSetOpColumnCount
		}
		for _, row := range rows {
			if err := take(detachRow(row, nil)); err != nil {
				return err
			}
		}
		return nil
	}
	unbind := BindRowSink(right, sink)
	rightCols, rightRows, err := c.selectBlock(right, args)
	unbind()
	if err != nil {
		return nil, err
	}
	if called {
		return sinkCols, nil
	}
	if len(rightCols) != n {
		return nil, ErrSetOpColumnCount
	}
	for _, row := range rightRows {
		if err := take(row); err != nil {
			return nil, err
		}
	}
	return rightCols, nil
}

// unionDistinct is UNION (not ALL) of leftRows and stmt's right side. It
// returns the right side's columns (for the column count check).
func (c *Catalog) unionDistinct(stmt *query.UnionStmt, leftCols []string, leftRows [][]interface{}, args []interface{}, folds RowFolds) ([]string, [][]interface{}, error) {
	n := len(leftCols)
	d := newRowDedupe(folds, len(leftRows))
	m := newUnionMerge(c, stmt, n, &unionHold{}, func(row []interface{}) error {
		d.add(row)
		return nil
	})
	for _, row := range leftRows {
		if err := m.left(row); err != nil {
			return nil, nil, err
		}
	}
	m.endLeft()
	rightCols, err := c.rightSide(stmt, n, args, m.right)
	if err != nil {
		return nil, nil, err
	}
	if err := m.finish(); err != nil {
		return nil, nil, err
	}
	return rightCols, d.rows, nil
}
