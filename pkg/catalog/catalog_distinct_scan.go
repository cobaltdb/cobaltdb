package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// DISTINCT dropped repeated rows after the scan had collected every row:
// SELECT DISTINCT c FROM t LIMIT 10 over 1M rows held all of them (1 GB)
// to return ten. A single-table DISTINCT without ORDER BY or window
// functions now drops a repeated row while the table is read
// (distinctScan), keeping the first row of each value, as the pass after
// the scan did; LIMIT and OFFSET then stop the read at the rows they need,
// and the rows may stream to a bound sink (catalog_row_stream.go), which
// keeps only their keys. With RLS the rows a policy hides must not decide
// which of equal rows is kept, so the pass after the scan stays.

// distinctScanOff turns the in-scan DISTINCT off (tests compare both).
var distinctScanOff bool

// SetDistinctScan turns the in-scan DISTINCT on or off and returns a
// function restoring the previous setting (tests).
func SetDistinctScan(on bool) func() {
	old := distinctScanOff
	distinctScanOff = !on
	return func() { distinctScanOff = old }
}

// distinctInScan reports whether stmt's DISTINCT is applied while its
// table is read rather than after.
func (cat *Catalog) distinctInScan(stmt *query.SelectStmt, hasWindowFuncs bool) bool {
	return !distinctScanOff && stmt.Distinct && len(stmt.OrderBy) == 0 && !hasWindowFuncs &&
		!(cat.enableRLS && cat.rlsManager != nil)
}

// distinctScan remembers the values of the rows kept so far: a hash of
// each in memory and the values themselves in a keyDedupe log, written to
// a scratch file past unionSpillBytes. A map of the keys held them all:
// SELECT COUNT(*) FROM (SELECT DISTINCT c FROM t) over 1M distinct
// CHAR(120) values peaked at 332 MB.
type distinctScan struct {
	cols []selectColInfo
	keys *keyDedupe
}

// newDistinctScan returns the in-scan DISTINCT of stmt, nil when it has
// none; close it.
func (cat *Catalog) newDistinctScan(stmt *query.SelectStmt, selectCols []selectColInfo, hasWindowFuncs bool) *distinctScan {
	if !cat.distinctInScan(stmt, hasWindowFuncs) {
		return nil
	}
	d := &distinctScan{cols: selectCols, keys: newKeyDedupe(cat, nil)}
	d.keys.key = d.key
	return d
}

// key is row's value: its result columns, folded where they compare
// case-insensitively.
func (d *distinctScan) key(row []interface{}) string {
	visible := row
	if len(d.cols) < len(visible) {
		visible = visible[:len(d.cols)]
	}
	return rowKeyForDedup(foldSelectedRow(visible, d.cols))
}

// first reports whether row is the first row of its value.
func (d *distinctScan) first(row []interface{}) (bool, error) {
	return d.keys.add(row)
}

func (d *distinctScan) close() { d.keys.close() }
