package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// A single-table scan decodes every stored row it reads, every column of
// it, though the statement may read two of them: on a table with a JSON
// column and a text with quotes, `SELECT id FROM w WHERE a = 7` spent 40%
// of its time decoding the document and the text (a json.Unmarshal each)
// for every row. The scans below decode only the columns the statement
// names (scanReadColumns, joinReadColumns' walk); the others are NULL in
// the decoded row, which nothing past the WHERE, projection and window
// keys reads.

// scanColumnPruningOff decodes every column (tests compare both).
var scanColumnPruningOff bool

// SetScanColumnPruning turns the column pruning of single-table scans on
// or off and returns a function restoring the previous setting (tests).
func SetScanColumnPruning(on bool) func() {
	old := scanColumnPruningOff
	scanColumnPruningOff = !on
	return func() { scanColumnPruningOff = old }
}

// scanReadColumns marks the columns of table a scan for stmt must decode:
// those stmt names anywhere (subqueries included) and those selectCols
// read by position. nil decodes every column: a star, RLS (policies read
// whole rows), or a statement joinReadColumns cannot place.
func (c *Catalog) scanReadColumns(stmt *query.SelectStmt, table *TableDef, selectCols []selectColInfo) []bool {
	if scanColumnPruningOff || stmt == nil || stmt.From == nil || table == nil || (c.enableRLS && c.rlsManager != nil) {
		return nil
	}
	need := joinReadColumns(stmt, refAlias(stmt.From), table.Columns)
	if need == nil {
		return nil
	}
	for _, ci := range selectCols {
		if ci.index >= 0 && ci.index < len(need) {
			need[ci.index] = true
		}
	}
	return need
}

// prunedRowDecoder decodes stored rows of one table into one reused row,
// only the columns need marks (nil: all). A decoded row is valid until
// the next decode.
type prunedRowDecoder struct {
	numCols int
	need    []bool
	row     []interface{}
	strs    []string
}

func newPrunedRowDecoder(numCols int, need []bool) *prunedRowDecoder {
	return &prunedRowDecoder{numCols: numCols, need: need, row: make([]interface{}, numCols), strs: make([]string, numCols)}
}

func (d *prunedRowDecoder) decode(data []byte) (VersionedRow, error) {
	if len(data) > 2 && data[0] == '{' {
		if vrow, _, ok := decodeVersionedRowColumns(data, d.numCols, d.row, d.strs, 0, d.need); ok {
			return vrow, nil
		}
	}
	return decodeVersionedRow(data, d.numCols)
}
