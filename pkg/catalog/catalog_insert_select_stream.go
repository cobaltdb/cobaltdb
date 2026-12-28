package catalog

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// INSERT ... SELECT ran its query to the end and held every result row
// before inserting the first (selectInsertRows): a 1M row copy kept the
// source rows in memory next to the transaction's buffered writes. When
// the query reads neither the target table nor anything the target's
// triggers could change, its rows can be inserted as they are read: the
// query runs with a row sink (catalog_row_stream.go) that converts each
// batch (insertSelectRows) and passes it to the INSERT's row loop. The
// query's shape decides as for any streamed SELECT: one that needs its
// whole result (ORDER BY, DISTINCT, grouping, joins, subqueries) returns
// its rows as before. MySQL also reads the source to the end first when it
// is the target (a temporary table), which is why such statements keep
// the full read.

// insertSelectStreamOff turns the streaming off (tests compare both).
var insertSelectStreamOff bool

// SetInsertSelectStreaming turns INSERT ... SELECT streaming on or off and
// returns a function restoring the previous setting (tests).
func SetInsertSelectStreaming(on bool) func() {
	old := insertSelectStreamOff
	insertSelectStreamOff = !on
	return func() { insertSelectStreamOff = old }
}

// insertSelectStreamed counts the INSERT ... SELECT batches inserted as
// they were read (InsertSelectStreamedBatches).
var insertSelectStreamed atomic.Int64

// InsertSelectStreamedBatches is the number of INSERT ... SELECT row
// batches inserted while their query ran.
func InsertSelectStreamedBatches() int64 { return insertSelectStreamed.Load() }

// errInsertSelectStop ends a streamed query once the INSERT failed.
var errInsertSelectStop = errors.New("INSERT ... SELECT stopped")

// insertSelectStreams reports whether stmt's query may stream into its
// rows: the INSERT has no RETURNING, the target no triggers, and the query
// reads no table the INSERT writes.
func (c *Catalog) insertSelectStreams(stmt *query.InsertStmt, table *TableDef, snap *insertSnapshot) bool {
	if insertSelectStreamOff || len(stmt.Returning) > 0 || len(snap.triggers) > 0 || stmt.OnConflict != nil {
		return false
	}
	target := strings.ToLower(table.Name)
	for _, name := range c.ReadTables(stmt.Select) {
		if name == "" {
			continue
		}
		if name == target {
			return false
		}
	}
	return true
}

// streamInsertSelect runs stmt's query, inserting its rows a batch at a
// time through runRows (or, when its shape keeps its rows, all at once at
// the end). A failure of the INSERT is left in *insertErr.
func (c *Catalog) streamInsertSelect(stmt *query.InsertStmt, numCols int, args []interface{}, insertErr *error, runRows func(insertValueSource, int)) error {
	c.mu.RLock()
	conv := c.newInsertSelectRows(stmt, numCols, args)
	c.mu.RUnlock()
	base := 0
	called := false
	sink := func(cols []string, rows [][]interface{}) error {
		called = true
		insertSelectStreamed.Add(1)
		if len(cols) != numCols {
			return insertSelectColumnCount(numCols, len(cols))
		}
		r := *conv
		r.rows, r.base = rows, base
		runRows(insertValueSource{sel: &r}, base)
		base += len(rows)
		if *insertErr != nil {
			return errInsertSelectStop
		}
		return nil
	}
	unbind := BindRowSink(stmt.Select, sink)
	c.mu.RLock()
	unordered := BindOrderedPartitionReads()
	cols, rows, err := c.selectLockedInternal(stmt.Select, args, true)
	unordered()
	c.mu.RUnlock()
	unbind()
	switch {
	case errors.Is(err, errInsertSelectStop):
		return nil
	case err != nil:
		if called && strings.Contains(err.Error(), "column count mismatch") {
			return err
		}
		return fmt.Errorf("INSERT...SELECT failed: %w", err)
	case called:
		return nil
	}
	if cols != nil && len(cols) != numCols {
		return insertSelectColumnCount(numCols, len(cols))
	}
	r := *conv
	r.rows = rows
	runRows(insertValueSource{sel: &r}, 0)
	return nil
}
