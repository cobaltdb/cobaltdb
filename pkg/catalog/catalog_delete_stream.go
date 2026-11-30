package catalog

import (
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A buffered DELETE collected an entry (key, row bytes, decoded row) for
// every matched row before writing the first. As chunked UPDATEs do
// (catalog_update_stream.go), the scan hands its entries over every
// updateChunkRows rows when deleteStreams allows it, and reads pending
// writes as they were before its first chunk.

var deleteStreamOff atomic.Bool

// deleteChunks counts the chunks chunked DELETEs wrote (DeleteChunkCount).
var deleteChunks atomic.Int64

// SetDeleteStreaming turns chunked DELETE writes on (the default) or off,
// for tests comparing them with the collect-then-write pass; it returns a
// function restoring the previous setting.
func SetDeleteStreaming(on bool) func() {
	prev := !deleteStreamOff.Swap(!on)
	return func() { deleteStreamOff.Store(!prev) }
}

// DeleteChunkCount is the number of chunks chunked DELETEs have written,
// for tests.
func DeleteChunkCount() int64 { return deleteChunks.Load() }

// deleteStreams reports whether a buffered single-table DELETE may write
// its rows in chunks while it scans: no DELETE triggers, RETURNING, ORDER
// BY or partitioning, no subqueries, stored functions or row-level
// security (which could read the table), and no foreign key references
// the table (its actions change other rows, possibly ones the scan has
// still to read). Called with c.mu held.
func (c *Catalog) deleteStreams(table *TableDef, stmt *query.DeleteStmt) bool {
	if deleteStreamOff.Load() || len(stmt.Returning) > 0 || len(stmt.OrderBy) > 0 ||
		table.Partition != nil || c.enableRLS || hasSubqueriesInExpr(stmt.Where) ||
		len(c.getTriggersForTableLocked(stmt.Table, "DELETE")) > 0 {
		return false
	}
	if m := c.storedFunctions.Load(); m != nil && len(*m) > 0 {
		return false
	}
	for _, other := range c.tables {
		for _, fk := range other.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, table.Name) {
				return false
			}
		}
	}
	return true
}
