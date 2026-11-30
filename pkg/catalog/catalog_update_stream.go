package catalog

import (
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A buffered UPDATE collected an entry (key, old and new row, the old
// row's bytes) for every matched row before writing the first: a
// 500,000-row UPDATE held ~280 MB of them. When nothing the scan
// evaluates can read what the statement writes, the scan hands its
// entries over in chunks of updateChunkRows, buffered as they come
// (updateStreams decides). The scan then reads pending writes as they
// were when it started (pendingBefore), so it never meets its own.

const updateChunkRows = 4096

var updateStreamOff atomic.Bool

// updateChunks counts the chunks chunked UPDATEs wrote (UpdateChunkCount).
var updateChunks atomic.Int64

// UpdateChunkCount is the number of chunks chunked UPDATEs have written,
// for tests.
func UpdateChunkCount() int64 { return updateChunks.Load() }

// SetUpdateStreaming turns chunked UPDATE writes on (the default) or off,
// for tests comparing them with the collect-then-write pass; it returns a
// function restoring the previous setting.
func SetUpdateStreaming(on bool) func() {
	prev := !updateStreamOff.Swap(!on)
	return func() { updateStreamOff.Store(!prev) }
}

// updateStreams reports whether a buffered single-table UPDATE may write
// its rows in chunks while it scans. Writing early is invisible only when
// the scan's per-row work reads nothing the earlier rows' writes change:
//   - no triggers (BEFORE UPDATE triggers all run before the first write),
//     RETURNING, ORDER BY or partitioning (rows may move between trees);
//   - no subqueries, stored functions or row-level security policies,
//     which could read the table;
//   - the columns the statement may change (SET columns, generated and
//     ON UPDATE columns) are in no primary key, UNIQUE column or unique
//     index (their checks read the statement's other rows) and in no
//     foreign key, as child or parent.
//
// Called with c.mu held (it reads every table's foreign keys).
func (c *Catalog) updateStreams(table *TableDef, stmt *query.UpdateStmt, snap *updateSnapshot) bool {
	if updateStreamOff.Load() || len(snap.triggers) > 0 || len(stmt.Returning) > 0 ||
		len(stmt.OrderBy) > 0 || table.Partition != nil || c.enableRLS {
		return false
	}
	if m := c.storedFunctions.Load(); m != nil && len(*m) > 0 {
		return false
	}
	if hasSubqueriesInExpr(stmt.Where) {
		return false
	}
	touched := map[string]bool{}
	for _, s := range stmt.Set {
		if hasSubqueriesInExpr(s.Value) {
			return false
		}
		touched[strings.ToLower(s.Column)] = true
	}
	for _, col := range table.Columns {
		if col.Generated != "" || col.OnUpdate != "" {
			touched[strings.ToLower(col.Name)] = true
		}
	}
	for _, col := range table.Columns {
		if touched[strings.ToLower(col.Name)] && (col.PrimaryKey || col.Unique) {
			return false
		}
	}
	for _, name := range table.PrimaryKey {
		if touched[strings.ToLower(name)] {
			return false
		}
	}
	for _, idx := range snap.indexes {
		if idx.def == nil || !idx.def.Unique {
			continue
		}
		for _, name := range idx.def.Columns {
			if touched[strings.ToLower(name)] {
				return false
			}
		}
	}
	for _, other := range c.tables {
		for _, fk := range other.ForeignKeys {
			var names []string
			if strings.EqualFold(other.Name, table.Name) {
				names = append(names, fk.Columns...)
			}
			if strings.EqualFold(fk.ReferencedTable, table.Name) {
				if len(fk.ReferencedColumns) == 0 {
					return false // references the primary key implicitly
				}
				names = append(names, fk.ReferencedColumns...)
			}
			for _, name := range names {
				if touched[strings.ToLower(name)] {
					return false
				}
			}
		}
	}
	return true
}
