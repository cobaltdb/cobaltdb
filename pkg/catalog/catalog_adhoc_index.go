package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Statement-scoped hash indexes. A correlated subquery on a column without
// an index - `UPDATE c SET total = (SELECT SUM(amount) FROM o WHERE o.cid =
// c.id)`, `DELETE FROM c WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.cid =
// c.id)` - read the inner table in full once per outer row: 2.5 minutes
// for 4,000 x 40,000 rows. When one top-level catalog call looks a table up
// by equality on the same unindexed column adhocIndexMinProbes times, it
// builds a hash index of that column for the rest of the call (kept in the
// goroutine's subquery cache) and answers further lookups from it.
//
// The index only narrows candidates: callers read each candidate through
// the transaction's pending writes and evaluate the whole WHERE, so it is a
// superset. Keys are inValueKeys of the (folded, for a case-insensitive
// column) value, which cover every way compareValues finds two values
// equal. Writes the transaction buffers after the build are added before
// each lookup (a row's old entry stays: a superset still); a rollback to a
// savepoint that truncates the writes, a change of transaction (statements
// committing as they go) or a direct tree write (undo entries) drops the
// index (adhocIndex.current). Without a transaction a statement may write
// trees directly, which the index would not see, so only read-only calls
// (SELECT) use it then.

// adhocIndexMinProbes is the number of equality lookups of one unindexed
// column within a call after which the column gets a statement index.
const adhocIndexMinProbes = 16

// adhocIndexMinRows is the table size below which a scan stays cheaper.
const adhocIndexMinRows = 256

// adhocIndexesOff disables statement indexes (tests compare with it set).
var adhocIndexesOff bool

type adhocIndex struct {
	colIdx int
	fold   bool
	keys   map[string][]string // inValueKeys of the value -> row keys
	synced int                 // the transaction's pendingWrites[:synced] are indexed
	// The transaction the index was built in (nil: a read-only call), its
	// ID and undo log length: another transaction (a statement that
	// commits as it goes, e.g. a trigger body outside a transaction), or a
	// write applied to a tree directly (it records undo), makes the index
	// stale.
	ts    *catalogTxnState
	txnID uint64
	undo  int
}

type adhocProbe struct {
	probes int
	idx    *adhocIndex
	drops  int // indexes dropped as stale; past adhocIndexMaxDrops the column is scanned
}

// adhocIndexMaxDrops bounds the rebuilds of one column's index in a call.
const adhocIndexMaxDrops = 4

// current reports whether the index still describes what ts sees.
func (idx *adhocIndex) current(ts *catalogTxnState) bool {
	if ts != idx.ts {
		return false
	}
	return ts == nil || (ts.txnID == idx.txnID && len(ts.undoLog) == idx.undo && len(ts.pendingWrites) >= idx.synced)
}

// adhocIndexKeys returns the candidate row keys for where from a statement
// index, building one once the column has been probed often enough; ok is
// false when where has no `col = constant` the index can serve.
func (c *Catalog) adhocIndexKeys(tableName string, where query.Expression, args []interface{}) ([]string, bool) {
	if adhocIndexesOff {
		return nil, false
	}
	v, bound := c.subqueryCaches.Load(goroutineID())
	if !bound || where == nil {
		return nil, false
	}
	cache := v.(*subqueryCache)
	ts := c.getCurrentTxn()
	if ts != nil && !(c.enableBufferedWrites && ts.txnActive && ts.managerTxn != nil) {
		// Not buffering (isBufferedMode): writes go to the trees directly,
		// e.g. a trigger body's state outside a transaction.
		ts = nil
	}
	if ts == nil && !cache.readOnly {
		return nil, false
	}
	table := c.tables[tableName]
	if table == nil || table.Partition != nil {
		return nil, false
	}
	colIdx, val := -1, interface{}(nil)
	for _, conj := range andConjuncts(where) {
		if colIdx, val = c.adhocEquality(table, conj, args); colIdx >= 0 {
			break
		}
	}
	if colIdx < 0 {
		return nil, false
	}
	tree := c.tableTreeForRead(tableName, c.tableTrees[tableName])
	if tree == nil {
		return nil, false
	}

	probeKey := tableName + "\x00" + table.Columns[colIdx].Name
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.adhoc == nil {
		cache.adhoc = map[string]*adhocProbe{}
	}
	p := cache.adhoc[probeKey]
	if p == nil {
		p = &adhocProbe{}
		cache.adhoc[probeKey] = p
	}
	p.probes++
	if p.idx != nil && !p.idx.current(ts) {
		p.idx = nil // writes truncated (ROLLBACK TO SAVEPOINT), committed or applied directly
		p.drops++
	}
	if p.drops > adhocIndexMaxDrops {
		return nil, false
	}
	if p.idx == nil && (p.probes < adhocIndexMinProbes || tree.Size() < adhocIndexMinRows) {
		return nil, false
	}
	if p.idx == nil {
		idx, err := c.buildAdhocIndex(table, tree, colIdx, ts)
		if err != nil {
			return nil, false
		}
		p.idx = idx
		c.adhocIndexesBuilt.Add(1)
	}
	idx := p.idx
	if ts != nil {
		for ; idx.synced < len(ts.pendingWrites); idx.synced++ {
			if pw := ts.pendingWrites[idx.synced]; pw.TreeName == tableName {
				if err := idx.add(pw.Key, pw.Value, len(table.Columns)); err != nil {
					p.idx = nil // let the scan report it
					return nil, false
				}
			}
		}
	}
	if val == nil {
		return []string{}, true // col = NULL matches nothing
	}
	if idx.fold {
		val = foldValue(val)
	}
	var keys []string
	for _, k := range inValueKeys(val) {
		keys = append(keys, idx.keys[k]...)
	}
	return sortedUniqueKeys(keys), true
}

// adhocEquality recognizes col = <constant> on a column of table that no
// index serves, returning the column's position and the constant (-1 when
// e is not such a comparison).
func (c *Catalog) adhocEquality(table *TableDef, e query.Expression, args []interface{}) (int, interface{}) {
	b, ok := e.(*query.BinaryExpr)
	if !ok || b.Operator != query.TokenEq {
		return -1, nil
	}
	for _, pair := range [2][2]query.Expression{{b.Left, b.Right}, {b.Right, b.Left}} {
		id, ok := pair[0].(*query.Identifier)
		if !ok {
			continue
		}
		switch lit := pair[1].(type) {
		case *query.NumberLiteral, *query.BooleanLiteral, *query.PlaceholderExpr, *query.NullLiteral:
		case *query.StringLiteral:
			if lit.Hex {
				continue
			}
		default:
			continue
		}
		colIdx := table.GetColumnIndex(id.Name)
		if colIdx < 0 || c.indexForColumn(table.Name, table.Columns[colIdx].Name) != "" {
			continue
		}
		return colIdx, c.extractLiteralValue(pair[1], args)
	}
	return -1, nil
}

// buildAdhocIndex indexes column colIdx of every row the transaction sees:
// its pending rows, then the tree's other rows.
func (c *Catalog) buildAdhocIndex(table *TableDef, tree interface {
	Size() int
}, colIdx int, ts *catalogTxnState) (*adhocIndex, error) {
	idx := &adhocIndex{
		colIdx: colIdx,
		fold:   columnFolds(&table.Columns[colIdx]),
		keys:   make(map[string][]string, tree.Size()),
		ts:     ts,
	}
	if ts != nil {
		idx.txnID, idx.undo = ts.txnID, len(ts.undoLog)
	}
	numCols := len(table.Columns)
	var pending map[string]PendingWrite
	if ts != nil {
		pending = ts.getPendingWriteMap()[table.Name]
		for k, pw := range pending {
			if err := idx.add(k, pw.Value, numCols); err != nil {
				return nil, err
			}
		}
		idx.synced = len(ts.pendingWrites)
	}
	it, err := scanUnordered(c.tableTreeForRead(table.Name, c.tableTrees[table.Name]))
	if err != nil {
		return nil, err
	}
	defer it.Close()
	for it.HasNext() {
		k, value, err := it.NextString()
		if err != nil {
			return nil, err
		}
		if _, overridden := pending[k]; overridden {
			continue
		}
		if err := idx.add(strings.Clone(k), value, numCols); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

// add indexes the row stored under key (nothing for a tombstone or a NULL
// value, which no equality matches). A row that does not decode fails the
// index: leaving it out would hide it from the lookup.
func (idx *adhocIndex) add(key string, value []byte, numCols int) error {
	if value == nil {
		return nil
	}
	row, live, err := decodeLiveRow(value, numCols)
	if err != nil {
		return err
	}
	if !live || idx.colIdx >= len(row) || row[idx.colIdx] == nil {
		return nil
	}
	v := row[idx.colIdx]
	if idx.fold {
		v = foldValue(v)
	}
	for _, k := range inValueKeys(v) {
		idx.keys[k] = append(idx.keys[k], key)
	}
	return nil
}
