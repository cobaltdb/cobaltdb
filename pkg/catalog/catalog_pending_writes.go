package catalog

import (
	"bytes"
	"iter"
	"slices"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// pendingTreeWrites is one tree's latest buffered write per key, held as
// positions among the transaction's buffered writes: the map used to hold
// a copy of each PendingWrite, ~200 bytes a row of a large transaction
// (a 500,000 row INSERT ... SELECT kept 97 MB in it). pos lists the
// writes held in memory; a spilled transaction's other keys are read from
// its spill index (catalog_pending_spill.go). A position is valid while
// the writes are only appended to; every truncation rebuilds the maps
// (rebuildPendingWriteMap). All methods accept a nil receiver (no writes
// to the tree).
type pendingTreeWrites struct {
	ts   *catalogTxnState
	tree string
	pos  map[string]int
}

// spilled reports whether the tree has spilled writes.
func (p *pendingTreeWrites) spilled() bool {
	return p.ts.spill != nil && p.ts.spill.trees[p.tree]
}

// get returns the latest write of key.
func (p *pendingTreeWrites) get(key string) (PendingWrite, bool) {
	if p == nil {
		return PendingWrite{}, false
	}
	if i, ok := p.pos[key]; ok && p.valid(i, key) {
		return p.ts.pendingMem[i-p.ts.spilledN()], true
	}
	if p.spilled() {
		return p.ts.spill.spilledWrite(p.tree, key)
	}
	return PendingWrite{}, false
}

// valid reports whether position i still holds a write of key in memory:
// a map taken before a truncation (statement or savepoint rollback, which
// rebuilds the maps) must not read another key's write in its place.
func (p *pendingTreeWrites) valid(i int, key string) bool {
	j := i - p.ts.spilledN()
	return j >= 0 && j < len(p.ts.pendingMem) && p.ts.pendingMem[j].Key == key
}

// at returns the latest write of key, the zero PendingWrite without one.
func (p *pendingTreeWrites) at(key string) PendingWrite {
	pw, _ := p.get(key)
	return pw
}

// has reports whether key has a write.
func (p *pendingTreeWrites) has(key string) bool {
	if p == nil {
		return false
	}
	if _, ok := p.pos[key]; ok {
		return true
	}
	if p.spilled() {
		return p.ts.spill.hasSpilled(p.tree, key)
	}
	return false
}

// size is the number of keys written; for a spilled tree an upper bound
// (a key written both before and after the spill counts twice). Callers
// use it for emptiness and sizing only.
func (p *pendingTreeWrites) size() int {
	if p == nil {
		return 0
	}
	n := len(p.pos)
	if p.spilled() {
		n += p.ts.spill.keys[p.tree]
	}
	return n
}

// all yields each key with its latest write: the spilled keys in key
// order (those not written again since), then the ones in memory in no
// particular order.
func (p *pendingTreeWrites) all() iter.Seq2[string, PendingWrite] {
	return func(yield func(string, PendingWrite) bool) {
		if p == nil {
			return
		}
		if p.spilled() {
			stopped := false
			p.ts.spill.eachSpilledKey(p.tree, true, func(k string, pw PendingWrite) bool {
				if _, mem := p.pos[k]; mem {
					return true
				}
				if !yield(k, pw) {
					stopped = true
					return false
				}
				return true
			})
			if stopped {
				return
			}
		}
		for k, i := range p.pos {
			if !p.valid(i, k) {
				continue
			}
			if !yield(k, p.ts.pendingMem[i-p.ts.spilledN()]) {
				return
			}
		}
	}
}

// keys yields each key written (spilled keys first, in key order).
func (p *pendingTreeWrites) keys() iter.Seq[string] {
	return func(yield func(string) bool) {
		if p == nil {
			return
		}
		if p.spilled() {
			stopped := false
			p.ts.spill.eachSpilledKey(p.tree, false, func(k string, _ PendingWrite) bool {
				if _, mem := p.pos[k]; mem {
					return true
				}
				if !yield(k) {
					stopped = true
					return false
				}
				return true
			})
			if stopped {
				return
			}
		}
		for k := range p.pos {
			if !yield(k) {
				return
			}
		}
	}
}

// treeWrites returns the map of tree, making an empty one.
func (ts *catalogTxnState) treeWrites(tree string) *pendingTreeWrites {
	p := ts.pendingWriteMap[tree]
	if p == nil {
		p = &pendingTreeWrites{ts: ts, tree: tree, pos: make(map[string]int)}
		ts.pendingWriteMap[tree] = p
	}
	return p
}

// notePendingWrite records the write at position i (held in memory) in
// the maps.
func (ts *catalogTxnState) notePendingWrite(i int) {
	pw := &ts.pendingMem[i-ts.spilledN()]
	ts.treeWrites(pw.TreeName).pos[pw.Key] = i
}

// absentReadOnWrite reports whether an INSERT's read of key, which it found
// absent in tree, can be noted on its pending write (readAbsent) instead
// of being recorded as a read (recordManagerReadTs): the key has neither a
// read nor a write of this transaction yet, so the write is the first
// thing the transaction knows about it. The tree is cached for COMMIT's
// validation, as recordManagerReadTs caches it.
func (ts *catalogTxnState) absentReadOnWrite(treeName, key string, tree btree.TreeStore) bool {
	if ts == nil || tree == nil {
		return false
	}
	if _, seen := ts.readValues[txn.WriteKey{TreeName: treeName, Key: key}]; seen {
		return false
	}
	if ts.getPendingWriteMap()[treeName].has(key) {
		return false
	}
	if ts.treeCache == nil {
		ts.treeCache = make(map[string]btree.TreeStore, 4)
	}
	if ts.treeCache[treeName] == nil {
		ts.treeCache[treeName] = tree
	}
	return true
}

// validateWriteReads fails COMMIT when a read one of the transaction's
// writes carries no longer holds: a key its INSERT read absent
// (readAbsent) holds a row now, or the row its UPDATE or DELETE read
// (read) changed; a writer that takes no row lock wrote it meanwhile.
// Called with readValues' validation, under the same commit locks (the
// keys are written keys). Every write is read, superseded ones too (a
// later write of a key carries no read); row reads are checked a batch
// at a time in key order (validateSortedReads).
func validateWriteReads(ts *catalogTxnState) error {
	const batchSize = 4096
	var batch []keyedRead
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		slices.SortFunc(batch, func(a, b keyedRead) int {
			if c := strings.Compare(a.wk.TreeName, b.wk.TreeName); c != 0 {
				return c
			}
			return strings.Compare(a.wk.Key, b.wk.Key)
		})
		err := validateSortedReads(ts, batch)
		batch = batch[:0]
		return err
	}
	for _, pw := range ts.pendingFrom(0) {
		if pw.hasRead {
			if batch == nil {
				batch = make([]keyedRead, 0, batchSize)
			}
			batch = append(batch, keyedRead{txn.WriteKey{TreeName: pw.TreeName, Key: pw.Key}, pw.read})
			if len(batch) == batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if !pw.readAbsent {
			continue
		}
		tree := ts.treeCache[pw.TreeName]
		if tree == nil {
			continue
		}
		current, err := readCommitValidationValue(tree, pw.TreeName, pw.Key)
		if err != nil {
			return err
		}
		if !bytes.Equal(current, nil) {
			return readConflictError(pw.TreeName)
		}
	}
	return flush()
}

// WriteCount and EachWrite give COMMIT the transaction's writes, each
// key's last value, as the transaction manager's write source
// (txn.WriteSource, set before CommitDeferred): the manager used to keep
// its own copy of every write.
func (ts *catalogTxnState) WriteCount() int {
	n := 0
	for _, p := range ts.getPendingWriteMap() {
		n += p.size()
	}
	return n
}

// EachWrite calls fn with each written key's last value until it returns
// false.
func (ts *catalogTxnState) EachWrite(fn func(treeName, key string, value []byte) bool) {
	for tree, p := range ts.getPendingWriteMap() {
		for k, pw := range p.all() {
			if !fn(tree, k, pw.Value) {
				return
			}
		}
	}
}

// The transaction's buffered writes, in order. Positions 0..pendingLen()-1
// name them: statement marks and savepoints keep positions, and a
// truncation drops the writes from a position on. Code reads them only
// through these methods (pendingLen, pendingAt, pendingFrom,
// truncatePending, clearPending, appendPending), so they can live outside
// the pendingMem slice.

// pendingLen is the number of buffered writes.
func (ts *catalogTxnState) pendingLen() int {
	return ts.spilledN() + len(ts.pendingMem)
}

// pendingAt returns the write at position i.
func (ts *catalogTxnState) pendingAt(i int) PendingWrite {
	if n := ts.spilledN(); i < n {
		return ts.spilledAt(i)
	} else {
		return ts.pendingMem[i-n]
	}
}

// pendingFrom yields the writes at positions from on, in order.
func (ts *catalogTxnState) pendingFrom(from int) iter.Seq2[int, PendingWrite] {
	return func(yield func(int, PendingWrite) bool) {
		n := ts.spilledN()
		if from < n {
			if !ts.eachSpilled(from, yield) {
				return
			}
			from = n
		}
		for i := from - n; i < len(ts.pendingMem); i++ {
			if !yield(n+i, ts.pendingMem[i]) {
				return
			}
		}
	}
}

// truncatePending drops the writes at positions n and later, and
// rebuilds the maps and the index overlay.
func (ts *catalogTxnState) truncatePending(n int) {
	if n < 0 || n > ts.pendingLen() {
		return
	}
	if s := ts.spilledN(); n >= s {
		ts.pendingMem = ts.pendingMem[:n-s]
	} else {
		ts.pendingMem = ts.pendingMem[:0]
		ts.truncateSpill(n)
	}
	rebuildPendingWriteMap(ts)
}

// clearPending drops every buffered write (the transaction ended).
func (ts *catalogTxnState) clearPending() {
	ts.pendingMem = reuseTxnSlice(ts.pendingMem)
	ts.pendingWriteMap = nil
	ts.resetPendingIndexOverlay()
	ts.dropSpill()
	ts.spillOff = false
}

// appendPending adds pw at position pendingLen() and records it in the
// maps (built lazily: a one-write transaction makes none).
func (ts *catalogTxnState) appendPending(pw PendingWrite) {
	ts.pendingMem = append(ts.pendingMem, pw)
	if ts.pendingLen() > 1 {
		if ts.pendingWriteMap == nil {
			rebuildPendingWriteMap(ts)
		} else {
			ts.notePendingWrite(ts.pendingLen() - 1)
		}
	}
}

// rebuildPendingWriteMap rebuilds the map index from the buffered writes.
// Call this after rolling back or truncating pending writes.
func rebuildPendingWriteMap(ts *catalogTxnState) {
	ts.resetPendingIndexOverlay()
	ts.pendingBytes = 0
	if ts.spill != nil {
		ts.pendingBytes = ts.spill.bytes
	}
	for _, pw := range ts.pendingMem {
		ts.pendingBytes += pendingWriteSize(pw)
	}
	if ts.pendingLen() == 0 {
		ts.pendingWriteMap = nil
		return
	}
	ts.pendingWriteMap = make(map[string]*pendingTreeWrites, 4) // keyed by tree
	n := ts.spilledN()
	for i := range ts.pendingMem {
		ts.notePendingWrite(n + i)
	}
	if ts.spill != nil {
		for tree := range ts.spill.trees {
			if ts.spill.keys[tree] > 0 {
				ts.treeWrites(tree)
			}
		}
	}
}

// writtenTreeNames lists the trees the buffered writes write.
func (ts *catalogTxnState) writtenTreeNames() []string {
	m := ts.getPendingWriteMap()
	out := make([]string, 0, len(m))
	for tree := range m {
		out = append(out, tree)
	}
	return out
}

// eachLatestWrite calls fn with every written key's last write, tree by
// tree, until fn returns false.
func (ts *catalogTxnState) eachLatestWrite(fn func(pw PendingWrite) bool) {
	for _, p := range ts.getPendingWriteMap() {
		for _, pw := range p.all() {
			if !fn(pw) {
				return
			}
		}
	}
}

// DROP TEMPORARY TABLE survives rollback. Remove the current session's
// references before a new table can reuse the same table and index names.
// The caller holds c.mu and still has the dropped table's definitions.
func (c *Catalog) discardTemporaryWritesLocked(table *TableDef, indexes map[string]*IndexDef) error {
	ts := c.getCurrentTxn()
	if ts == nil {
		return nil
	}
	trees := table.getPartitionTreeNames()
	for _, tree := range trees {
		if ts.getPendingWriteMap()[tree] != nil {
			if err := c.rewriteTemporaryWrites(ts, table.Name, ""); err != nil {
				return err
			}
			break
		}
	}
	for _, tree := range trees {
		delete(ts.treeCache, tree)
	}
	for name := range indexes {
		delete(ts.treeCache, indexCacheKey(name))
	}
	// Read validation and the published list of written trees can survive
	// a savepoint rollback even when the last write was truncated.
	kept := ts.readOrder[:0]
	sp := 0
	for i, wk := range ts.readOrder {
		for sp < len(ts.savepoints) && ts.savepoints[sp].readPos <= i {
			ts.savepoints[sp].readPos = len(kept)
			sp++
		}
		if logicalTreeName(wk.TreeName) == table.Name {
			delete(ts.readValues, wk)
		} else {
			kept = append(kept, wk)
		}
	}
	for ; sp < len(ts.savepoints); sp++ {
		ts.savepoints[sp].readPos = len(kept)
	}
	clear(ts.readOrder[len(kept):])
	ts.readOrder = kept
	if written := ts.writtenTrees.Load(); written != nil {
		remaining := slices.DeleteFunc(slices.Clone(*written), func(tree string) bool { return logicalTreeName(tree) == table.Name })
		ts.writtenTrees.Store(&remaining)
	}
	return nil
}

// renameTemporaryWritesLocked runs before the table changes name, including
// on savepoint rollback. Index trees keep their own names. Partition trees
// keep the suffix after the table name.
func (c *Catalog) renameTemporaryWritesLocked(table *TableDef, to string) error {
	if !table.Temporary {
		return nil
	}
	ts := c.getCurrentTxn()
	if ts == nil {
		return nil
	}
	from := table.Name
	trees := table.getPartitionTreeNames()
	for _, tree := range trees {
		if ts.getPendingWriteMap()[tree] != nil {
			if err := c.rewriteTemporaryWrites(ts, from, to); err != nil {
				return err
			}
			break
		}
	}
	for _, tree := range trees {
		if cached, ok := ts.treeCache[tree]; ok {
			delete(ts.treeCache, tree)
			ts.treeCache[to+tree[len(from):]] = cached
		}
	}
	for i, key := range ts.readOrder {
		if logicalTreeName(key.TreeName) != from {
			continue
		}
		sig := ts.readValues[key]
		delete(ts.readValues, key)
		key.TreeName = to + key.TreeName[len(from):]
		ts.readOrder[i] = key
		ts.readValues[key] = sig
	}
	if written := ts.writtenTrees.Load(); written != nil {
		moved := slices.Clone(*written)
		for i, tree := range moved {
			if logicalTreeName(tree) == from {
				moved[i] = to + tree[len(from):]
			}
		}
		ts.writtenTrees.Store(&moved)
	}
	return nil
}

// Rebuild the ordered log before publishing any change. An empty target
// drops the table's writes. Otherwise the new name keeps their positions. An error reading
// the old spill or writing its replacement must leave the original intact.
// Savepoints are in log order, including ones at the same position.
func (c *Catalog) rewriteTemporaryWrites(ts *catalogTxnState, name, to string) error {
	var next catalogTxnState
	defer next.dropSpill()
	points := slices.Clone(ts.savepoints)
	sp := 0
	spilled := ts.spilledN()
	for i, pw := range ts.pendingFrom(0) {
		for sp < len(points) && points[sp].pendingWritePos <= i {
			points[sp].pendingWritePos = next.pendingLen()
			sp++
		}
		match := logicalTreeName(pw.TreeName) == name
		if !match || to != "" {
			if match {
				pw.TreeName = to + pw.TreeName[len(name):]
			}
			next.pendingMem = append(next.pendingMem, pw)
			next.pendingBytes += pendingWriteSize(pw)
		}
		// Copy the spilled prefix in bounded batches and flush its last
		// partial batch before the in-memory tail (which may have long keys).
		if i < spilled && len(next.pendingMem) > 0 && (i+1 == spilled || next.memPendingBytes() >= 1<<20) {
			if err := c.spillPending(&next); err != nil {
				return err
			}
		}
	}
	if ts.spill != nil && ts.spill.failed != nil {
		return ts.spill.failed
	}
	for ; sp < len(points); sp++ {
		points[sp].pendingWritePos = next.pendingLen()
	}
	ts.dropSpill()
	ts.spill, next.spill = next.spill, nil
	ts.pendingMem = next.pendingMem
	ts.savepoints = points
	rebuildPendingWriteMap(ts)
	if ts.pendingLen() == 0 {
		ts.hasWriteSchemaSeq = false
	}
	return nil
}
