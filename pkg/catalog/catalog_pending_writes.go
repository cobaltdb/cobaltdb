package catalog

import (
	"bytes"
	"iter"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// pendingTreeWrites is one tree's latest buffered write per key, held as
// positions in the transaction's pendingWrites: the map used to hold a
// copy of each PendingWrite, ~200 bytes a row of a large transaction
// (a 500,000 row INSERT ... SELECT kept 97 MB in it). A position is valid
// while pendingWrites is only appended to; every truncation rebuilds the
// maps (rebuildPendingWriteMap). All methods accept a nil receiver (no
// writes to the tree).
type pendingTreeWrites struct {
	ts  *catalogTxnState
	pos map[string]int
}

// get returns the latest write of key.
func (p *pendingTreeWrites) get(key string) (PendingWrite, bool) {
	if p == nil {
		return PendingWrite{}, false
	}
	i, ok := p.pos[key]
	if !ok || !p.valid(i, key) {
		return PendingWrite{}, false
	}
	return p.ts.pendingMem[i], true
}

// valid reports whether position i still holds a write of key: a map taken
// before a truncation (statement or savepoint rollback, which rebuilds the
// maps) must not read another key's write in its place.
func (p *pendingTreeWrites) valid(i int, key string) bool {
	return i < len(p.ts.pendingMem) && p.ts.pendingMem[i].Key == key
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
	_, ok := p.pos[key]
	return ok
}

// size is the number of keys written.
func (p *pendingTreeWrites) size() int {
	if p == nil {
		return 0
	}
	return len(p.pos)
}

// all yields each key with its latest write (in no particular order).
func (p *pendingTreeWrites) all() iter.Seq2[string, PendingWrite] {
	return func(yield func(string, PendingWrite) bool) {
		if p == nil {
			return
		}
		for k, i := range p.pos {
			if !p.valid(i, k) {
				continue
			}
			if !yield(k, p.ts.pendingMem[i]) {
				return
			}
		}
	}
}

// keys yields each key written (in no particular order).
func (p *pendingTreeWrites) keys() iter.Seq[string] {
	return func(yield func(string) bool) {
		if p == nil {
			return
		}
		for k := range p.pos {
			if !yield(k) {
				return
			}
		}
	}
}

// notePendingWrite records pendingWrites[i] in the maps.
func (ts *catalogTxnState) notePendingWrite(i int) {
	pw := &ts.pendingMem[i]
	p := ts.pendingWriteMap[pw.TreeName]
	if p == nil {
		p = &pendingTreeWrites{ts: ts, pos: make(map[string]int)}
		ts.pendingWriteMap[pw.TreeName] = p
	}
	p.pos[pw.Key] = i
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

// validateAbsentReads fails COMMIT when a key one of the transaction's
// INSERTs read absent (readAbsent) holds a row now: a writer that takes no
// row lock inserted it meanwhile. Called with readValues' validation,
// under the same commit locks (the keys are written keys).
func validateAbsentReads(ts *catalogTxnState) error {
	for _, pw := range ts.pendingFrom(0) {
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
	return nil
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
	return len(ts.pendingMem)
}

// pendingAt returns the write at position i.
func (ts *catalogTxnState) pendingAt(i int) PendingWrite {
	return ts.pendingMem[i]
}

// pendingFrom yields the writes at positions from on, in order.
func (ts *catalogTxnState) pendingFrom(from int) iter.Seq2[int, PendingWrite] {
	return func(yield func(int, PendingWrite) bool) {
		for i := from; i < len(ts.pendingMem); i++ {
			if !yield(i, ts.pendingMem[i]) {
				return
			}
		}
	}
}

// truncatePending drops the writes at positions n and later, and
// rebuilds the maps and the index overlay.
func (ts *catalogTxnState) truncatePending(n int) {
	if n < 0 || n > len(ts.pendingMem) {
		return
	}
	ts.pendingMem = ts.pendingMem[:n]
	rebuildPendingWriteMap(ts)
}

// clearPending drops every buffered write (the transaction ended).
func (ts *catalogTxnState) clearPending() {
	ts.pendingMem = reuseTxnSlice(ts.pendingMem)
	ts.pendingWriteMap = nil
	ts.resetPendingIndexOverlay()
}

// appendPending adds pw at position pendingLen() and records it in the
// maps (built lazily: a one-write transaction makes none).
func (ts *catalogTxnState) appendPending(pw PendingWrite) {
	ts.pendingMem = append(ts.pendingMem, pw)
	if len(ts.pendingMem) > 1 {
		if ts.pendingWriteMap == nil {
			rebuildPendingWriteMap(ts)
		} else {
			ts.notePendingWrite(len(ts.pendingMem) - 1)
		}
	}
}

// rebuildPendingWriteMap rebuilds the map index from the buffered writes.
// Call this after rolling back or truncating pending writes.
func rebuildPendingWriteMap(ts *catalogTxnState) {
	ts.resetPendingIndexOverlay()
	ts.pendingBytes = 0
	for _, pw := range ts.pendingFrom(0) {
		ts.pendingBytes += pendingWriteSize(pw)
	}
	if ts.pendingLen() == 0 {
		ts.pendingWriteMap = nil
		ts.resetPendingIndexOverlay()
		return
	}
	ts.pendingWriteMap = make(map[string]*pendingTreeWrites, 4) // keyed by tree
	for i := range ts.pendingMem {
		ts.notePendingWrite(i)
	}
}
