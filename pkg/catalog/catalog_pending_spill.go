package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Spilling a large transaction's buffered writes (docs/PAGED_STORAGE_PLAN.md,
// phase 6). A transaction keeps its writes until COMMIT, so a LOAD DATA or
// INSERT ... SELECT of millions of rows held all of them in memory and
// MaxTransactionWriteBytes refused it. Once the writes held in memory pass
// pendingSpillBytes, they move into private paged trees of the database's
// buffer pool (btree.NewPrivateBTree: registered, so a crash leaves them to
// be freed on open; never replicated), and the memory slice starts empty
// again:
//
//   - log: position -> the write and the position of the key's previous
//     write (a truncation into the spilled positions restores the index
//     from it);
//   - index: tree \x00 key -> position of the key's last spilled write and
//     the write itself (encoded as in the log), so reading the keys in
//     order (COMMIT, the per-tree maps) is one sequential scan;
//   - ovl: the index overlay of the spilled writes (catalog_pending_index.go):
//     's' index \x00 key -> last op (put + value, or delete). A put's value
//     is its row key, so the rows put under a value are the puts of the
//     keys it starts (a prefix scan, spilledIndexRows).
//
// Each spill writes its batch sorted by key, so a small buffer pool sees
// consecutive puts land on the same pages.
//
// Positions stay global: the spilled writes are positions 0..n-1 and the
// memory slice holds n and later, so statement marks and savepoints keep
// working, and the accessors (pendingLen, pendingAt, pendingFrom, the
// per-tree maps) read both. COMMIT applies a spilled transaction in key
// order a chunk at a time (commitSpilled).

// pendingSpillBytes is the size of the writes a transaction holds in
// memory before it spills them; 0 never spills. COBALTDB_SPILL_BYTES sets
// it (tests run whole suites spilling at every write with 1).
var pendingSpillBytes atomic.Int64

func init() {
	pendingSpillBytes.Store(64 << 20)
	if v := os.Getenv("COBALTDB_SPILL_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			pendingSpillBytes.Store(n)
		}
	}
}

// spills counts the spills of every transaction (SpillCount).
var spills atomic.Int64

// SpillCount is the number of times transactions spilled their buffered
// writes to disk.
func SpillCount() int64 { return spills.Load() }

// SetPendingSpillBytes sets pendingSpillBytes and returns a function
// restoring it (tests).
func SetPendingSpillBytes(n int64) func() {
	old := pendingSpillBytes.Swap(n)
	return func() { pendingSpillBytes.Store(old) }
}

// spillPoolPages is the buffer pool size of a spill in a scratch file
// (16 MiB).
const spillPoolPages = 4096

// spillFiles numbers the scratch files of this process.
var spillFiles atomic.Int64

// pendingSpill holds a transaction's buffered writes at positions below n.
type pendingSpill struct {
	log, index, ovl *btree.BTree
	// file and pool: the scratch file the trees live in (a disk
	// database, SetScratchPrefix), dropped whole at the end; nil when they
	// live in the database's own pool.
	file    *storage.ScratchFile
	pool    *storage.BufferPool
	n       int             // positions 0..n-1 are spilled
	bytes   int64           // pendingWriteSize of the spilled writes
	keys    map[string]int  // tree -> keys in index
	indexes map[string]int  // index name -> spilled index updates
	trees   map[string]bool // trees with spilled writes
	filter  *spillFilter    // the index's keys (catalog_spill_filter.go)
	failed  error           // a tree operation failed: the transaction cannot commit
}

var errSpillKeyTooLong = errors.New("spilled key too long")

func spillPosKey(pos int) []byte {
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], uint64(pos)) // #nosec G115 -- positions are non-negative
	return k[:]
}

func spillPos(v []byte) int {
	if len(v) < 8 {
		return -1
	}
	return int(binary.BigEndian.Uint64(v[:8])) // #nosec G115 -- written by spillPosKey
}

// spillIndexValue is an index entry: the position and the encoded write.
// spillPutChunk is the number of writes spillPending encodes and writes
// to a spill tree at a time.
var spillPutChunk = 4096

func spillIndexValue(pos int, enc []byte) []byte {
	v := make([]byte, 8, 8+len(enc))
	binary.BigEndian.PutUint64(v, uint64(pos)) // #nosec G115 -- positions are non-negative
	return append(v, enc...)
}

func spillIndexKey(tree, key string) []byte {
	b := make([]byte, 0, len(tree)+1+len(key))
	b = append(b, tree...)
	b = append(b, 0)
	return append(b, key...)
}

func spillStateKey(index, key string) []byte {
	b := make([]byte, 0, 2+len(index)+len(key))
	b = append(b, 's')
	b = append(b, index...)
	b = append(b, 0)
	return append(b, key...)
}

func appendSpillBytes(b, v []byte) []byte {
	if v == nil {
		return append(b, 0)
	}
	b = append(b, 1)
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

func appendSpillString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// encodeSpilledWrite encodes pw with the position of its key's previous
// write (-1: none).
func encodeSpilledWrite(pw PendingWrite, prev int) []byte {
	n := 32 + len(pw.TreeName) + len(pw.Key) + len(pw.Value)
	for _, u := range pw.IndexUpdates {
		n += 16 + len(u.IndexName) + len(u.Key) + len(u.Value)
	}
	b := make([]byte, 0, n)
	b = appendSpillString(b, pw.TreeName)
	b = appendSpillString(b, pw.Key)
	b = appendSpillBytes(b, pw.Value)
	var flags byte
	if pw.readAbsent {
		flags |= 1
	}
	if pw.hasRead {
		flags |= 2
	}
	b = append(b, flags)
	if pw.hasRead {
		b = binary.LittleEndian.AppendUint64(b, pw.read.sum)
		b = binary.AppendUvarint(b, uint64(pw.read.n)) // #nosec G115 -- a length
	}
	b = binary.AppendVarint(b, int64(prev))
	b = binary.AppendUvarint(b, uint64(len(pw.IndexUpdates)))
	for _, u := range pw.IndexUpdates {
		b = appendSpillString(b, u.IndexName)
		b = appendSpillString(b, u.Key)
		b = appendSpillBytes(b, u.Value)
		var f byte
		if u.IsDelete {
			f |= 1
		}
		if u.Unique {
			f |= 2
		}
		b = append(b, f)
	}
	return b
}

type spillReader struct {
	b   []byte
	err error
}

func (r *spillReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errors.New("corrupt spilled write")
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *spillReader) varint() int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.err = errors.New("corrupt spilled write")
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *spillReader) byte1() byte {
	if r.err != nil || len(r.b) == 0 {
		r.err = errors.New("corrupt spilled write")
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

func (r *spillReader) uint64LE() uint64 {
	if r.err != nil || len(r.b) < 8 {
		r.err = errors.New("corrupt spilled write")
		return 0
	}
	v := binary.LittleEndian.Uint64(r.b)
	r.b = r.b[8:]
	return v
}

func (r *spillReader) str() string {
	n := r.uvarint()
	if r.err != nil || uint64(len(r.b)) < n {
		r.err = errors.New("corrupt spilled write")
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}

// bytes returns a view of the encoded write, capped at its length: the
// encoded bytes come from a Get (a copy) or a scan's value blocks, which
// are never reused (btree's valueArena), so the view stays valid.
func (r *spillReader) bytes() []byte {
	if r.byte1() == 0 || r.err != nil {
		return nil
	}
	n := r.uvarint()
	if r.err != nil || uint64(len(r.b)) < n {
		r.err = errors.New("corrupt spilled write")
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

// decodeSpilledWrite decodes a write encodeSpilledWrite encoded.
func decodeSpilledWrite(b []byte) (PendingWrite, int, error) {
	r := &spillReader{b: b}
	var pw PendingWrite
	pw.TreeName = r.str()
	pw.Key = r.str()
	pw.Value = r.bytes()
	flags := r.byte1()
	pw.readAbsent = flags&1 != 0
	if flags&2 != 0 {
		pw.hasRead = true
		pw.read = readSig{sum: r.uint64LE(), n: int32(r.uvarint()), present: true} // #nosec G115 -- a length
	}
	prev := int(r.varint())
	if n := r.uvarint(); n > 0 && r.err == nil {
		pw.IndexUpdates = make([]PendingIndexUpdate, 0, n)
		for i := uint64(0); i < n && r.err == nil; i++ {
			var u PendingIndexUpdate
			u.IndexName = r.str()
			u.Key = r.str()
			u.Value = r.bytes()
			f := r.byte1()
			u.IsDelete, u.Unique = f&1 != 0, f&2 != 0
			pw.IndexUpdates = append(pw.IndexUpdates, u)
		}
	}
	return pw, prev, r.err
}

// spilledN is the number of spilled positions.
func (ts *catalogTxnState) spilledN() int {
	if ts.spill == nil {
		return 0
	}
	return ts.spill.n
}

// memPendingBytes is the size of the writes held in memory.
func (ts *catalogTxnState) memPendingBytes() int64 {
	if ts.spill == nil {
		return ts.pendingBytes
	}
	return ts.pendingBytes - ts.spill.bytes
}

// SetScratchPrefix makes spilled transactions write scratch files named
// prefix<pid>-<n> (next to a disk database's file) instead of the
// database's own pool; "" keeps them in the pool (in-memory databases).
func (c *Catalog) SetScratchPrefix(prefix string) {
	c.scratchPrefix.Store(&prefix)
}

// canSpill reports whether the catalog can spill transactions.
func (c *Catalog) canSpill() bool {
	return c.pool != nil && btree.PagedTreesEnabled()
}

// maybeSpillPending spills ts's writes held in memory once they pass
// pendingSpillBytes.
func (c *Catalog) maybeSpillPending(ts *catalogTxnState) error {
	limit := pendingSpillBytes.Load()
	if limit <= 0 || ts.spillOff || ts.memPendingBytes() < limit || len(ts.pendingMem) == 0 || !c.canSpill() {
		return nil
	}
	err := c.spillPending(ts)
	if errors.Is(err, errSpillKeyTooLong) {
		ts.spillOff = true // keys too long to compose: keep this transaction in memory
		return nil
	}
	return err
}

// spillPending moves the writes held in memory into the spill trees.
func (c *Catalog) spillPending(ts *catalogTxnState) error {
	for _, pw := range ts.pendingMem {
		if len(pw.TreeName)+1+len(pw.Key) > btree.MaxKeyLength {
			return errSpillKeyTooLong
		}
		for _, u := range pw.IndexUpdates {
			if 2+len(u.IndexName)+binary.MaxVarintLen64+2*len(u.Key)+len(pw.Key) > btree.MaxKeyLength {
				return errSpillKeyTooLong
			}
		}
	}
	sp := ts.spill
	if sp == nil {
		sp = &pendingSpill{keys: map[string]int{}, indexes: map[string]int{}, trees: map[string]bool{}, filter: newSpillFilter()}
		pool := c.pool
		var err error
		if prefix := c.scratchPrefix.Load(); prefix != nil && *prefix != "" {
			name := fmt.Sprintf("%s%d-%d", *prefix, os.Getpid(), spillFiles.Add(1))
			if sp.file, err = storage.CreateScratchFile(name); err != nil {
				return fmt.Errorf("spill transaction writes: %w", err)
			}
			if sp.pool, err = storage.NewBufferPoolWithError(spillPoolPages, sp.file); err != nil {
				_ = sp.file.Close()
				return fmt.Errorf("spill transaction writes: %w", err)
			}
			pool = sp.pool
		}
		if sp.log, err = btree.NewPrivateBTree(pool); err == nil {
			if sp.index, err = btree.NewPrivateBTree(pool); err == nil {
				sp.ovl, err = btree.NewPrivateBTree(pool)
			}
		}
		if err != nil {
			sp.discard()
			return fmt.Errorf("spill transaction writes: %w", err)
		}
		ts.spill = sp
	}
	// Each key's previous write: the one before it in this batch, else
	// the spilled one (looked up in key order).
	type keyed struct {
		ik  string
		pos int
	}
	order := make([]keyed, len(ts.pendingMem))
	for i, pw := range ts.pendingMem {
		order[i] = keyed{string(spillIndexKey(pw.TreeName, pw.Key)), sp.n + i}
	}
	sort.Slice(order, func(a, b int) bool {
		if order[a].ik != order[b].ik {
			return order[a].ik < order[b].ik
		}
		return order[a].pos < order[b].pos
	})
	prev := make([]int, len(ts.pendingMem))
	var newKeys [][]byte
	for i, o := range order {
		if i > 0 && order[i-1].ik == o.ik {
			prev[o.pos-sp.n] = order[i-1].pos
			continue
		}
		prev[o.pos-sp.n] = -1
		ik := []byte(o.ik)
		if sp.filter.mayHold(ik) {
			if v, err := sp.index.Get(ik); err == nil {
				prev[o.pos-sp.n] = spillPos(v)
				continue
			}
		}
		newKeys = append(newKeys, ik)
		sp.keys[ts.pendingMem[o.pos-sp.n].TreeName]++
	}
	// The log in position order (append-only), then the index in key
	// order, each key's last write (sorted batches: the paged tree's
	// cursor writes runs of keys without descending), spillPutChunk
	// writes at a time: encoding every write at once held two more copies
	// of the bytes being spilled (the log's and the index's values).
	for start := 0; start < len(ts.pendingMem); start += spillPutChunk {
		end := min(start+spillPutChunk, len(ts.pendingMem))
		enc := make([][]byte, 0, end-start)
		posKeys := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			pw := ts.pendingMem[i]
			enc = append(enc, encodeSpilledWrite(pw, prev[i]))
			posKeys = append(posKeys, spillPosKey(sp.n+i))
			sp.trees[pw.TreeName] = true
			sp.bytes += pendingWriteSize(pw)
		}
		if err := sp.log.PutBatch(posKeys, enc); err != nil {
			return sp.fail(err)
		}
	}
	var ikeys, ivals [][]byte
	putIndex := func() error {
		if len(ikeys) == 0 {
			return nil
		}
		if err := sp.index.PutBatch(ikeys, ivals); err != nil {
			return sp.fail(err)
		}
		ikeys, ivals = nil, nil
		return nil
	}
	for i, o := range order {
		if i+1 < len(order) && order[i+1].ik == o.ik {
			continue
		}
		j := o.pos - sp.n
		ikeys = append(ikeys, []byte(o.ik))
		ivals = append(ivals, spillIndexValue(o.pos, encodeSpilledWrite(ts.pendingMem[j], prev[j])))
		if len(ikeys) == spillPutChunk {
			if err := putIndex(); err != nil {
				return err
			}
		}
	}
	if err := putIndex(); err != nil {
		return err
	}
	if err := sp.putIndexOps(ts.pendingMem); err != nil {
		return err
	}
	sp.filter.addPart(newKeys)
	sp.n += len(ts.pendingMem)
	spills.Add(1)
	ts.pendingMem = nil
	ts.pendingWriteMap = nil
	ts.resetPendingIndexOverlay()
	return nil
}

// fail records a tree error: the spill trees no longer hold what the
// transaction wrote, so it cannot commit (appendPendingWriteTs and
// commitSpilled return it).
func (sp *pendingSpill) fail(err error) error {
	sp.note(err)
	return sp.failed
}

// note is fail for callers that report the error later (sp.failed).
func (sp *pendingSpill) note(err error) {
	if sp.failed == nil {
		sp.failed = fmt.Errorf("spill transaction writes: %w", err)
	}
}

// putIndexOps records the index updates of writes (in position order) in
// the overlay, sorted by key, each key's last op.
func (sp *pendingSpill) putIndexOps(writes []PendingWrite) error {
	type op struct {
		key   string
		seq   int
		state []byte
	}
	var ops []op
	for _, pw := range writes {
		for _, u := range pw.IndexUpdates {
			sp.indexes[u.IndexName]++
			state := []byte{0}
			if !u.IsDelete {
				state = append([]byte{1}, u.Value...)
			}
			ops = append(ops, op{string(spillStateKey(u.IndexName, u.Key)), len(ops), state})
		}
	}
	sort.Slice(ops, func(a, b int) bool {
		if ops[a].key != ops[b].key {
			return ops[a].key < ops[b].key
		}
		return ops[a].seq < ops[b].seq
	})
	keys := make([][]byte, 0, len(ops))
	vals := make([][]byte, 0, len(ops))
	for i, o := range ops {
		if i+1 < len(ops) && ops[i+1].key == o.key {
			continue // a later op on the key wins
		}
		keys = append(keys, []byte(o.key))
		vals = append(vals, o.state)
	}
	if err := sp.ovl.PutBatch(keys, vals); err != nil {
		return sp.fail(err)
	}
	return nil
}

// discard frees the spill trees: drops the scratch file, or frees their
// pages in the database's pool.
func (sp *pendingSpill) discard() {
	if sp.file != nil {
		if sp.pool != nil {
			sp.pool.DiscardAll()
		}
		_ = sp.file.Close()
		sp.file, sp.pool = nil, nil
	} else {
		for _, t := range []*btree.BTree{sp.log, sp.index, sp.ovl} {
			if t != nil {
				_ = btree.DiscardTree(t)
			}
		}
	}
	sp.log, sp.index, sp.ovl = nil, nil, nil
}

// dropSpill frees ts's spill trees (the transaction ended or every write
// was rolled back).
func (ts *catalogTxnState) dropSpill() {
	if ts.spill == nil {
		return
	}
	ts.spill.discard()
	ts.spill = nil
}

// spilledAt reads the spilled write at position pos.
func (ts *catalogTxnState) spilledAt(pos int) PendingWrite {
	v, err := ts.spill.log.Get(spillPosKey(pos))
	if err != nil {
		ts.spill.note(err)
		return PendingWrite{}
	}
	pw, _, err := decodeSpilledWrite(v)
	if err != nil {
		ts.spill.note(err)
	}
	return pw
}

// eachSpilled yields the spilled writes from position from on, in order.
func (ts *catalogTxnState) eachSpilled(from int, yield func(int, PendingWrite) bool) bool {
	sp := ts.spill
	it, err := sp.log.Scan(spillPosKey(from), nil)
	if err != nil {
		sp.note(err)
		return false
	}
	defer it.Close()
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			sp.note(err)
			return false
		}
		pos := spillPos(k)
		if pos < from || pos >= sp.n {
			continue
		}
		pw, _, err := decodeSpilledWrite(v)
		if err != nil {
			sp.note(err)
			return false
		}
		if !yield(pos, pw) {
			return false
		}
	}
	return true
}

// spilledWrite returns tree's key's last spilled write.
func (sp *pendingSpill) spilledWrite(tree, key string) (PendingWrite, bool) {
	ik := spillIndexKey(tree, key)
	if !sp.filter.mayHold(ik) {
		return PendingWrite{}, false
	}
	v, err := sp.index.Get(ik)
	if err != nil || len(v) < 8 {
		return PendingWrite{}, false
	}
	pw, _, err := decodeSpilledWrite(v[8:])
	if err != nil {
		sp.note(err)
		return PendingWrite{}, false
	}
	return pw, true
}

// hasSpilled reports whether tree's key has a spilled write.
func (sp *pendingSpill) hasSpilled(tree, key string) bool {
	ik := spillIndexKey(tree, key)
	if !sp.filter.mayHold(ik) {
		return false
	}
	_, err := sp.index.Get(ik)
	return err == nil
}

// eachSpilledKey yields tree's spilled keys in key order with each one's
// last write (decoded only when want is set).
func (sp *pendingSpill) eachSpilledKey(tree string, want bool, yield func(key string, pw PendingWrite) bool) {
	prefix := spillIndexKey(tree, "")
	it, err := sp.index.Scan(prefix, nil)
	if err != nil {
		sp.note(err)
		return
	}
	defer it.Close()
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			sp.note(err)
			return
		}
		if len(k) < len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			return
		}
		var pw PendingWrite
		if want && len(v) >= 8 {
			if pw, _, err = decodeSpilledWrite(v[8:]); err != nil {
				sp.note(err)
				return
			}
		}
		if !yield(string(k[len(prefix):]), pw) {
			return
		}
	}
}

// eachSpilledKeyRange is eachSpilledKey for keys k with start <= k <= end
// (nil: open).
func (sp *pendingSpill) eachSpilledKeyRange(tree string, start, end []byte, yield func(key string) bool) {
	prefix := spillIndexKey(tree, "")
	from := append(append([]byte(nil), prefix...), start...)
	it, err := sp.index.Scan(from, nil)
	if err != nil {
		sp.note(err)
		return
	}
	defer it.Close()
	for it.HasNext() {
		k, _, err := it.Next()
		if err != nil {
			sp.note(err)
			return
		}
		if len(k) < len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			return
		}
		key := k[len(prefix):]
		if end != nil && string(key) > string(end) {
			return
		}
		if !yield(string(key)) {
			return
		}
	}
}

// spilledIndexState is the spilled writes' last op on an index key: 1 put
// (with the value), -1 delete, 0 none.
func (sp *pendingSpill) spilledIndexState(index, key string) (int, []byte) {
	if sp.indexes[index] == 0 {
		return 0, nil
	}
	v, err := sp.ovl.Get(spillStateKey(index, key))
	if err != nil || len(v) == 0 {
		return 0, nil
	}
	if v[0] == 0 {
		return -1, nil
	}
	return 1, append([]byte(nil), v[1:]...)
}

// spilledIndexRows returns the row keys the spilled writes put under
// valueKey in index: the puts of index keys equal to it or starting with
// it and a NUL (a put's value is its row key).
func (sp *pendingSpill) spilledIndexRows(index, valueKey string) []string {
	if sp.indexes[index] == 0 {
		return nil
	}
	var out []string
	sp.eachSpilledIndexOp(index, []byte(valueKey), nil, func(k string, put bool, val []byte) bool {
		if len(k) < len(valueKey) || k[:len(valueKey)] != valueKey {
			return false
		}
		if len(k) > len(valueKey) && k[len(valueKey)] != 0 {
			return true // a longer value
		}
		if put {
			out = append(out, string(val))
		}
		return true
	})
	return out
}

// eachSpilledIndexOp yields the last op of every index key the spilled
// writes touched in index, in key order (value nil for a delete).
func (sp *pendingSpill) eachSpilledIndexOp(index string, start, end []byte, yield func(key string, put bool, value []byte) bool) {
	if sp.indexes[index] == 0 {
		return
	}
	prefix := spillStateKey(index, "")
	from := append(append([]byte(nil), prefix...), start...)
	it, err := sp.ovl.Scan(from, nil)
	if err != nil {
		sp.note(err)
		return
	}
	defer it.Close()
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			sp.note(err)
			return
		}
		if len(k) < len(prefix) || string(k[:len(prefix)]) != string(prefix) {
			return
		}
		key := k[len(prefix):]
		if end != nil && string(key) > string(end) {
			return
		}
		put := len(v) > 0 && v[0] == 1
		var val []byte
		if put {
			val = append([]byte(nil), v[1:]...)
		}
		if !yield(string(key), put, val) {
			return
		}
	}
}

// truncateSpill drops the spilled writes at positions n and later: each
// dropped key goes back to its previous write (or leaves the index), and
// the index overlay is rebuilt from the writes that remain.
func (ts *catalogTxnState) truncateSpill(n int) {
	sp := ts.spill
	if n <= 0 {
		ts.dropSpill()
		return
	}
	if n >= sp.n {
		return
	}
	type dropped struct {
		pos int
		pw  PendingWrite
		prv int
	}
	var tail []dropped
	it, err := sp.log.Scan(spillPosKey(n), nil)
	if err != nil {
		sp.note(err)
		return
	}
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			sp.note(err)
			break
		}
		pw, prev, err := decodeSpilledWrite(v)
		if err != nil {
			sp.note(err)
			break
		}
		tail = append(tail, dropped{spillPos(k), pw, prev})
	}
	it.Close()
	for i := len(tail) - 1; i >= 0; i-- {
		d := tail[i]
		ik := spillIndexKey(d.pw.TreeName, d.pw.Key)
		if d.prv >= 0 && d.prv < n {
			enc, err := sp.log.Get(spillPosKey(d.prv))
			if err == nil {
				err = sp.index.Put(ik, spillIndexValue(d.prv, enc))
			}
			if err != nil {
				sp.note(err)
			}
		} else {
			if err := sp.index.Delete(ik); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
				sp.note(err)
			}
			sp.keys[d.pw.TreeName]--
		}
		if err := sp.log.Delete(spillPosKey(d.pos)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			sp.note(err)
		}
		sp.bytes -= pendingWriteSize(d.pw)
	}
	sp.n = n
	// Rebuild the overlay from the writes left (a truncation into the
	// spilled writes is rare: a large statement that failed or restarted).
	if err := btree.DiscardTree(sp.ovl); err != nil {
		sp.note(err)
	}
	ovl, err := btree.NewPrivateBTree(sp.log.Pool())
	if err != nil {
		sp.note(err)
		return
	}
	sp.ovl = ovl
	clear(sp.indexes)
	var batch []PendingWrite
	flush := func() bool {
		err := sp.putIndexOps(batch)
		batch = batch[:0]
		return err == nil
	}
	ts.eachSpilled(0, func(_ int, pw PendingWrite) bool {
		if len(pw.IndexUpdates) == 0 {
			return true
		}
		batch = append(batch, pw)
		return len(batch) < 4096 || flush()
	})
	flush()
}
