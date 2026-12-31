package catalog

import (
	"bytes"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// An index rebuild (MODIFY, ADD/DROP PRIMARY KEY, REINDEX, their undo)
// computes every entry of the index from the table's rows and merges them
// with the index tree (replaceTreeFrom). The entries used to be held in
// one slice and sorted there: about 100 bytes an entry, 100 MB of live
// heap per index for 1M rows, more than the table itself. They are now
// held in memory up to indexEntryMemBytes and, past it, in a private
// paged tree in a scratch file (indexEntries.spill), which keeps them in
// key order; the merge reads them back in that order a batch at a time.
// A database without scratch files (an in-memory one) keeps them in
// memory.

// indexEntryMemBytes is how many bytes of entries a rebuild holds in
// memory before it moves them to a scratch tree;
// COBALTDB_INDEX_ENTRY_BYTES sets it (1 spills at the first entry) and 0
// never spills.
var indexEntryMemBytes atomic.Int64

func init() {
	indexEntryMemBytes.Store(32 << 20)
	if v := os.Getenv("COBALTDB_INDEX_ENTRY_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			indexEntryMemBytes.Store(n)
		}
	}
}

// SetIndexEntryMemBytes sets indexEntryMemBytes and returns a function
// restoring it (tests).
func SetIndexEntryMemBytes(n int64) func() {
	old := indexEntryMemBytes.Swap(n)
	return func() { indexEntryMemBytes.Store(old) }
}

var indexEntrySpills atomic.Int64

// IndexEntrySpillCount is the number of index rebuilds whose entries went
// to a scratch tree.
func IndexEntrySpillCount() int64 { return indexEntrySpills.Load() }

// indexEntryOverhead is the bytes an entry holds besides its key and
// value (two slice headers and the slot of the slice holding them).
const indexEntryOverhead = 64

// indexEntries holds a rebuilt index's (key, row key) entries. Of equal
// keys the one added last is kept, as sequential Puts of them left it.
type indexEntries struct {
	mem      [][2][]byte
	memBytes int64
	n        int    // entries added
	prefix   string // scratch file prefix; "" keeps every entry in memory
	done     bool   // finish ran

	file             *storage.ScratchFile
	pool             *storage.BufferPool
	tree             *btree.BTree
	putKeys, putVals [][]byte
}

// newIndexEntries makes an empty set using the database's scratch files.
func (c *Catalog) newIndexEntries() *indexEntries {
	e := &indexEntries{}
	if p := c.scratchPrefix.Load(); p != nil {
		e.prefix = *p
	}
	return e
}

// memIndexEntries wraps entries already in memory.
func memIndexEntries(entries [][2][]byte) *indexEntries {
	return &indexEntries{mem: entries, n: len(entries)}
}

// add takes an entry; key and value become the set's.
func (e *indexEntries) add(key, val []byte) error {
	e.n++
	if e.tree != nil {
		e.putKeys = append(e.putKeys, key)
		e.putVals = append(e.putVals, val)
		if len(e.putKeys) == addColumnChunk {
			return e.flush()
		}
		return nil
	}
	e.mem = append(e.mem, [2][]byte{key, val})
	e.memBytes += int64(len(key) + len(val) + indexEntryOverhead)
	if limit := indexEntryMemBytes.Load(); e.prefix != "" && limit > 0 && e.memBytes > limit {
		return e.spill()
	}
	return nil
}

// spill moves the entries held in memory into a scratch tree, which takes
// every later one.
func (e *indexEntries) spill() error {
	name := fmt.Sprintf("%s%d-x%d", e.prefix, os.Getpid(), spillFiles.Add(1))
	f, err := storage.CreateScratchFile(name)
	if err != nil {
		return fmt.Errorf("index rebuild: %w", err)
	}
	e.file = f
	if e.pool, err = storage.NewBufferPoolWithError(spillPoolPages, f); err != nil {
		e.close()
		return fmt.Errorf("index rebuild: %w", err)
	}
	if e.tree, err = btree.NewPrivateBTree(e.pool); err != nil {
		e.close()
		return fmt.Errorf("index rebuild: %w", err)
	}
	indexEntrySpills.Add(1)
	for _, en := range e.mem {
		e.putKeys = append(e.putKeys, en[0])
		e.putVals = append(e.putVals, en[1])
		if len(e.putKeys) == addColumnChunk {
			if err := e.flush(); err != nil {
				return err
			}
		}
	}
	e.mem, e.memBytes = nil, 0
	return e.flush()
}

// flush writes the batch of entries waiting for the scratch tree, in key
// order, the last of equal keys kept.
func (e *indexEntries) flush() error {
	if len(e.putKeys) == 0 {
		return nil
	}
	batch := make([][2][]byte, len(e.putKeys))
	for i := range e.putKeys {
		batch[i] = [2][]byte{e.putKeys[i], e.putVals[i]}
	}
	batch = sortLastOfEqualKeys(batch)
	keys, vals := e.putKeys[:0], e.putVals[:0]
	for _, en := range batch {
		keys = append(keys, en[0])
		vals = append(vals, en[1])
	}
	if err := e.tree.PutBatch(keys, vals); err != nil {
		return fmt.Errorf("index rebuild: %w", err)
	}
	clear(e.putKeys)
	clear(e.putVals)
	e.putKeys, e.putVals = e.putKeys[:0], e.putVals[:0]
	return nil
}

// sortLastOfEqualKeys sorts entries by key and keeps the last of equal
// keys.
func sortLastOfEqualKeys(entries [][2][]byte) [][2][]byte {
	sort.SliceStable(entries, func(i, j int) bool { return bytes.Compare(entries[i][0], entries[j][0]) < 0 })
	uniq := entries[:0]
	for i, en := range entries {
		if i+1 < len(entries) && bytes.Equal(entries[i+1][0], en[0]) {
			continue
		}
		uniq = append(uniq, en)
	}
	return uniq
}

// finish ends the adds: the entries are in key order from here.
func (e *indexEntries) finish() error {
	if e.done {
		return nil
	}
	e.done = true
	if e.tree != nil {
		return e.flush()
	}
	e.mem = sortLastOfEqualKeys(e.mem)
	return nil
}

// distinct is the number of distinct keys (after finish).
func (e *indexEntries) distinct() int {
	if e.tree != nil {
		return e.tree.Size()
	}
	return len(e.mem)
}

// hasDuplicates reports whether two entries had one key (after finish).
func (e *indexEntries) hasDuplicates() bool { return e.distinct() < e.n }

// close frees the scratch tree and its file.
func (e *indexEntries) close() {
	if e == nil {
		return
	}
	if e.pool != nil {
		e.pool.DiscardAll()
	}
	if e.file != nil {
		_ = e.file.Close()
	}
	e.file, e.pool, e.tree, e.mem = nil, nil, nil, nil
}

// entryReader reads finished entries in key order.
type entryReader struct {
	e    *indexEntries
	i    int
	iter btree.TreeIterator
}

func (e *indexEntries) reader() (*entryReader, error) {
	if err := e.finish(); err != nil {
		return nil, err
	}
	r := &entryReader{e: e}
	return r, r.rewind()
}

// rewind starts the reading again from the first entry.
func (r *entryReader) rewind() error {
	r.i = 0
	if r.iter != nil {
		r.iter.Close()
		r.iter = nil
	}
	if r.e.tree != nil {
		iter, err := r.e.tree.Scan(nil, nil)
		if err != nil {
			return err
		}
		r.iter = iter
	}
	return nil
}

// next returns the next entry (copies: a tree's scan reuses its buffers).
func (r *entryReader) next() ([2][]byte, bool, error) {
	if r.iter == nil {
		if r.i >= len(r.e.mem) {
			return [2][]byte{}, false, nil
		}
		r.i++
		return r.e.mem[r.i-1], true, nil
	}
	if !r.iter.HasNext() {
		return [2][]byte{}, false, nil
	}
	k, v, err := r.iter.Next()
	if err != nil || k == nil {
		return [2][]byte{}, false, err
	}
	return [2][]byte{append([]byte(nil), k...), append([]byte(nil), v...)}, true, nil
}

func (r *entryReader) close() {
	if r.iter != nil {
		r.iter.Close()
		r.iter = nil
	}
}
