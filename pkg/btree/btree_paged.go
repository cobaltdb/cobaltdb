package btree

import (
	"os"
	"sort"
	"sync/atomic"
)

// BTree on a paged tree (docs/PAGED_STORAGE_PLAN.md). A BTree whose paged
// field is set keeps its entries in node pages instead of the in-memory
// shards; every public method dispatches to it. New trees are paged unless
// SetPagedTrees(false) was called or COBALTDB_PAGED_TREES=0 is set; a tree
// whose header page holds the paged format opens as one either way, and
// with paged trees on a legacy tree is converted when it opens.

var pagedTrees atomic.Bool

func init() {
	pagedTrees.Store(os.Getenv("COBALTDB_PAGED_TREES") != "0")
}

// SetPagedTrees makes NewBTree create paged trees (true) or in-memory ones.
func SetPagedTrees(on bool) { pagedTrees.Store(on) }

// PagedTreesEnabled reports whether NewBTree creates paged trees.
func PagedTreesEnabled() bool { return pagedTrees.Load() }

// IsPaged reports whether the tree keeps its entries in node pages.
func (t *BTree) IsPaged() bool { return t.paged != nil }

// want and record make a BTree the history recorder of its paged tree:
// while a snapshot is open, writes record the values they replace. Both
// run under the paged tree's write latch, which also guards phist.
func (t *BTree) want() bool { return t.mvcc.active.Load() != 0 || t.phist != nil }

func (t *BTree) record(key []byte, old []byte, present bool) {
	if t.mvcc.active.Load() == 0 {
		if t.phist != nil {
			t.phist = nil
			t.phistGen++
		}
		return
	}
	stamp := t.mvcc.epoch.Load()
	if t.phist == nil {
		t.phist = make(map[string][]histEntry)
	}
	k := string(key)
	chain := t.phist[k]
	if minE := t.mvcc.minE.Load(); len(chain) > 0 && chain[0].stamp <= minE {
		i := 0
		for i < len(chain) && chain[i].stamp <= minE {
			i++
		}
		chain = append(chain[:0], chain[i:]...)
	}
	if n := len(chain); n > 0 && chain[n-1].stamp == stamp {
		return
	}
	t.phist[k] = append(chain, histEntry{stamp: stamp, old: old, present: present})
	t.phistGen++
}

// pagedOverride returns key's value as of the snapshot when a later write
// replaced it (ok true), under the paged tree's latch.
func (s *TreeSnapshot) pagedOverride(key string) (v []byte, present, ok bool) {
	for _, h := range s.tree.phist[key] {
		if h.stamp > s.epoch {
			return h.old, h.present, true
		}
	}
	return nil, false, false
}

func (s *TreeSnapshot) pagedGet(key string) ([]byte, error) {
	p := s.tree.paged
	p.mu.RLock()
	defer p.mu.RUnlock()
	if v, present, ok := s.pagedOverride(key); ok {
		if !present {
			return nil, ErrKeyNotFound
		}
		return append([]byte(nil), v...), nil
	}
	v, err := p.getLocked([]byte(key))
	return v, p.noteFault(err)
}

// pagedGetMany is GetMany as of the snapshot: keys a later write replaced
// are read from the history, the rest through one leaf cursor.
func (s *TreeSnapshot) pagedGetMany(keys []string) ([][]byte, error) {
	p := s.tree.paged
	bk := make([][]byte, len(keys))
	for i, k := range keys {
		if len(k) == 0 {
			return nil, ErrInvalidKey
		}
		bk[i] = []byte(k)
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.failed != nil {
		return nil, p.failed
	}
	vals := make([][]byte, len(keys))
	var skip []bool
	if len(s.tree.phist) > 0 {
		for i, k := range keys {
			if v, present, ok := s.pagedOverride(k); ok {
				if skip == nil {
					skip = make([]bool, len(keys))
				}
				skip[i] = true
				if present {
					vals[i] = append([]byte(nil), v...)
				}
			}
		}
	}
	return vals, p.getManyLocked(bk, vals, skip)
}

// pagedDeletedKeysLocked returns, sorted, the keys in [start, end] the
// snapshot has and the live tree no longer has.
func (s *TreeSnapshot) pagedDeletedKeysLocked(start, end []byte) []string {
	p := s.tree.paged
	var out []string
	for k := range s.tree.phist {
		if (start != nil && k < string(start)) || (end != nil && k > string(end)) {
			continue
		}
		if _, present, ok := s.pagedOverride(k); !ok || !present {
			continue
		}
		if _, err := p.getLocked([]byte(k)); err == ErrKeyNotFound {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func (s *TreeSnapshot) pagedKeysInRange(start, end []byte, limit int) ([]string, bool, error) {
	p := s.tree.paged
	p.mu.RLock()
	defer p.mu.RUnlock()
	live, ok, err := p.keysInRangeLocked(start, end, limit)
	if err != nil || !ok {
		return nil, false, err
	}
	keys := mergeKeys(live, s.pagedDeletedKeysLocked(start, end), false)
	if limit >= 0 && len(keys) > limit {
		return nil, false, nil
	}
	return keys, true, nil
}

func (s *TreeSnapshot) pagedKeysPage(from string, n int, desc bool) ([]string, error) {
	p := s.tree.paged
	p.mu.RLock()
	defer p.mu.RUnlock()
	live, err := p.keysPageLocked(from, n, desc)
	if err != nil {
		return nil, err
	}
	var lo, hi []byte
	if from != "" {
		if desc {
			hi = []byte(from)
		} else {
			lo = []byte(from)
		}
	}
	deleted := s.pagedDeletedKeysLocked(lo, hi)
	kept := deleted[:0]
	for _, k := range deleted {
		if k != from {
			kept = append(kept, k)
		}
	}
	deleted = kept
	if desc {
		for i, j := 0, len(deleted)-1; i < j; i, j = i+1, j-1 {
			deleted[i], deleted[j] = deleted[j], deleted[i]
		}
	}
	keys := mergeKeys(live, deleted, desc)
	if len(keys) > n {
		keys = keys[:n]
	}
	return keys, nil
}

// releasePagedHistory drops the history once no snapshot is open.
func (t *BTree) releasePagedHistory() {
	t.paged.mu.Lock()
	if t.mvcc.active.Load() == 0 {
		t.phist = nil
	}
	t.paged.mu.Unlock()
}

// pagedBatchIterator reads a paged tree's entries with start <= key <= end
// (nil: open) in key order a batch at a time, each batch under the read
// latch, re-seeking after the last key read, so a scan holds one batch in
// memory and writers proceed between batches: each entry is seen once, but
// the scan is not a copy of one instant (the catalog version-checks such
// reads, atomicScanTree).
type pagedBatchIterator struct {
	tree       *pagedTree
	start, end []byte
	pairs      []kvPair
	idx        int
	last       []byte
	done       bool
	err        error
}

const pagedBatchSize = 512

func (it *pagedBatchIterator) fill() bool {
	for it.idx >= len(it.pairs) {
		if it.done || it.err != nil {
			return false
		}
		p := it.tree
		p.mu.RLock()
		if p.failed != nil {
			it.err = p.failed
			p.mu.RUnlock()
			return false
		}
		var arena valueArena
		it.pairs = it.pairs[:0]
		it.idx = 0
		start := it.start
		if it.last != nil {
			start = append(append([]byte(nil), it.last...), 0) // the smallest key after last
		}
		err := p.ascend(start, it.end, func(k, v []byte) bool {
			it.pairs = append(it.pairs, kvPair{string(k), arena.clone(v)})
			return len(it.pairs) < pagedBatchSize
		})
		p.mu.RUnlock()
		if err != nil {
			it.err = p.noteFault(err)
			return false
		}
		if len(it.pairs) < pagedBatchSize {
			it.done = true
		}
		if len(it.pairs) > 0 {
			it.last = []byte(it.pairs[len(it.pairs)-1].key)
		}
		if len(it.pairs) == 0 {
			return false
		}
	}
	return true
}

func (it *pagedBatchIterator) HasNext() bool { return it.fill() }
func (it *pagedBatchIterator) Valid() bool   { return it.fill() }

func (it *pagedBatchIterator) Next() ([]byte, []byte, error) {
	if !it.fill() {
		return nil, nil, it.err
	}
	p := it.pairs[it.idx]
	it.idx++
	return []byte(p.key), p.value, nil
}

func (it *pagedBatchIterator) NextString() (string, []byte, error) {
	if !it.fill() {
		return "", nil, it.err
	}
	p := it.pairs[it.idx]
	it.idx++
	return p.key, p.value, nil
}

func (it *pagedBatchIterator) First() bool {
	it.pairs, it.idx, it.last, it.done, it.err = nil, 0, nil, false, nil
	return it.fill()
}

func (it *pagedBatchIterator) Close() error {
	it.done = true
	it.pairs = nil
	return nil
}

// pagedSnapshotIterator is pagedBatchIterator as of a snapshot: each batch
// reads the live entries after the last key read under the read latch,
// replaces a key a later write changed with the value the snapshot has
// (dropping keys written after it) and adds the snapshot's keys the live
// tree no longer has in the batch's range. A scan of a snapshot copied the
// whole range (pagedPairs): a table, for every read of a transaction
// started WITH CONSISTENT SNAPSHOT (mysqldump --single-transaction).
type pagedSnapshotIterator struct {
	snap       *TreeSnapshot
	start, end []byte
	pairs      []kvPair
	idx        int
	last       []byte // the last live key read
	done       bool
	err        error
	// Cached sorted snapshot-present override keys from t.phist so multi-batch
	// scans do not re-scan t.phist or call p.getLocked on every 512-row batch.
	histKeys   []string
	histPos    int
	histGen    uint64
	histLoaded bool
}

func (it *pagedSnapshotIterator) fill() bool {
	for it.idx >= len(it.pairs) {
		if it.done || it.err != nil {
			return false
		}
		s := it.snap
		p := s.tree.paged
		p.mu.RLock()
		if p.failed != nil {
			it.err = p.failed
			p.mu.RUnlock()
			return false
		}
		var arena valueArena
		it.pairs = it.pairs[:0]
		it.idx = 0
		from := it.start
		if it.last != nil {
			from = append(append([]byte(nil), it.last...), 0) // the smallest key after last
		}
		read := 0
		var lastLive []byte
		err := p.ascend(from, it.end, func(k, v []byte) bool {
			read++
			lastLive = k
			ks := string(k)
			if old, present, ok := s.pagedOverride(ks); ok {
				if present {
					it.pairs = append(it.pairs, kvPair{ks, arena.clone(old)})
				}
			} else {
				it.pairs = append(it.pairs, kvPair{ks, arena.clone(v)})
			}
			return read < pagedBatchSize
		})
		if err != nil {
			p.mu.RUnlock()
			it.err = p.noteFault(err)
			return false
		}
		hi := it.end
		if read < pagedBatchSize {
			it.done = true
		} else {
			lastLive = append([]byte(nil), lastLive...)
			hi = lastLive
		}
		// Refresh cached sorted override keys only on first batch or if concurrent
		// writes modified t.phist since our previous batch.
		if !it.histLoaded || it.histGen != s.tree.phistGen {
			it.histKeys = it.histKeys[:0]
			for k := range s.tree.phist {
				if (from != nil && k < string(from)) || (it.end != nil && k > string(it.end)) {
					continue
				}
				if _, present, ok := s.pagedOverride(k); ok && present {
					it.histKeys = append(it.histKeys, k)
				}
			}
			sort.Strings(it.histKeys)
			it.histPos = 0
			it.histGen = s.tree.phistGen
			it.histLoaded = true
		}
		// Advance cursor past keys below this batch's lower bound.
		if from != nil {
			fromStr := string(from)
			for it.histPos < len(it.histKeys) && it.histKeys[it.histPos] < fromStr {
				it.histPos++
			}
		}
		// Linear 2-pointer merge of sorted it.pairs (live) and sorted it.histKeys
		// within [from, hi]: skips keys already emitted by p.ascend with O(1)
		// comparisons and zero B+Tree getLocked descents.
		endPos := it.histPos
		if hi == nil {
			endPos = len(it.histKeys)
		} else {
			hiStr := string(hi)
			for endPos < len(it.histKeys) && it.histKeys[endPos] <= hiStr {
				endPos++
			}
		}
		if endPos > it.histPos {
			merged := make([]kvPair, 0, len(it.pairs)+(endPos-it.histPos))
			li, hiIdx := 0, it.histPos
			for li < len(it.pairs) && hiIdx < endPos {
				lk := it.pairs[li].key
				hk := it.histKeys[hiIdx]
				switch {
				case lk < hk:
					merged = append(merged, it.pairs[li])
					li++
				case lk == hk:
					// Live key was already emitted with its snapshot value.
					merged = append(merged, it.pairs[li])
					li++
					hiIdx++
				default:
					// Key was deleted from the live tree after snapshot; emit old value.
					if old, present, ok := s.pagedOverride(hk); ok && present {
						merged = append(merged, kvPair{hk, arena.clone(old)})
					}
					hiIdx++
				}
			}
			for li < len(it.pairs) {
				merged = append(merged, it.pairs[li])
				li++
			}
			for hiIdx < endPos {
				hk := it.histKeys[hiIdx]
				if old, present, ok := s.pagedOverride(hk); ok && present {
					merged = append(merged, kvPair{hk, arena.clone(old)})
				}
				hiIdx++
			}
			it.pairs = merged
			it.histPos = endPos
		}
		p.mu.RUnlock()
		if !it.done {
			it.last = lastLive
		}
	}
	return true
}

func (it *pagedSnapshotIterator) HasNext() bool { return it.fill() }
func (it *pagedSnapshotIterator) Valid() bool   { return it.fill() }

func (it *pagedSnapshotIterator) Next() ([]byte, []byte, error) {
	if !it.fill() {
		return nil, nil, it.err
	}
	p := it.pairs[it.idx]
	it.idx++
	return []byte(p.key), p.value, nil
}

func (it *pagedSnapshotIterator) NextString() (string, []byte, error) {
	if !it.fill() {
		return "", nil, it.err
	}
	p := it.pairs[it.idx]
	it.idx++
	return p.key, p.value, nil
}

func (it *pagedSnapshotIterator) First() bool {
	it.pairs, it.idx, it.last, it.done, it.err = nil, 0, nil, false, nil
	it.histKeys, it.histPos, it.histLoaded = nil, 0, false
	return it.fill()
}

func (it *pagedSnapshotIterator) Close() error {
	it.done = true
	it.pairs = nil
	it.histKeys = nil
	return nil
}
