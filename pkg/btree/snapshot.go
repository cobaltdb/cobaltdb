package btree

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/petermattis/goid"
)

// Tree snapshots: a read view of a tree as of one moment, without copying
// it. While a snapshot of a tree is open, every write records the value it
// replaces (histEntry, stamped with the tree's write epoch) in the key's
// shard; a snapshot taken at epoch E reads, for each key, the value
// replaced by the first write stamped after E, or the live value when no
// write came after E. Writes record one entry however many snapshots are
// open, and the history is dropped when the last snapshot closes.
//
// A snapshot is read through the tree itself: SnapshotSet.Bind makes the
// tree's read methods (Get, Scan, KeysPage, KeysInRange, ForEachLocked,
// ScanUnordered, CopyUnordered) on the calling goroutine read their
// snapshot. Writes always go to the live tree.
//
// The snapshot is taken at the moment BeginSnapshots runs; callers make
// sure no write is half applied then (the catalog holds its apply guards).
// Trees with a memory limit (evicted keys live on disk only) cannot be
// snapshotted.

// ErrSnapshotUnsupported reports a tree that cannot be snapshotted.
var ErrSnapshotUnsupported = errors.New("btree: tree cannot be snapshotted")

// histEntry is the value a write replaced: old (present false: the key
// did not exist) and the epoch the write happened in.
type histEntry struct {
	stamp   uint64
	old     []byte
	present bool
}

// mvccState is a tree's snapshot bookkeeping.
type mvccState struct {
	epoch  atomic.Uint64 // stamp of current writes; a snapshot's epoch is below it
	active atomic.Int64  // open snapshots
	minE   atomic.Uint64 // smallest open snapshot epoch
	mu     sync.Mutex
	open   map[*TreeSnapshot]struct{}
}

// TreeSnapshot is one tree's read view.
type TreeSnapshot struct {
	tree   *BTree
	epoch  uint64
	closed atomic.Bool
}

// recordHistLocked notes, under the shard's write lock, the value a write
// to key replaces, if a snapshot is open.
func (t *BTree) recordHistLocked(sh *btreeShard, key string, old []byte, present bool) {
	if t.mvcc.active.Load() == 0 {
		if sh.hist != nil {
			sh.hist = nil
		}
		return
	}
	stamp := t.mvcc.epoch.Load()
	if sh.hist == nil {
		sh.hist = make(map[string][]histEntry)
	}
	chain := sh.hist[key]
	// Entries stamped at or before every open snapshot are never read.
	if minE := t.mvcc.minE.Load(); len(chain) > 0 && chain[0].stamp <= minE {
		i := 0
		for i < len(chain) && chain[i].stamp <= minE {
			i++
		}
		chain = append(chain[:0], chain[i:]...)
	}
	if n := len(chain); n > 0 && chain[n-1].stamp == stamp {
		return // an earlier write of this epoch recorded the older value
	}
	sh.hist[key] = append(chain, histEntry{stamp: stamp, old: old, present: present})
}

// resolveLocked returns key's value as of epoch, under the shard's lock.
func (sh *btreeShard) resolveLocked(key string, epoch uint64) ([]byte, bool) {
	for _, h := range sh.hist[key] {
		if h.stamp > epoch {
			return h.old, h.present
		}
	}
	v, ok := sh.data[key]
	return v, ok
}

// beginSnapshot opens a snapshot of t as of now.
func (t *BTree) beginSnapshot() (*TreeSnapshot, error) {
	if t.loadErr != nil {
		return nil, t.loadErr
	}
	if t.lruOn.Load() {
		return nil, ErrSnapshotUnsupported
	}
	t.mvcc.mu.Lock()
	defer t.mvcc.mu.Unlock()
	// Count it open before reading the epoch: a write stamped with the
	// new epoch then sees active > 0 and records its old value.
	t.mvcc.active.Add(1)
	e := t.mvcc.epoch.Add(1) - 1
	s := &TreeSnapshot{tree: t, epoch: e}
	if t.mvcc.open == nil {
		t.mvcc.open = make(map[*TreeSnapshot]struct{})
	}
	t.mvcc.open[s] = struct{}{}
	t.mvcc.updateMinLocked()
	return s, nil
}

func (m *mvccState) updateMinLocked() {
	minE := ^uint64(0)
	for s := range m.open {
		if s.epoch < minE {
			minE = s.epoch
		}
	}
	m.minE.Store(minE)
}

// release closes the snapshot; the last one drops the tree's history.
func (s *TreeSnapshot) release() {
	if s.closed.Swap(true) {
		return
	}
	t := s.tree
	t.mvcc.mu.Lock()
	delete(t.mvcc.open, s)
	t.mvcc.updateMinLocked()
	last := t.mvcc.active.Add(-1) == 0
	t.mvcc.mu.Unlock()
	if !last {
		return
	}
	if t.paged != nil {
		t.releasePagedHistory()
		return
	}
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		if t.mvcc.active.Load() == 0 {
			sh.hist = nil
		}
		sh.mu.Unlock()
	}
}

// SnapshotSet is a set of tree snapshots taken together.
type SnapshotSet struct {
	snaps map[*BTree]*TreeSnapshot
}

// BeginSnapshots opens a snapshot of each tree. It fails, opening none,
// when a tree cannot be snapshotted.
func BeginSnapshots(trees []*BTree) (*SnapshotSet, error) {
	set := &SnapshotSet{snaps: make(map[*BTree]*TreeSnapshot, len(trees))}
	for _, t := range trees {
		if _, dup := set.snaps[t]; dup {
			continue
		}
		s, err := t.beginSnapshot()
		if err != nil {
			set.Release()
			return nil, err
		}
		set.snaps[t] = s
	}
	return set, nil
}

// Release closes every snapshot of the set.
func (set *SnapshotSet) Release() {
	for _, s := range set.snaps {
		s.release()
	}
}

// snapshotBindings maps a goroutine ID to the SnapshotSet its reads use.
var (
	snapshotBindings sync.Map
	boundSnapshots   atomic.Int64
)

// Bind makes the calling goroutine's reads of the set's trees read their
// snapshots until the returned function is called.
func (set *SnapshotSet) Bind() func() {
	gid := goid.Get()
	prev, had := snapshotBindings.Load(gid)
	snapshotBindings.Store(gid, set)
	if !had {
		boundSnapshots.Add(1)
	}
	return func() {
		if had {
			snapshotBindings.Store(gid, prev)
			return
		}
		snapshotBindings.Delete(gid)
		boundSnapshots.Add(-1)
	}
}

// boundSnapshot returns the snapshot of t the calling goroutine reads, or
// nil.
// HasBoundSnapshot reports whether the calling goroutine has an active MVCC
// snapshot bound to this BTree.
func (t *BTree) HasBoundSnapshot() bool {
	return t.boundSnapshot() != nil
}

func (t *BTree) boundSnapshot() *TreeSnapshot {
	if boundSnapshots.Load() == 0 {
		return nil
	}
	v, ok := snapshotBindings.Load(goid.Get())
	if !ok {
		return nil
	}
	return v.(*SnapshotSet).snaps[t]
}

// get returns key's value in the snapshot (a copy).
func (s *TreeSnapshot) get(key string) ([]byte, error) {
	if s.tree.paged != nil {
		return s.pagedGet(key)
	}
	sh := &s.tree.shards[shardIndex(key)]
	sh.mu.RLock()
	v, ok := sh.resolveLocked(key, s.epoch)
	var out []byte
	if ok {
		out = make([]byte, len(v))
		copy(out, v)
	}
	sh.mu.RUnlock()
	if !ok {
		return nil, ErrKeyNotFound
	}
	return out, nil
}

// visit calls fn with every entry of the snapshot, shard by shard under
// each shard's read lock, until fn returns false.
func (s *TreeSnapshot) visit(fn func(key string, value []byte) bool) {
	if s.tree.paged != nil {
		it := s.pagedScan(nil, nil)
		for it.HasNext() {
			k, v, err := it.NextString()
			if err != nil || !fn(k, v) {
				return
			}
		}
		return
	}
	for i := range s.tree.shards {
		sh := &s.tree.shards[i]
		keepGoing := func() bool {
			sh.mu.RLock()
			defer sh.mu.RUnlock()
			for k := range sh.data {
				if v, ok := sh.resolveLocked(k, s.epoch); ok && !fn(k, v) {
					return false
				}
			}
			// Keys deleted after the snapshot.
			for k := range sh.hist {
				if _, live := sh.data[k]; live {
					continue
				}
				if v, ok := sh.resolveLocked(k, s.epoch); ok && !fn(k, v) {
					return false
				}
			}
			return true
		}()
		if !keepGoing {
			return
		}
	}
}

// pairs copies the snapshot's entries in [start, end] (nil: open).
func (s *TreeSnapshot) pairs(start, end []byte, sorted bool) []kvPair {
	if s.tree.paged != nil {
		var arena valueArena
		var out []kvPair
		it := s.pagedScan(start, end)
		for it.HasNext() {
			k, v, err := it.NextString()
			if err != nil {
				break
			}
			out = append(out, kvPair{k, arena.clone(v)})
		}
		return out
	}
	var arena valueArena
	out := make([]kvPair, 0, s.tree.Size())
	startStr, endStr := string(start), string(end)
	s.visit(func(k string, v []byte) bool {
		if (start != nil && k < startStr) || (end != nil && k > endStr) {
			return true
		}
		out = append(out, kvPair{k, arena.clone(v)})
		return true
	})
	if sorted {
		sortPairs(out)
	}
	return out
}

// deletedKeys returns, sorted, the keys the snapshot has that the live
// tree no longer has, within [start, end].
func (s *TreeSnapshot) deletedKeys(start, end []byte) []string {
	var out []string
	startStr, endStr := string(start), string(end)
	for i := range s.tree.shards {
		sh := &s.tree.shards[i]
		sh.mu.RLock()
		for k := range sh.hist {
			if (start != nil && k < startStr) || (end != nil && k > endStr) {
				continue
			}
			if _, live := sh.data[k]; live {
				continue
			}
			if _, ok := sh.resolveLocked(k, s.epoch); ok {
				out = append(out, k)
			}
		}
		sh.mu.RUnlock()
	}
	sort.Strings(out)
	return out
}

// mergeKeys merges two sorted key lists without duplicates (desc: both
// lists and the result descend).
func mergeKeys(a, b []string, desc bool) []string {
	if len(b) == 0 {
		return a
	}
	out := make([]string, 0, len(a)+len(b))
	i, j := 0, 0
	less := func(x, y string) bool {
		if desc {
			return x > y
		}
		return x < y
	}
	for i < len(a) || j < len(b) {
		switch {
		case j == len(b) || (i < len(a) && less(a[i], b[j])):
			out = append(out, a[i])
			i++
		case i == len(a) || less(b[j], a[i]):
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

// pagedScan reads a paged tree's snapshot in [start, end] a batch at a
// time, as the live tree's Scan reads it (pagedSnapshotIterator).
func (s *TreeSnapshot) pagedScan(start, end []byte) TreeIterator {
	it := &pagedSnapshotIterator{snap: s}
	if start != nil {
		it.start = append([]byte(nil), start...)
	}
	if end != nil {
		it.end = append([]byte(nil), end...)
	}
	return it
}

// scan is Scan in the snapshot.
func (s *TreeSnapshot) scan(start, end []byte) (TreeIterator, error) {
	t := s.tree
	if t.paged != nil {
		return s.pagedScan(start, end), nil
	}
	if (start != nil || end != nil) && t.sortedKeys.on.Load() {
		if live, ok := t.sortedKeys.rangeKeys(start, end, t.Size()/4); ok {
			keys := mergeKeys(live, s.deletedKeys(start, end), false)
			var arena valueArena
			pairs := make([]kvPair, 0, len(keys))
			for _, k := range keys {
				sh := &t.shards[shardIndex(k)]
				sh.mu.RLock()
				if v, ok := sh.resolveLocked(k, s.epoch); ok {
					pairs = append(pairs, kvPair{k, arena.clone(v)})
				}
				sh.mu.RUnlock()
			}
			return &Iterator{tree: t, pairs: pairs, endKey: string(end), hasEndKey: end != nil}, nil
		}
	}
	return &Iterator{tree: t, pairs: s.pairs(start, end, true), endKey: string(end), hasEndKey: end != nil}, nil
}

// keysInRange is KeysInRange in the snapshot: the live keys plus the
// deleted ones (keys inserted after the snapshot may be listed too;
// callers read each key).
func (s *TreeSnapshot) keysInRange(start, end []byte, limit int) ([]string, bool) {
	live, ok := s.tree.sortedKeys.rangeKeys(start, end, limit)
	if !ok {
		return nil, false
	}
	keys := mergeKeys(live, s.deletedKeys(start, end), false)
	if limit >= 0 && len(keys) > limit {
		return nil, false
	}
	return keys, true
}

// keysPage is KeysPage in the snapshot (see keysInRange).
func (s *TreeSnapshot) keysPage(from string, n int, desc bool) []string {
	live := s.tree.sortedKeys.page(from, n, desc)
	var lo, hi []byte
	if from != "" {
		if desc {
			hi = []byte(from)
		} else {
			lo = []byte(from)
		}
	}
	deleted := s.deletedKeys(lo, hi)
	if from != "" {
		kept := deleted[:0]
		for _, k := range deleted {
			if k != from {
				kept = append(kept, k)
			}
		}
		deleted = kept
	}
	if desc {
		for i, j := 0, len(deleted)-1; i < j; i, j = i+1, j-1 {
			deleted[i], deleted[j] = deleted[j], deleted[i]
		}
	}
	keys := mergeKeys(live, deleted, desc)
	if len(keys) > n {
		keys = keys[:n]
	}
	return keys
}
