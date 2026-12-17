package btree

import (
	"bytes"
	"errors"
	"sort"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// noteFault reports err to the pool when it is a storage fault (anything
// but a missing key) and returns it (storage/pool_faults.go).
func (t *pagedTree) noteFault(err error) error {
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		t.pool.NoteFault(err)
	}
	return err
}

// Locked entry points of pagedTree. Writes hold the pool's page write gate
// shared (t.pool.HoldPageWrites: a checkpoint on this pool waits for them)
// and the tree's latch alone; reads hold the latch shared.

func (t *pagedTree) writeLocked(fn func() error) error {
	defer t.pool.HoldPageWrites()()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failed != nil {
		return t.failed
	}
	err := fn()
	if herr := t.writeHeader(); err == nil {
		err = t.fail(herr)
	}
	return t.noteFault(err)
}

// Put inserts or replaces key's value.
func (t *pagedTree) Put(key, value []byte, rec histRecorder) error {
	return t.writeLocked(func() error { return t.put(key, value, rec) })
}

// PutBatch puts every pair under one latch acquisition.
func (t *pagedTree) PutBatch(keys, values [][]byte, rec histRecorder) error {
	return t.writeLocked(func() error {
		// Keys in order (a commit's rows, a spill's sorted batch) mostly
		// land in the leaf the previous one did: the cursor writes them
		// there without descending from the root each time.
		var c leafCursor
		for i := range keys {
			if err := t.putCursor(keys[i], values[i], rec, &c); err != nil {
				return err
			}
		}
		return nil
	})
}

// Delete removes key, reporting whether it existed.
func (t *pagedTree) Delete(key []byte, rec histRecorder) (bool, error) {
	var existed bool
	err := t.writeLocked(func() error {
		var err error
		existed, err = t.del(key, rec)
		return err
	})
	return existed, err
}

// DeleteBatch removes every key, returning which existed.
func (t *pagedTree) DeleteBatch(keys [][]byte, rec histRecorder) ([]bool, error) {
	existed := make([]bool, len(keys))
	err := t.writeLocked(func() error {
		for i, k := range keys {
			ok, err := t.del(k, rec)
			if err != nil {
				return err
			}
			existed[i] = ok
		}
		return nil
	})
	return existed, err
}

// bulkInsert puts entries in key order (a converted legacy tree).
func (t *pagedTree) bulkInsert(entries map[string][]byte) error {
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	const batch = 1024
	for len(keys) > 0 {
		n := min(batch, len(keys))
		ks := make([][]byte, n)
		vs := make([][]byte, n)
		for i, k := range keys[:n] {
			ks[i], vs[i] = []byte(k), entries[k]
		}
		if err := t.PutBatch(ks, vs, nil); err != nil {
			return err
		}
		keys = keys[n:]
	}
	return nil
}

// Get returns a copy of key's value.
func (t *pagedTree) Get(key []byte) ([]byte, error) { return t.getChecked(key) }

func (t *pagedTree) getChecked(key []byte) ([]byte, error) {
	v, err := t.get(key)
	return v, t.noteFault(err)
}

// getMany reads keys through a leaf cursor (as PutBatch writes): runs of
// keys in one leaf are read without descending from the root for each.
// vals[i] is nil for an absent key.
func (t *pagedTree) getMany(keys [][]byte) ([][]byte, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.failed != nil {
		return nil, t.failed
	}
	vals := make([][]byte, len(keys))
	return vals, t.getManyLocked(keys, vals, nil)
}

// getManyLocked fills vals (nil for an absent key) for the keys not marked
// in skip (nil: none); the caller holds t.mu.
func (t *pagedTree) getManyLocked(keys [][]byte, vals [][]byte, skip []bool) error {
	var c leafCursor
	var pg *storage.CachedPage
	defer func() {
		if pg != nil {
			t.pool.Unpin(pg)
		}
	}()
	for i, key := range keys {
		if skip != nil && skip[i] {
			continue
		}
		if pg == nil || bytes.Compare(key, c.from) < 0 || (c.bound != nil && bytes.Compare(key, c.bound) >= 0) {
			_, leaf, bound, err := t.descendBounded(key, true)
			if err != nil {
				return t.noteFault(err)
			}
			if pg != nil {
				t.pool.Unpin(pg)
				pg = nil
			}
			if pg, err = t.node(leaf); err != nil {
				return t.noteFault(err)
			}
			c.from, c.bound = append(c.from[:0], key...), bound
		}
		d := pg.Data()
		idx, found, err := t.search(d, key)
		if err != nil {
			return t.noteFault(err)
		}
		if !found {
			continue
		}
		cell, err := cellAt(d, idx)
		if err != nil {
			return t.noteFault(err)
		}
		v, fresh, err := t.cellValue(cell)
		if err != nil {
			return t.noteFault(err)
		}
		if !fresh {
			v = append([]byte(nil), v...)
		}
		vals[i] = v
	}
	return nil
}

// Pairs copies the entries with start <= key <= end (nil: open) in order.
func (t *pagedTree) Pairs(start, end []byte) ([]kvPair, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.failed != nil {
		return nil, t.failed
	}
	var arena valueArena
	var out []kvPair
	err := t.ascend(start, end, func(k, v []byte) bool {
		out = append(out, kvPair{key: string(k), value: arena.clone(v)})
		return true
	})
	return out, t.noteFault(err)
}

// ForEach calls fn with every entry in order, passing page views (fn must
// not keep them or use the tree), until fn returns false.
func (t *pagedTree) ForEach(fn func(key string, value []byte) bool) error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.failed != nil {
		return t.failed
	}
	return t.noteFault(t.ascend(nil, nil, func(k, v []byte) bool { return fn(string(k), v) }))
}

// KeysInRange returns the keys with start <= key <= end in order, or ok
// false when more than limit (limit >= 0) match.
func (t *pagedTree) KeysInRange(start, end []byte, limit int) ([]string, bool, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.failed != nil {
		return nil, false, t.failed
	}
	keys, ok, err := t.keysInRangeLocked(start, end, limit)
	return keys, ok, t.noteFault(err)
}

func (t *pagedTree) keysInRangeLocked(start, end []byte, limit int) ([]string, bool, error) {
	var keys []string
	ok := true
	err := t.ascend(start, end, func(k, _ []byte) bool {
		if limit >= 0 && len(keys) >= limit {
			ok = false
			return false
		}
		keys = append(keys, string(k))
		return true
	})
	if err != nil || !ok {
		return nil, false, err
	}
	return keys, true, nil
}

// KeysPage returns up to n keys after from in order (desc: before it, in
// descending order); from == "" starts at the first (last) key.
func (t *pagedTree) KeysPage(from string, n int, desc bool) ([]string, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.failed != nil {
		return nil, t.failed
	}
	keys, err := t.keysPageLocked(from, n, desc)
	return keys, t.noteFault(err)
}

func (t *pagedTree) keysPageLocked(from string, n int, desc bool) ([]string, error) {
	if n <= 0 {
		return nil, nil
	}
	var cu *cursor
	var err error
	switch {
	case from == "" && desc:
		cu, err = t.last()
	case from == "":
		cu, err = t.first()
	case desc:
		cu, err = t.seekBefore([]byte(from))
	default:
		cu, err = t.seek([]byte(from), true)
	}
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, n)
	for cu.valid && len(keys) < n {
		k, _, err := cu.entry(false)
		if err != nil {
			return nil, err
		}
		keys = append(keys, string(k))
		if desc {
			err = cu.prev()
		} else {
			err = cu.next()
		}
		if err != nil {
			return nil, err
		}
	}
	return keys, nil
}

// Len is the number of keys.
func (t *pagedTree) Len() int { return int(t.count.Load()) }

// PageIDs returns every page the tree uses.
func (t *pagedTree) PageIDs() ([]uint32, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.pageIDs()
}

// Check verifies the tree's structure: key order inside and across nodes,
// separator bounds, uniform leaf depth and the key count.
func (t *pagedTree) Check() error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var count int64
	var prev []byte
	var walk func(id uint32, level int, lo, hi []byte) error
	walk = func(id uint32, level int, lo, hi []byte) error {
		pg, err := t.node(id)
		if err != nil {
			return err
		}
		d := pg.Data()
		leaf := nodeIsLeaf(d)
		n := nodeCount(d)
		type child struct {
			id     uint32
			lo, hi []byte
		}
		var children []child
		lower := lo
		for i := 0; i < n; i++ {
			c, err := cellAt(d, i)
			if err != nil {
				t.pool.Unpin(pg)
				return err
			}
			k, err := t.cellKey(c)
			if err != nil {
				t.pool.Unpin(pg)
				return err
			}
			k = append([]byte(nil), k...)
			if lo != nil && bytes.Compare(k, lo) < 0 || hi != nil && bytes.Compare(k, hi) >= 0 {
				t.pool.Unpin(pg)
				return errCorruptNode
			}
			if leaf {
				if prev != nil && bytes.Compare(prev, k) >= 0 {
					t.pool.Unpin(pg)
					return errCorruptNode
				}
				prev = k
				count++
			} else {
				children = append(children, child{c.child, lower, k})
				lower = k
			}
		}
		if !leaf {
			children = append(children, child{nodeRight(d), lower, hi})
		}
		t.pool.Unpin(pg)
		if leaf != (level == 1) {
			return errCorruptNode
		}
		for _, c := range children {
			if err := walk(c.id, level-1, c.lo, c.hi); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(t.root, t.height, nil, nil); err != nil {
		return err
	}
	if count != t.count.Load() {
		return errCorruptNode
	}
	return nil
}
