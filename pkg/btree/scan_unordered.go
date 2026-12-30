package btree

// Unordered full scans. Scan(nil, nil) copies every entry and sorts the
// copies (over half of a COUNT(*) of a million rows went to the sort), but
// aggregates whose result does not depend on row order only need to see
// every entry once.

// ForEachLocked calls fn with every entry of the tree, shard by shard, under
// each shard's read lock, without copying, until fn returns false. fn must
// not keep value or key bytes, must not use the tree, and must be quick:
// writers to the shard wait for it. ok is false when the tree has evicted
// keys (they are on disk only); the caller then scans.
func (t *BTree) ForEachLocked(fn func(key string, value []byte) bool) (ok bool, err error) {
	if t.loadErr != nil {
		return false, t.loadErr
	}
	if s := t.boundSnapshot(); s != nil {
		s.visit(fn)
		return true, nil
	}
	if t.paged != nil {
		return true, t.paged.ForEach(fn)
	}
	for i := 0; i < numShards; i++ {
		sh := &t.shards[i]
		stopped, evicted := false, false
		func() {
			sh.mu.RLock()
			defer sh.mu.RUnlock()
			if len(sh.evicted) > 0 {
				evicted = true
				return
			}
			for k, v := range sh.data {
				if !fn(k, v) {
					stopped = true
					return
				}
			}
		}()
		if evicted {
			return false, nil
		}
		if stopped {
			return true, nil
		}
	}
	return true, nil
}

// ScanUnordered returns an iterator over every entry of the tree in no
// particular order. It copies one shard at a time (under that shard's read
// lock), so it holds about 1/numShards of the tree, and does not sort. A
// tree with evicted keys gets an ordered Scan.
func (t *BTree) ScanUnordered() (TreeIterator, error) {
	if t.loadErr != nil {
		return nil, t.loadErr
	}
	if s := t.boundSnapshot(); s != nil {
		if t.paged != nil {
			return s.pagedScan(nil, nil), nil
		}
		return &Iterator{tree: t, pairs: s.pairs(nil, nil, false)}, nil
	}
	if t.paged != nil {
		return &pagedBatchIterator{tree: t.paged}, nil
	}
	for i := 0; i < numShards; i++ {
		t.shards[i].mu.RLock()
		evicted := len(t.shards[i].evicted) > 0
		t.shards[i].mu.RUnlock()
		if evicted {
			return t.scanShards(nil, nil)
		}
	}
	return &unorderedIterator{tree: t}, nil
}

// CopyUnordered returns an iterator over a copy of every entry of the tree,
// made in one pass over the shards, in no particular order (ScanUnordered
// copies lazily, a shard at a time). A tree with evicted keys gets an
// ordered Scan.
func (t *BTree) CopyUnordered() (TreeIterator, error) {
	if t.loadErr != nil {
		return nil, t.loadErr
	}
	if s := t.boundSnapshot(); s != nil {
		if t.paged != nil {
			return s.pagedScan(nil, nil), nil // a snapshot needs no copy
		}
		return &Iterator{tree: t, pairs: s.pairs(nil, nil, false)}, nil
	}
	if t.paged != nil {
		pairs, err := t.paged.Pairs(nil, nil)
		if err != nil {
			return nil, err
		}
		return &Iterator{tree: t, pairs: pairs}, nil
	}
	pairs := make([]kvPair, 0, t.Size())
	var arena valueArena
	for i := 0; i < numShards; i++ {
		sh := &t.shards[i]
		sh.mu.RLock()
		if len(sh.evicted) > 0 {
			sh.mu.RUnlock()
			return t.scanShards(nil, nil)
		}
		for k, v := range sh.data {
			pairs = append(pairs, kvPair{k, arena.clone(v)})
		}
		sh.mu.RUnlock()
	}
	return &Iterator{tree: t, pairs: pairs}, nil
}

// SortIterator puts an iterator returned by CopyUnordered into key order
// (callers copy under a lock and sort after releasing it).
func SortIterator(it TreeIterator) {
	if i, ok := it.(*Iterator); ok {
		sortPairs(i.pairs)
		i.idx = 0
	}
}

type unorderedIterator struct {
	tree  *BTree
	shard int // next shard to copy
	pairs []kvPair
	idx   int
	arena valueArena
	done  bool
}

// fill copies shards until one has entries; false when none is left.
func (it *unorderedIterator) fill() bool {
	for it.idx >= len(it.pairs) {
		if it.done || it.shard >= numShards {
			it.done = true
			return false
		}
		sh := &it.tree.shards[it.shard]
		it.shard++
		it.pairs = it.pairs[:0]
		it.idx = 0
		it.arena = valueArena{}
		sh.mu.RLock()
		for k, v := range sh.data {
			it.pairs = append(it.pairs, kvPair{k, it.arena.clone(v)})
		}
		sh.mu.RUnlock()
	}
	return true
}

func (it *unorderedIterator) HasNext() bool { return it.fill() }
func (it *unorderedIterator) Valid() bool   { return it.fill() }

func (it *unorderedIterator) Next() ([]byte, []byte, error) {
	if !it.fill() {
		return nil, nil, nil
	}
	p := it.pairs[it.idx]
	it.idx++
	return []byte(p.key), p.value, nil
}

func (it *unorderedIterator) NextString() (string, []byte, error) {
	if !it.fill() {
		return "", nil, nil
	}
	p := it.pairs[it.idx]
	it.idx++
	return p.key, p.value, nil
}

func (it *unorderedIterator) First() bool {
	it.shard, it.idx, it.pairs, it.done = 0, 0, nil, false
	return it.fill()
}

func (it *unorderedIterator) Close() error {
	it.done = true
	it.pairs = nil
	return nil
}
