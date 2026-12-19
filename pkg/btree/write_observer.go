package btree

import (
	"sync"
	"sync/atomic"
)

// WriteObserver is told of every write a tree applies: a key put (value is
// the stored value, which the observer must copy if it keeps it) or deleted.
// It runs on the writing goroutine after the write, outside the shard lock.
// Row-based replication records a transaction's writes through it.
type WriteObserver func(t *BTree, key string, value []byte, deleted bool)

var writeObserver atomic.Pointer[WriteObserver]

// SetWriteObserver installs fn as the process-wide write observer (nil
// removes it). Without one, writes pay a single atomic load.
func SetWriteObserver(fn WriteObserver) {
	if fn == nil {
		writeObserver.Store(nil)
		return
	}
	writeObserver.Store(&fn)
}

// TreeWriteObserver is told of every write one tree applies, like a
// WriteObserver: on the writing goroutine, after the write, outside the
// shard lock. value belongs to the tree: copy what is kept.
type TreeWriteObserver func(key string, value []byte, deleted bool)

type treeObserver struct {
	id uint64
	fn TreeWriteObserver
}

var (
	treeObserverMu  sync.Mutex
	treeObserverSeq uint64
)

// AddWriteObserver installs fn on this tree alone and returns an id for
// RemoveWriteObserver. A tree without observers pays one atomic load per
// write.
func (t *BTree) AddWriteObserver(fn TreeWriteObserver) uint64 {
	treeObserverMu.Lock()
	defer treeObserverMu.Unlock()
	treeObserverSeq++
	id := treeObserverSeq
	var next []treeObserver
	if cur := t.observers.Load(); cur != nil {
		next = append(next, *cur...)
	}
	next = append(next, treeObserver{id: id, fn: fn})
	t.observers.Store(&next)
	return id
}

// RemoveWriteObserver removes the observer AddWriteObserver returned id
// for; an unknown id is ignored.
func (t *BTree) RemoveWriteObserver(id uint64) {
	treeObserverMu.Lock()
	defer treeObserverMu.Unlock()
	cur := t.observers.Load()
	if cur == nil {
		return
	}
	next := make([]treeObserver, 0, len(*cur))
	for _, o := range *cur {
		if o.id != id {
			next = append(next, o)
		}
	}
	if len(next) == 0 {
		t.observers.Store(nil)
		return
	}
	t.observers.Store(&next)
}

// observed reports whether a write to t must call observeWrite.
func (t *BTree) observed() bool {
	return writeObserver.Load() != nil || t.observers.Load() != nil
}

func (t *BTree) observeWrite(key string, value []byte, deleted bool) {
	if t.private {
		return
	}
	if fn := writeObserver.Load(); fn != nil {
		(*fn)(t, key, value, deleted)
	}
	if obs := t.observers.Load(); obs != nil {
		for _, o := range *obs {
			o.fn(key, value, deleted)
		}
	}
}
