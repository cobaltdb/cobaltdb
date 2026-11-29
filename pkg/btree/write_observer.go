package btree

import "sync/atomic"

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

func (t *BTree) observeWrite(key string, value []byte, deleted bool) {
	if t.private {
		return
	}
	if fn := writeObserver.Load(); fn != nil {
		(*fn)(t, key, value, deleted)
	}
}
