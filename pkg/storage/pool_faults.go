package storage

import (
	"errors"
	"sync/atomic"
)

// Storage faults of a buffer pool's users. A paged tree reads its pages
// when they are used, so a damaged page or an I/O error surfaces in the
// middle of a statement, where callers often treat any error of a key
// lookup as a missing key. Trees report such errors here; the engine fails
// a statement during which its pool's count changed (FaultSince) rather
// than return a result that silently lacks the unreadable rows.
type poolFaults struct {
	count atomic.Int64
	last  atomic.Pointer[error]
}

// NoteFault records err as a storage fault (errors of a closed pool are
// not: the database is going away).
func (bp *BufferPool) NoteFault(err error) {
	if err == nil || errors.Is(err, ErrBufferPoolClosed) {
		return
	}
	bp.faults.last.Store(&err)
	bp.faults.count.Add(1)
}

// FaultCount is the number of storage faults recorded so far.
func (bp *BufferPool) FaultCount() int64 { return bp.faults.count.Load() }

// FaultSince returns the latest storage fault when one was recorded after
// FaultCount returned n, else nil.
func (bp *BufferPool) FaultSince(n int64) error {
	if bp.faults.count.Load() == n {
		return nil
	}
	if e := bp.faults.last.Load(); e != nil {
		return *e
	}
	return errors.New("storage fault")
}
