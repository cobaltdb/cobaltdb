package storage

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockingReadBackend struct {
	Backend
	blockPage   uint32
	readStarted chan struct{}
	releaseRead chan struct{}
	readOnce    sync.Once
	blockReads  atomic.Int32
}

func (b *blockingReadBackend) ReadAt(p []byte, off int64) (int, error) {
	pageID := uint32(off / int64(PageSize))
	if pageID == b.blockPage {
		b.blockReads.Add(1)
		b.readOnce.Do(func() { close(b.readStarted) })
		<-b.releaseRead
	}
	return b.Backend.ReadAt(p, off)
}

func TestBufferPoolGetPageDoesNotHoldLockDuringDiskIO(t *testing.T) {
	mem := NewMemory()
	// Seed pages 0, 1, 2 via an initial pool.
	seedBP, err := NewBufferPoolWithError(8, mem)
	if err != nil {
		t.Fatalf("seed NewBufferPoolWithError: %v", err)
	}
	p1, err := seedBP.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatalf("NewPage(1): %v", err)
	}
	p1ID := p1.ID()
	p1.SetDirty(true)
	seedBP.Unpin(p1)

	p2, err := seedBP.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatalf("NewPage(2): %v", err)
	}
	p2ID := p2.ID()
	p2.SetDirty(true)
	seedBP.Unpin(p2)

	if err := seedBP.Close(); err != nil {
		t.Fatalf("seedBP.Close: %v", err)
	}

	backend := &blockingReadBackend{
		Backend:     mem,
		blockPage:   p2ID,
		readStarted: make(chan struct{}),
		releaseRead: make(chan struct{}),
	}
	bp, err := NewBufferPoolWithError(8, backend)
	if err != nil {
		t.Fatalf("NewBufferPoolWithError: %v", err)
	}
	defer bp.Close()

	// Warm page 1 into the cache.
	cached1, err := bp.GetPage(p1ID)
	if err != nil {
		t.Fatalf("warm GetPage(%d): %v", p1ID, err)
	}
	bp.Unpin(cached1)

	// Start 4 concurrent cache misses on p2ID; they should deduplicate to 1 backend ReadAt.
	const readers = 4
	var wg sync.WaitGroup
	errs := make(chan error, readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := bp.GetPage(p2ID)
			if err != nil {
				errs <- err
				return
			}
			bp.Unpin(p)
		}()
	}

	// Wait until p2ID's disk read is blocked inside ReadAt.
	select {
	case <-backend.readStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocked ReadAt")
	}

	// While p2ID is blocked in ReadAt, hitting cached p1ID MUST succeed immediately!
	hitDone := make(chan error, 1)
	go func() {
		p, err := bp.GetPage(p1ID)
		if err == nil {
			bp.Unpin(p)
		}
		hitDone <- err
	}()
	select {
	case err := <-hitDone:
		if err != nil {
			t.Fatalf("cache hit on p1ID failed while p2ID was reading: %v", err)
		}
	case <-time.After(time.Second):
		close(backend.releaseRead)
		t.Fatal("cache hit on p1ID blocked while p2ID was doing disk I/O")
	}

	// Unblock p2ID read and verify all 4 concurrent misses succeeded with single-flight I/O.
	close(backend.releaseRead)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent GetPage(%d) failed: %v", p2ID, err)
	}
	if got := backend.blockReads.Load(); got != 1 {
		t.Fatalf("backend ReadAt count for page %d = %d, want 1 (single-flight)", p2ID, got)
	}
}

func TestBufferPoolCloseDuringInFlightReadDoesNotDeadlock(t *testing.T) {
	mem := NewMemory()
	seedBP, err := NewBufferPoolWithError(8, mem)
	if err != nil {
		t.Fatalf("seed NewBufferPoolWithError: %v", err)
	}
	p1, err := seedBP.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatalf("NewPage: %v", err)
	}
	p1ID := p1.ID()
	p1.SetDirty(true)
	seedBP.Unpin(p1)
	if err := seedBP.Close(); err != nil {
		t.Fatalf("seedBP.Close: %v", err)
	}

	backend := &blockingReadBackend{
		Backend:     mem,
		blockPage:   p1ID,
		readStarted: make(chan struct{}),
		releaseRead: make(chan struct{}),
	}
	bp, err := NewBufferPoolWithError(8, backend)
	if err != nil {
		t.Fatalf("NewBufferPoolWithError: %v", err)
	}

	readErr := make(chan error, 1)
	go func() {
		p, err := bp.GetPage(p1ID)
		if err == nil {
			bp.Unpin(p)
		}
		readErr <- err
	}()

	<-backend.readStarted

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- bp.Close()
	}()

	// Give Close a moment to reach flushLifecycleMu.Lock(), then unblock ReadAt.
	time.Sleep(20 * time.Millisecond)
	close(backend.releaseRead)

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("bp.Close() failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("bp.Close() deadlocked with in-flight GetPage")
	}

	select {
	case err := <-readErr:
		if err != ErrBufferPoolClosed {
			t.Fatalf("in-flight GetPage after Close = %v, want ErrBufferPoolClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight GetPage did not return after Close")
	}
}
