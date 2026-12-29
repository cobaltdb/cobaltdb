package storage

import (
	"container/list"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/logger"
)

var (
	ErrPageNotFound     = errors.New("page not found")
	ErrBufferFull       = errors.New("buffer pool is full")
	ErrPageIDExhausted  = errors.New("page ID space exhausted")
	ErrBufferPoolClosed = errors.New("buffer pool is closed")
	// ErrFlushSuspended is returned by FlushAll/FlushDirty while dirty-page
	// writes are suspended for a hot backup: writing pages then would tear
	// the file being copied. Failing loudly lets callers keep the WAL rather
	// than assume their pages reached disk.
	ErrFlushSuspended = errors.New("page flushing is suspended for a hot backup")
)

// lruTouchThreshold controls how often LRU position is updated on cache hits.
// Only every N-th access acquires the write lock to move the page to the front,
// reducing write lock contention while maintaining approximate LRU behavior.
const lruTouchThreshold = 8

const maxCachedPagePinCount = int32(1<<31 - 1)

// bufferPoolSlowPathHook is a no-op synchronization seam used to exercise
// state changes between the cache-miss read lock and the slow-path write lock.
var bufferPoolSlowPathHook = func() {}

// CachedPage represents a page in the buffer pool
// Fields ordered by decreasing alignment to minimize padding
type CachedPage struct {
	data        []byte        // PageSize bytes (24 bytes: ptr+len+cap)
	lruElem     *list.Element // 8 bytes pointer
	mu          sync.RWMutex
	flushMu     sync.Mutex
	id          uint32 // 4 bytes
	pinned      int32  // 4 bytes, atomic pin count
	accessCount uint32 // 4 bytes, atomic access counter for probabilistic LRU
	dirty       uint32 // 4 bytes, atomic: 1 = dirty, 0 = clean
}

// ID returns the page ID
func (p *CachedPage) ID() uint32 {
	return p.id
}

// Data returns the page data
func (p *CachedPage) Data() []byte {
	return p.data
}

// WithDataWrite provides exclusive access to the page buffer while it is mutated.
func (p *CachedPage) WithDataWrite(fn func([]byte)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fn(p.data)
}

func (p *CachedPage) dataSnapshot() []byte {
	p.mu.RLock()
	defer p.mu.RUnlock()

	snapshot := make([]byte, len(p.data))
	copy(snapshot, p.data)
	return snapshot
}

// SetData copies data into the page-sized buffer, clearing any previous bytes.
func (p *CachedPage) SetData(data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if cap(p.data) < PageSize {
		p.data = getPageData()
	} else {
		p.data = p.data[:PageSize]
		clear(p.data)
	}
	copy(p.data, data)
}

// IsDirty returns true if the page has been modified
func (p *CachedPage) IsDirty() bool {
	return atomic.LoadUint32(&p.dirty) != 0
}

// SetDirty marks the page as dirty
func (p *CachedPage) SetDirty(dirty bool) {
	if dirty {
		atomic.StoreUint32(&p.dirty, 1)
	} else {
		atomic.StoreUint32(&p.dirty, 0)
	}
}

// Pin increments the pin count
func (p *CachedPage) Pin() {
	for {
		current := atomic.LoadInt32(&p.pinned)
		if current == maxCachedPagePinCount {
			return
		}
		if atomic.CompareAndSwapInt32(&p.pinned, current, current+1) {
			return
		}
	}
}

// Unpin decrements the pin count
func (p *CachedPage) Unpin() {
	for {
		current := atomic.LoadInt32(&p.pinned)
		if current <= 0 {
			return
		}
		if atomic.CompareAndSwapInt32(&p.pinned, current, current-1) {
			return
		}
	}
}

// IsPinned returns true if the page is pinned
func (p *CachedPage) IsPinned() bool {
	return atomic.LoadInt32(&p.pinned) > 0
}

type pageLoad struct {
	done chan struct{}
}

// BufferPool manages cached pages in memory
type BufferPool struct {
	capacity   int                    // max pages in cache
	pages      map[uint32]*CachedPage // pageID -> cached page
	loading    map[uint32]*pageLoad   // pageID -> in-flight disk load (under mu)
	lru        *list.List             // LRU eviction list
	mu         sync.RWMutex
	backend    Backend
	wal        *WAL
	nextPageID uint32 // next available page ID for allocation
	// free holds page IDs below nextPageID that no tree references; NewPage
	// reuses them before growing the file (see SetFreePages, FreePage).
	free    []uint32
	freeSet map[uint32]struct{}
	// persistFree makes checkpoints write the free list into freeChain's
	// pages and the meta page (free_list.go).
	persistFree bool
	freeChain   []uint32
	// faults counts its users' storage faults (pool_faults.go).
	faults  poolFaults
	stats   *bufferPoolStatsCollector
	initErr error
	closed  bool
	// evictBuf is the write buffer of batched evictions (evict_batch.go),
	// used under mu.
	evictBuf []byte

	// Public page writes hold a read lock; disposal holds the write lock.
	// When both locks are needed, acquire mu before flushLifecycleMu.
	flushLifecycleMu sync.RWMutex

	// pageWriteGate synchronizes multi-page tree updates (shared lock) with
	// consistent-image flushes/checkpoints (exclusive lock) per BufferPool so
	// checkpoints on one database do not stall writers on another database.
	pageWriteGate sync.RWMutex

	// Background flusher
	flushInterval time.Duration
	flushDone     chan struct{}
	flushMu       sync.Mutex
	flushPassMu   sync.Mutex // serialized around flushDirtyPages so PauseBackgroundFlusher waits for in-flight passes
	flushRunning  bool
	flushErrCount int // consecutive flush errors (resets on success)
	flushErrLimit int // max consecutive errors before halting flusher (default 3)

	// flushSuspended, when true, suspends all dirty-page writes originating
	// from the background flusher AND from eviction. It is set for the
	// duration of a hot backup so the database file is not mutated while it
	// is being copied (point-in-time consistency). While suspended, evict()
	// may still recycle CLEAN pages; if only dirty pages remain, the cache
	// grows past its capacity rather than writing to the file.
	flushSuspended atomic.Bool
}

// NewBufferPool creates a new buffer pool.
//
// Deprecated for callers that need initialization errors: use
// NewBufferPoolWithError. This compatibility wrapper never panics; if
// initialization fails, subsequent page operations return the stored error.
func NewBufferPool(capacity int, backend Backend) *BufferPool {
	bp, err := NewBufferPoolWithError(capacity, backend)
	if err != nil {
		return &BufferPool{
			capacity: max(1, capacity),
			pages:    make(map[uint32]*CachedPage),
			lru:      list.New(),
			backend:  backend,
			stats:    newBufferPoolStatsCollector(),
			initErr:  err,
		}
	}
	return bp
}

// NewBufferPoolWithError creates a new buffer pool and reports invalid backend
// state instead of deferring the error to the first page operation.
func NewBufferPoolWithError(capacity int, backend Backend) (*BufferPool, error) {
	if capacity <= 0 {
		return nil, fmt.Errorf("buffer pool capacity must be positive: %d", capacity)
	}
	if backend == nil {
		return nil, errors.New("buffer pool backend cannot be nil")
	}

	bp := &BufferPool{
		capacity:      capacity,
		pages:         make(map[uint32]*CachedPage, capacity),
		lru:           list.New(),
		backend:       backend,
		stats:         newBufferPoolStatsCollector(),
		flushErrLimit: 3, // halt flusher after 3 consecutive flush errors
	}

	// Initialize nextPageID based on backend size
	// Page 0 is reserved for meta page, so start from 1 if backend is empty
	backendSize := backend.Size()
	if backendSize < 0 {
		return nil, fmt.Errorf("%w: backend size is negative: %d", ErrInvalidSize, backendSize)
	}
	if backendSize == 0 {
		bp.nextPageID = 1 // Reserve page 0 for meta page
	} else {
		pageCount, err := checkedUint32((backendSize+PageSize-1)/PageSize, "backend page count")
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrPageIDExhausted, err)
		}
		// A positive backend size always rounds to at least one page.
		bp.nextPageID = pageCount
	}

	return bp, nil
}

// SetWAL sets the WAL for the buffer pool
func (bp *BufferPool) SetWAL(wal *WAL) {
	bp.wal = wal
}

// GetPage retrieves a page from the cache or loads it from disk
func (bp *BufferPool) GetPage(pageID uint32) (*CachedPage, error) {
	if bp.initErr != nil {
		return nil, bp.initErr
	}

	// Note: pageID 0 is valid (it's the meta page)
	for {
		// Fast path: check if page is in cache
		bp.mu.RLock()
		if bp.closed {
			bp.mu.RUnlock()
			return nil, ErrBufferPoolClosed
		}
		if p, ok := bp.pages[pageID]; ok {
			// Pin while still holding the read lock. evict() runs under the write
			// lock, so a pin taken here is always visible to it. Pinning after
			// releasing the lock would open a window where a concurrent evict()
			// sees the page unpinned, removes it, and recycles its data buffer via
			// putPageData — leaving two live pages aliasing one buffer.
			p.Pin()
			bp.mu.RUnlock()
			bp.touchLRU(p)
			bp.stats.recordHit()
			return p, nil
		}
		bp.mu.RUnlock()

		// Slow path: coordinate per-page single-flight load so disk I/O and
		// checksum verification run outside bp.mu, allowing concurrent cache
		// hits and parallel misses on other pages.
		bp.stats.recordMiss()
		bufferPoolSlowPathHook()

		bp.mu.Lock()
		if bp.closed {
			bp.mu.Unlock()
			return nil, ErrBufferPoolClosed
		}

		// Double-check after acquiring write lock
		if p, ok := bp.pages[pageID]; ok {
			bp.touchLRUUnsafe(p)
			p.Pin()
			bp.mu.Unlock()
			bp.stats.recordHit()
			return p, nil
		}

		// If another goroutine is already reading this page from disk, wait for
		// it to finish and retry (prevents duplicate I/O and stale-read races).
		if existingLoad, ok := bp.loading[pageID]; ok {
			bp.mu.Unlock()
			<-existingLoad.done
			continue
		}

		if bp.loading == nil {
			bp.loading = make(map[uint32]*pageLoad)
		}
		load := &pageLoad{done: make(chan struct{})}
		bp.loading[pageID] = load

		// Acquire flushLifecycleMu.RLock while still holding bp.mu to respect
		// the global lock order (mu -> flushLifecycleMu) and prevent Close/
		// DiscardAll from tearing down bp.backend while ReadFullAt runs.
		bp.flushLifecycleMu.RLock()
		bp.mu.Unlock()

		// Read page from disk outside bp.mu. ReadFullAt fully overwrites the
		// buffer (or errors, in which case the buffer is returned to the pool).
		data := getPageDataNoZero()
		offset := int64(pageID) * int64(PageSize)
		start := time.Now()
		_, readErr := ReadFullAt(bp.backend, data, offset)
		readTime := time.Since(start)
		// Release flushLifecycleMu BEFORE re-acquiring bp.mu so we never invert
		// lock order with Close()/DiscardAll().
		bp.flushLifecycleMu.RUnlock()

		var loadErr error
		if readErr != nil {
			loadErr = fmt.Errorf("failed to read page %d: %w", pageID, readErr)
		} else if pageID != 0 {
			loadErr = validatePageHeader(data, pageID)
			if loadErr == nil {
				loadErr = verifyPageChecksum(data, pageID)
			}
		}

		bp.mu.Lock()
		delete(bp.loading, pageID)
		close(load.done)

		if loadErr != nil {
			putPageData(data)
			bp.mu.Unlock()
			return nil, loadErr
		}
		if bp.closed {
			putPageData(data)
			bp.mu.Unlock()
			return nil, ErrBufferPoolClosed
		}
		if p, ok := bp.pages[pageID]; ok {
			putPageData(data)
			bp.touchLRUUnsafe(p)
			p.Pin()
			bp.mu.Unlock()
			bp.stats.recordHit()
			return p, nil
		}
		if err := bp.makeRoom(); err != nil {
			putPageData(data)
			bp.mu.Unlock()
			return nil, err
		}

		bp.stats.recordRead(readTime)
		page := &CachedPage{
			id:     pageID,
			data:   data,
			dirty:  0, // atomic: 0 = clean
			pinned: 1,
		}
		bp.pages[pageID] = page
		page.lruElem = bp.lru.PushFront(page)
		bp.mu.Unlock()
		return page, nil
	}
}

// NewPage allocates a new page
func (bp *BufferPool) NewPage(pageType PageType) (*CachedPage, error) {
	if bp.initErr != nil {
		return nil, bp.initErr
	}

	bp.mu.Lock()
	defer bp.mu.Unlock()
	if bp.closed {
		return nil, ErrBufferPoolClosed
	}

	if !validPageType(pageType) {
		return nil, fmt.Errorf("%w: %d", ErrInvalidPageType, pageType)
	}

	// Evict if at capacity
	if err := bp.makeRoom(); err != nil {
		return nil, err
	}

	// Reuse a free page before growing the file.
	var pageID uint32
	if n := len(bp.free); n > 0 {
		pageID = bp.free[n-1]
		bp.free = bp.free[:n-1]
		delete(bp.freeSet, pageID)
	} else {
		if bp.nextPageID == 0 {
			return nil, ErrPageIDExhausted
		}
		pageID = bp.nextPageID
		bp.nextPageID++
	}

	// Create new page
	page := NewPage(pageID, pageType)
	cached := &CachedPage{
		id:     pageID,
		data:   page.Data,
		dirty:  1, // atomic: 1 = dirty
		pinned: 1,
	}
	bp.pages[pageID] = cached
	cached.lruElem = bp.lru.PushFront(cached)
	return cached, nil
}

// FlushPage writes a dirty page to disk.
//
// The dirty bit is cleared BEFORE the page contents are snapshotted. The
// background flusher does not pin or lock the page across the whole flush, so a
// concurrent writer may mutate the page (WithDataWrite) and SetDirty(true)
// while this flush is in flight. Clearing first means any such concurrent write
// re-sets the dirty bit and the page is re-flushed later; if we cleared the bit
// AFTER snapshotting, that SetDirty(false) would clobber the writer's
// SetDirty(true) and silently drop the newer version (lost update). On write
// failure the bit is restored so the page is retried.
func (bp *BufferPool) FlushPage(page *CachedPage) error {
	bp.flushLifecycleMu.RLock()
	defer bp.flushLifecycleMu.RUnlock()
	if bp.closed {
		return ErrBufferPoolClosed
	}
	return bp.flushPage(page)
}

// flushPage requires bp.mu or flushLifecycleMu to prevent disposal during I/O.
func (bp *BufferPool) flushPage(page *CachedPage) error {
	// Serialize snapshots and writes so an older flush cannot overwrite a newer one.
	page.flushMu.Lock()
	defer page.flushMu.Unlock()

	if !page.IsDirty() {
		return nil
	}

	offset := int64(page.id) * int64(PageSize)
	page.SetDirty(false)
	data := page.dataSnapshot()
	sealPageChecksum(data)
	start := time.Now()
	if _, err := WriteFullAt(bp.backend, data, offset); err != nil {
		page.SetDirty(true) // retry on the next flush cycle
		return fmt.Errorf("failed to write page %d: %w", page.id, err)
	}
	writeTime := time.Since(start)
	bp.stats.recordWrite(writeTime)

	return nil
}

// FlushAll writes all dirty pages to disk
func (bp *BufferPool) FlushAll() error {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if bp.closed {
		return ErrBufferPoolClosed
	}
	if bp.flushSuspended.Load() {
		return ErrFlushSuspended
	}

	for _, page := range bp.pages {
		if err := bp.flushPage(page); err != nil {
			return err
		}
	}

	return bp.backend.Sync()
}

// FlushDirty writes only dirty pages to disk and syncs the backend.
// Unlike FlushAll, it does not hold bp.mu during I/O, allowing concurrent
// GetPage operations while dirty pages are being flushed. This is safe
// under the checkpoint protocol because flushMu (held by DB.Checkpoint)
// serializes with writers, so no new page modifications can occur during
// the flush+sync window.
func (bp *BufferPool) FlushDirty() error {
	bp.mu.RLock()
	if bp.closed {
		bp.mu.RUnlock()
		return ErrBufferPoolClosed
	}
	if bp.flushSuspended.Load() {
		bp.mu.RUnlock()
		return ErrFlushSuspended
	}
	dirty := make([]*CachedPage, 0, len(bp.pages))
	for _, page := range bp.pages {
		if page.IsDirty() {
			// Pin so a concurrent evict() cannot remove the page and recycle
			// its data buffer while FlushPage snapshots it outside bp.mu.
			page.Pin()
			dirty = append(dirty, page)
		}
	}
	bp.mu.RUnlock()

	var flushErr error
	for _, page := range dirty {
		if flushErr == nil {
			flushErr = bp.FlushPage(page)
		}
		page.Unpin()
	}
	if flushErr != nil {
		return flushErr
	}
	return bp.backend.Sync()
}

// Unpin decrements the pin count of a page
func (bp *BufferPool) Unpin(page *CachedPage) {
	page.Unpin()
}

// touchLRU moves a page to the front of the LRU list using probabilistic updates.
// Only every lruTouchThreshold-th access actually acquires the write lock,
// dramatically reducing contention on cache hits while maintaining approximate LRU order.
func (bp *BufferPool) touchLRU(page *CachedPage) {
	count := atomic.AddUint32(&page.accessCount, 1)
	if count%lruTouchThreshold != 0 {
		return
	}

	bp.mu.Lock()
	defer bp.mu.Unlock()

	bp.touchLRUUnsafe(page)
}

// touchLRUUnsafe moves a page to the front of the LRU list without acquiring lock
// Must be called with bp.mu held
func (bp *BufferPool) touchLRUUnsafe(page *CachedPage) {
	if page.lruElem != nil {
		bp.lru.MoveToFront(page.lruElem)
	}
}

// evict removes the least recently used unpinned page.
// NOTE: This is called while holding bp.mu (write lock). If the victim page is
// dirty, FlushPage performs synchronous I/O under the lock, which can block
// concurrent GetPage/NewPage callers. To reduce this, we first scan the LRU
// tail for a clean unpinned page and only flush a dirty page as a last resort.
// evictScanMax bounds the first pass of evict.
const evictScanMax = 128

// makeRoom evicts pages until the pool is under its capacity or no page
// can go. Pinned pages cannot be evicted: when every page is pinned the
// pool grows past its capacity until they are unpinned, and later calls
// evict it back under. Returning ErrBufferFull instead failed whatever
// needed one more page, a COMMIT applying writes its WAL already held among
// them (a 48-page pool hit it under a concurrent scan). Pins are held only
// while a page is read or written, so the overflow is bounded by the
// pages in use at once. Callers hold bp.mu.
func (bp *BufferPool) makeRoom() error {
	for len(bp.pages) >= bp.capacity {
		before := len(bp.pages)
		err := bp.evict()
		if errors.Is(err, ErrBufferFull) {
			bp.stats.recordOverflow()
			return nil
		}
		if err != nil {
			return err
		}
		if len(bp.pages) == before {
			return nil // dirty writes suspended: nothing could go
		}
	}
	return nil
}

func (bp *BufferPool) evict() error {
	// First pass: prefer clean pages to avoid synchronous I/O under the lock.
	// Scan up to 25% of capacity (min 4, at most evictScanMax) looking for a
	// clean, unpinned victim: during a bulk load nearly every page is dirty,
	// and scanning a quarter of a 4096-page pool per eviction cost more
	// than the writes.
	maxScan := min(bp.capacity/4, evictScanMax)
	if maxScan < 4 {
		maxScan = 4
	}
	scanned := 0
	elem := bp.lru.Back()
	for elem != nil && scanned < maxScan {
		page := elem.Value.(*CachedPage)
		if !page.IsPinned() {
			if !page.IsDirty() {
				putPageData(page.data)
				delete(bp.pages, page.id)
				bp.lru.Remove(elem)
				bp.stats.recordEviction()
				return nil
			}
			scanned++
		}
		elem = elem.Prev()
	}

	// Second pass: fall back to flushing a dirty page if necessary.
	// While dirty-page flushing is suspended (hot backup in progress), only
	// clean pages may be evicted: writing a dirty page here would mutate the
	// database file mid-copy. Clean pages are still safe to recycle.
	suspended := bp.flushSuspended.Load()
	elem = bp.lru.Back()
	for elem != nil {
		page := elem.Value.(*CachedPage)
		if !page.IsPinned() {
			if page.IsDirty() {
				if suspended {
					elem = elem.Prev()
					continue
				}
				if err := bp.flushEvictionBatch(page); err != nil {
					return err
				}
			}
			putPageData(page.data)
			delete(bp.pages, page.id)
			bp.lru.Remove(elem)
			bp.stats.recordEviction()
			return nil
		}
		elem = elem.Prev()
	}
	if suspended {
		// Dirty pages cannot be written while a hot backup copies the file:
		// the cache grows past its capacity until flushing resumes (writes
		// would otherwise fail for the backup's duration).
		return nil
	}

	return ErrBufferFull
}

// Close stops the background flusher, flushes all pages, and closes the buffer pool
func (bp *BufferPool) Close() error {
	bp.stopBackgroundFlusher()
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.flushLifecycleMu.Lock()
	defer bp.flushLifecycleMu.Unlock()
	if bp.closed {
		return nil
	}
	for _, page := range bp.pages {
		if err := bp.flushPage(page); err != nil {
			return err
		}
	}
	if err := bp.backend.Sync(); err != nil {
		return err
	}
	bp.closed = true
	return nil
}

// DiscardAll stops the background flusher and drops every cached page WITHOUT
// flushing, then marks the pool closed. It is used when the underlying backend
// contents are about to be (or have been) replaced wholesale — e.g. when a
// replica applies a full replication snapshot — where flushing stale cached
// pages would corrupt the new backend contents. Idempotent.
func (bp *BufferPool) DiscardAll() {
	bp.stopBackgroundFlusher()
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.flushLifecycleMu.Lock()
	defer bp.flushLifecycleMu.Unlock()
	if bp.closed {
		return
	}
	// Intentionally do NOT recycle page buffers into pageDataPool: another
	// goroutine may still hold references to pages from the old pool, and
	// recycling their buffers would let a new page alias their memory.
	bp.pages = make(map[uint32]*CachedPage)
	bp.lru = list.New()
	bp.closed = true
}

// StartBackgroundFlusher starts a goroutine that periodically flushes dirty pages.
// This reduces eviction latency by proactively writing dirty pages to disk
// instead of flushing them synchronously during eviction under the write lock.
func (bp *BufferPool) StartBackgroundFlusher(interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}

	bp.flushMu.Lock()
	defer bp.flushMu.Unlock()
	if bp.flushRunning {
		return
	}

	bp.flushInterval = interval
	bp.flushDone = make(chan struct{})
	bp.flushRunning = true
	go bp.backgroundFlushLoop(bp.flushDone, interval)
}

// PauseBackgroundFlusher suspends all dirty-page writes to the backend that
// originate from the background flush loop and from eviction, without
// stopping the flusher goroutine. Intended for hot backups: after a
// checkpoint has made the on-disk file consistent, pausing guarantees the
// file is not mutated while it is copied. Clean pages may still be evicted,
// and pages may still be dirtied in memory; they are flushed after
// ResumeBackgroundFlusher. Pause/Resume are idempotent.
func (bp *BufferPool) PauseBackgroundFlusher() {
	bp.flushSuspended.Store(true)
	// Wait for any in-flight flushDirtyPages pass to finish before returning so
	// hot backups never race with background page writes.
	bp.flushPassMu.Lock()
	bp.flushPassMu.Unlock() //nolint:staticcheck // SA2001: a barrier, it waits out the pass holding the lock
}

// ResumeBackgroundFlusher re-enables dirty-page writes suspended by
// PauseBackgroundFlusher.
func (bp *BufferPool) ResumeBackgroundFlusher() {
	bp.flushSuspended.Store(false)
}

func (bp *BufferPool) stopBackgroundFlusher() {
	bp.flushMu.Lock()
	if !bp.flushRunning {
		bp.flushMu.Unlock()
		return
	}
	done := bp.flushDone
	bp.flushDone = nil
	bp.flushRunning = false
	bp.flushMu.Unlock()

	close(done)
}

func (bp *BufferPool) backgroundFlushLoop(done <-chan struct{}, slowInterval time.Duration) {
	fastInterval := 200 * time.Millisecond
	const dirtyThreshold = 0.25 // 25% dirty ratio triggers fast flushing

	for {
		interval := slowInterval
		if bp.dirtyRatio() > dirtyThreshold {
			interval = fastInterval
		}

		timer := time.NewTimer(interval)
		select {
		case <-done:
			timer.Stop()
			return
		case <-timer.C:
			bp.flushDirtyPages()
		}
	}
}

// dirtyRatio returns the fraction of cached pages that are dirty.
func (bp *BufferPool) dirtyRatio() float64 {
	bp.mu.RLock()
	defer bp.mu.RUnlock()

	if len(bp.pages) == 0 {
		return 0
	}
	var dirty int
	for _, page := range bp.pages {
		if page.IsDirty() {
			dirty++
		}
	}
	return float64(dirty) / float64(len(bp.pages))
}

// flushDirtyPages writes dirty unpinned pages to disk without holding the lock during I/O.
// Errors are logged, counted, and used to track consecutive failures. After
// flushErrLimit consecutive errors the flusher is halted to prevent infinite retry.
func (bp *BufferPool) flushDirtyPages() {
	bp.flushPassMu.Lock()
	defer bp.flushPassMu.Unlock()

	// Suspended during hot backups: the database file must not be mutated
	// while it is being copied. Dirty pages simply stay in memory until
	// ResumeBackgroundFlusher.
	if bp.flushSuspended.Load() {
		return
	}

	// Collect dirty unpinned pages under read lock
	bp.mu.RLock()
	var dirty []*CachedPage
	for _, page := range bp.pages {
		if page.IsDirty() && !page.IsPinned() {
			// Pin so a concurrent evict() cannot remove the page and recycle
			// its data buffer (putPageData) while FlushPage snapshots it
			// outside bp.mu — dataSnapshot on a recycled buffer would write
			// another page's bytes to this page's disk slot.
			page.Pin()
			dirty = append(dirty, page)
		}
	}
	bp.mu.RUnlock()

	hadError := false
	// Flush each page individually without holding bp.mu across the I/O.
	for _, page := range dirty {
		if !bp.flushSuspended.Load() && page.IsDirty() {
			if err := bp.FlushPage(page); err != nil {
				bp.stats.recordFlushError()
				logger.GetGlobalLogger().Errorf("buffer pool: failed to flush page %d: %v", page.id, err)
				hadError = true
			}
		}
		page.Unpin()
	}

	bp.flushMu.Lock()
	if hadError {
		bp.flushErrCount++
		if bp.flushErrCount >= bp.flushErrLimit && bp.flushRunning {
			logger.GetGlobalLogger().Errorf("buffer pool: halting flusher after %d consecutive flush errors",
				bp.flushErrCount)
			done := bp.flushDone
			bp.flushRunning = false
			bp.flushDone = nil
			if done != nil {
				close(done)
			}
		}
	} else {
		bp.flushErrCount = 0 // reset on success
	}
	bp.flushMu.Unlock()
}

// PageCount returns the number of pages in the cache
func (bp *BufferPool) PageCount() int {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return len(bp.pages)
}

// SetFreePages replaces the free list with ids, the pages below
// AllocatedPageCount that no tree references. The engine computes it once
// the catalog has loaded every tree; pages must not be in use.
func (bp *BufferPool) SetFreePages(ids []uint32) error {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	free := make([]uint32, 0, len(ids))
	set := make(map[uint32]struct{}, len(ids))
	for _, id := range ids {
		if id == 0 || id >= bp.nextPageID {
			return fmt.Errorf("%w: free page %d outside 1..%d", ErrInvalidPageID, id, bp.nextPageID-1)
		}
		if _, dup := set[id]; dup {
			continue
		}
		if cached, ok := bp.pages[id]; ok && cached.IsPinned() {
			return fmt.Errorf("free page %d is pinned", id)
		}
		set[id] = struct{}{}
		free = append(free, id)
	}
	for _, id := range free {
		bp.dropCachedLocked(id)
	}
	bp.free, bp.freeSet = free, set
	return nil
}

// freePinWait bounds how long FreePage waits for a flush to unpin a page
// (doubling sleeps up to it, ~2 s in all).
const freePinWait = time.Second

// FreePage returns a page that its tree no longer references to the free
// list. Its cached copy, dirty or not, is discarded.
func (bp *BufferPool) FreePage(id uint32) error {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if id == 0 || id >= bp.nextPageID {
		return fmt.Errorf("%w: free page %d outside 1..%d", ErrInvalidPageID, id, bp.nextPageID-1)
	}
	if _, dup := bp.freeSet[id]; dup {
		return nil
	}
	// A flush (FlushAll, the background flusher) pins the dirty pages it
	// writes for the length of the write: wait it out rather than fail
	// the write that freed the page (a paged tree's merge, a dropped
	// scratch tree).
	for wait := time.Microsecond * 20; ; wait *= 2 {
		cached, ok := bp.pages[id]
		if !ok || !cached.IsPinned() {
			break
		}
		if wait > freePinWait {
			return fmt.Errorf("free page %d is pinned", id)
		}
		bp.mu.Unlock()
		time.Sleep(wait)
		bp.mu.Lock()
		if _, dup := bp.freeSet[id]; dup {
			return nil
		}
	}
	bp.dropCachedLocked(id)
	if bp.freeSet == nil {
		bp.freeSet = make(map[uint32]struct{})
	}
	bp.freeSet[id] = struct{}{}
	bp.free = append(bp.free, id)
	return nil
}

// FreePageCount returns the number of pages on the free list.
func (bp *BufferPool) FreePageCount() int {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return len(bp.free)
}

func (bp *BufferPool) dropCachedLocked(id uint32) {
	cached, ok := bp.pages[id]
	if !ok {
		return
	}
	if cached.lruElem != nil {
		bp.lru.Remove(cached.lruElem)
	}
	delete(bp.pages, id)
}

// AllocatedPageCount returns the number of page IDs allocated by this pool.
func (bp *BufferPool) AllocatedPageCount() uint32 {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.nextPageID
}
