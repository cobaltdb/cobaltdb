package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"hash/maphash"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

var (
	ErrKeyNotFound  = errors.New("key not found")
	ErrKeyExists    = errors.New("key already exists")
	ErrTreeFull     = errors.New("tree is full")
	ErrInvalidKey   = errors.New("invalid key")
	ErrInvalidValue = errors.New("invalid value")
	ErrKeyTooLong   = errors.New("key exceeds maximum length of 65535 bytes")
	ErrMemoryLimit  = errors.New("memory limit exceeded")
	// DefaultMemoryLimit is the memory limit of trees opened without one:
	// none. Trees hold their data in memory; evicting a value did not bound
	// memory (a flush and every read of an evicted key load the whole tree
	// from its pages again) and made trees past the old 256 MB default
	// unusable: each commit rewrote the whole tree to evict, so inserts
	// stalled at about 1.2 million rows, and each read of an evicted row
	// decoded the whole table.
	DefaultMemoryLimit = int64(0)
	MaxKeyLength       = 65535 // uint16 max - serialization limit
)

// lruTimestamp is a monotonic counter used for LRU ordering.
// It replaces time.Now().UnixNano() to avoid the overhead of reading
// the system clock on every insert.
var lruTimestamp atomic.Int64

// Number of shards for memStorage. Must be a power of two.
const numShards = 256

var hashSeed = maphash.MakeSeed()

func shardIndex(key string) int {
	idx := maphash.String(hashSeed, key) & uint64(numShards-1)
	return int(idx) // #nosec G115 - idx is masked to [0, numShards).
}

func checkedUint16Len(n int, name string) (uint16, error) {
	if n < 0 || n > 1<<16-1 {
		return 0, fmt.Errorf("%s exceeds uint16: %d", name, n)
	}
	return uint16(n), nil // #nosec G115 - range checked above.
}

// lruEntry tracks memory usage for LRU eviction. It acts as an intrusive
// doubly-linked list node, eliminating the separate list.Element allocation
// that container/list required.
type lruEntry struct {
	key       string
	size      int64
	timestamp int64 // monotonic counter for cross-shard eviction comparison
	next      *lruEntry
	prev      *lruEntry
}

// lruList is a simple doubly-linked list of lruEntry nodes.
type lruList struct {
	head *lruEntry
	tail *lruEntry
}

func (l *lruList) PushFront(e *lruEntry) {
	e.next = l.head
	e.prev = nil
	if l.head != nil {
		l.head.prev = e
	}
	l.head = e
	if l.tail == nil {
		l.tail = e
	}
}

func (l *lruList) Remove(e *lruEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		l.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		l.tail = e.prev
	}
	e.next = nil
	e.prev = nil
}

func (l *lruList) MoveToFront(e *lruEntry) {
	l.Remove(e)
	l.PushFront(e)
}

func (l *lruList) Back() *lruEntry {
	return l.tail
}

func (l *lruList) Init() {
	l.head = nil
	l.tail = nil
}

func (l *lruList) Len() int {
	n := 0
	for e := l.head; e != nil; e = e.next {
		n++
	}
	return n
}

// btreeShard holds a partition of the in-memory key space with its own lock.
type btreeShard struct {
	mu      sync.RWMutex
	data    map[string][]byte
	evicted map[string]bool
	lruMu   sync.Mutex
	lruList lruList
	lruMap  map[string]*lruEntry
	// hist holds the values writes replaced while a snapshot was open
	// (snapshot.go).
	hist map[string][]histEntry
}

// BTree represents a disk-based B+Tree index using a hybrid approach:
// - Each table has its own BTree instance
// - Data is stored as key-value pairs in pages managed by the buffer pool
// - The BTree maintains an in-memory sorted structure that flushes to disk pages
// - Multi-page overflow: data exceeding one page spills to linked overflow pages
//
// Concurrency: memStorage is sharded into numShards (256) independently locked
// partitions so concurrent writes to different keys (or even the same shard)
// can proceed in parallel.  A single flushMu serializes flushInternal calls,
// and each shard's lruMu protects its LRU structures.

var crc64Table = crc64.MakeTable(crc64.ISO)

// flushTestPanicHook, when non-nil, is invoked at the start of the snapshot
// loop in flushLocked. It exists solely to allow tests to inject a panic at
// the boundary where the dirty flag has been cleared but the snapshot maps
// have not yet been populated, so the dirty-restore defer can be exercised.
// Production builds never set this; tests opt in explicitly.
var flushTestPanicHook func()

type BTree struct {
	// private: a transaction's own scratch tree (NewPrivateBTree), whose
	// writes the write observer (replication) never sees.
	private        bool
	observers      atomic.Pointer[[]treeObserver] // AddWriteObserver (write_observer.go)
	flushMu        sync.Mutex                     // serializes flushInternal and eviction flush
	rootPageID     uint32
	pool           *storage.BufferPool
	order          int
	loadErr        error
	shards         *[numShards]btreeShard // nil for paged trees (~20 KiB saved per tree)
	dirty          int32                  // atomic: 0 or 1
	overflowPages  []uint32               // IDs of overflow (data) pages used by this tree
	dirPages       []uint32               // v2 format: directory pages listing overflowPages
	lastPageHashes []uint64               // hashes of page content from last flush
	flushBuf       *bytes.Buffer          // reusable serialization buffer (protected by flushMu)
	lastFlushLen   int                    // size of the last serialization (protected by flushMu)
	flushedBytes   atomic.Int64           // lastFlushLen for readers without flushMu (SerializedBytes)

	// Memory management
	memoryLimit int64 // atomic
	// lruOn reports whether the shards' LRU lists track keys: only trees
	// with a memory limit evict, and the lists cost about 200 bytes per
	// key and a lock on every read.
	lruOn      atomic.Bool
	memoryUsed int64 // atomic
	keyCount   int64 // atomic: logical size (data + evicted)

	// sortedKeys holds every key (data + evicted) sorted, for range scans.
	sortedKeys keyOrder
	// mvcc tracks open snapshots (snapshot.go).
	mvcc mvccState
	// paged holds the entries in node pages instead of the shards
	// (btree_paged.go); phist is its snapshot history, guarded by its latch.
	paged       *pagedTree
	phist       map[string][]histEntry
	phistGen    uint64 // bumped under paged.mu whenever phist changes; lets pagedSnapshotIterator cache sorted override keys
	lastFlushTS int64  // atomic: lruTimestamp horizon covered by the last successful flush
}

// usablePageSize is the space available for data in each page (after header)
const usablePageSize = storage.PageSize - storage.PageHeaderSize

// Root page formats.
//
// legacy v1 (read only): [count u32][overflowCount u32][overflow page IDs
// u32...][data...] with the serialized entries continuing across the
// overflow pages. It carries no checksum, so flipped bits on disk came back
// as silently changed rows (P4).
//
// v1c: [count u32][rootFormatV1C u32][overflowCount u32][dataLen u32]
// [crc u32][overflow page IDs u32...][data...]. The ID list has to fit in the
// root page, which limits v1c to about 4 MiB serialized.
//
// v2 (written only when v1c cannot hold the ID list):
// [count u32][rootFormatV2 u32][dirCount u32][dataLen u64][crc u32]
// [dir page IDs u32...]. Each directory page holds [n u32][data page IDs
// u32...]; the serialized entries fill the data pages in order and dataLen
// bounds them. This lifts the limit to about 4 GiB per tree.
//
// crc is CRC-32C over the entry count and the serialized entries, verified
// on every read. The format markers sit where legacy v1 keeps its overflow
// count; any value above maxLegacyOverflowPages is invalid there, so a
// marker cannot be misread, and older binaries reject the new formats as
// corrupt rather than misreading them.
const (
	rootFormatV1C          = 0x7C0B7001
	rootFormatV2           = 0x7C0B7002
	rootV1CHeaderSize      = 20
	rootV2HeaderSize       = 24
	maxLegacyOverflowPages = (usablePageSize - 8) / 4
	// maxOverflowPages is the largest overflow-page ID list a v1c root holds.
	maxOverflowPages = (usablePageSize - rootV1CHeaderSize) / 4
	maxV2DirPages    = (usablePageSize - rootV2HeaderSize) / 4
	idsPerDirPage    = (usablePageSize - 4) / 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrTreeChecksum reports a tree whose stored bytes do not match their
// checksum: the data file was damaged after it was written.
var ErrTreeChecksum = errors.New("btree checksum mismatch")

func treeChecksum(count uint32, data []byte) uint32 {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], count)
	return crc32.Update(crc32.Checksum(b[:], castagnoli), castagnoli, data)
}

// readSerialized reads the tree's serialized entries from its root page in
// either format, returning the entry count, the entry bytes, and the data
// and directory page IDs.
func (t *BTree) readSerialized() (count uint32, data []byte, dataPages, dirPages []uint32, err error) {
	root, err := t.pool.GetPage(t.rootPageID)
	if err != nil {
		return 0, nil, nil, nil, fmt.Errorf("failed to load root page %d: %w", t.rootPageID, err)
	}
	defer t.pool.Unpin(root)

	pageData := root.Data()[storage.PageHeaderSize:]
	count = binary.LittleEndian.Uint32(pageData[0:4])
	format := binary.LittleEndian.Uint32(pageData[4:8])
	// Checksummed roots are verified even when empty, so a damaged count
	// cannot turn a populated tree into an empty one.
	if count == 0 && format != rootFormatV1C && format != rootFormatV2 {
		return 0, nil, nil, nil, nil
	}
	readPage := func(id uint32) ([]byte, error) {
		pg, err := t.pool.GetPage(id)
		if err != nil {
			return nil, err
		}
		defer t.pool.Unpin(pg)
		return append([]byte(nil), pg.Data()[storage.PageHeaderSize:]...), nil
	}

	verify := func(data []byte, stored uint32) error {
		if treeChecksum(count, data) != stored {
			return fmt.Errorf("%w: root page %d", ErrTreeChecksum, t.rootPageID)
		}
		return nil
	}

	if format == rootFormatV1C {
		overflowCount := binary.LittleEndian.Uint32(pageData[8:12])
		dataLen := binary.LittleEndian.Uint32(pageData[12:16])
		stored := binary.LittleEndian.Uint32(pageData[16:20])
		if overflowCount > maxOverflowPages {
			return 0, nil, nil, nil, fmt.Errorf("corrupt root page %d: %d overflow pages exceed %d", t.rootPageID, overflowCount, maxOverflowPages)
		}
		headerSize := rootV1CHeaderSize + 4*int(overflowCount)
		if uint64(dataLen) > uint64(len(pageData)-headerSize)+uint64(overflowCount)*usablePageSize {
			return 0, nil, nil, nil, fmt.Errorf("corrupt root page %d: data length %d exceeds its pages", t.rootPageID, dataLen)
		}
		dataPages = make([]uint32, overflowCount)
		for i := range dataPages {
			off := rootV1CHeaderSize + 4*i
			dataPages[i] = binary.LittleEndian.Uint32(pageData[off : off+4])
		}
		data = make([]byte, 0, dataLen)
		data = append(data, pageData[headerSize:]...)
		for _, id := range dataPages {
			b, err := readPage(id)
			if err != nil {
				return 0, nil, nil, nil, fmt.Errorf("failed to load overflow page %d: %w", id, err)
			}
			data = append(data, b...)
		}
		data = data[:dataLen]
		if err := verify(data, stored); err != nil {
			return 0, nil, nil, nil, err
		}
		return count, data, dataPages, nil, nil
	}

	if format != rootFormatV2 {
		headerSize := 8 + 4*int(format)
		if headerSize > len(pageData) {
			return 0, nil, nil, nil, fmt.Errorf("corrupt root page %d: header size %d exceeds page data %d", t.rootPageID, headerSize, len(pageData))
		}
		dataPages = make([]uint32, format)
		for i := range dataPages {
			off := 8 + 4*i
			dataPages[i] = binary.LittleEndian.Uint32(pageData[off : off+4])
		}
		data = append(data, pageData[headerSize:]...)
		for _, id := range dataPages {
			b, err := readPage(id)
			if err != nil {
				return 0, nil, nil, nil, fmt.Errorf("failed to load overflow page %d: %w", id, err)
			}
			data = append(data, b...)
		}
		return count, data, dataPages, nil, nil
	}

	dirCount := binary.LittleEndian.Uint32(pageData[8:12])
	dataLen := binary.LittleEndian.Uint64(pageData[12:20])
	stored := binary.LittleEndian.Uint32(pageData[20:24])
	if dirCount > maxV2DirPages {
		return 0, nil, nil, nil, fmt.Errorf("corrupt root page %d: %d directory pages exceed %d", t.rootPageID, dirCount, maxV2DirPages)
	}
	if dataLen > uint64(dirCount)*idsPerDirPage*usablePageSize {
		return 0, nil, nil, nil, fmt.Errorf("corrupt root page %d: data length %d exceeds directory capacity", t.rootPageID, dataLen)
	}
	dirPages = make([]uint32, dirCount)
	for i := range dirPages {
		off := rootV2HeaderSize + 4*i
		dirPages[i] = binary.LittleEndian.Uint32(pageData[off : off+4])
	}
	for _, dirID := range dirPages {
		dir, err := readPage(dirID)
		if err != nil {
			return 0, nil, nil, nil, fmt.Errorf("failed to load directory page %d: %w", dirID, err)
		}
		n := binary.LittleEndian.Uint32(dir[0:4])
		if n > idsPerDirPage {
			return 0, nil, nil, nil, fmt.Errorf("corrupt directory page %d: %d entries", dirID, n)
		}
		for i := uint32(0); i < n; i++ {
			off := 4 + 4*int(i)
			dataPages = append(dataPages, binary.LittleEndian.Uint32(dir[off:off+4]))
		}
	}
	data = make([]byte, 0, dataLen)
	for _, id := range dataPages {
		b, err := readPage(id)
		if err != nil {
			return 0, nil, nil, nil, fmt.Errorf("failed to load overflow page %d: %w", id, err)
		}
		data = append(data, b...)
	}
	if uint64(len(data)) < dataLen {
		return 0, nil, nil, nil, fmt.Errorf("corrupt root page %d: %d data bytes for declared length %d", t.rootPageID, len(data), dataLen)
	}
	data = data[:dataLen]
	if err := verify(data, stored); err != nil {
		return 0, nil, nil, nil, err
	}
	return count, data, dataPages, dirPages, nil
}

// NewBTree creates a new B+Tree with default memory limit
func NewBTree(pool *storage.BufferPool) (*BTree, error) {
	return NewBTreeWithLimit(pool, DefaultMemoryLimit)
}

// NewBTreeWithLimit creates a new B+Tree with a specified memory limit
// limit: maximum memory in bytes (0 = unlimited)
func NewBTreeWithLimit(pool *storage.BufferPool, limit int64) (*BTree, error) {
	if pagedTrees.Load() {
		p, err := newPagedTree(pool)
		if err != nil {
			return nil, err
		}
		if err := registerTree(pool, p.header); err != nil {
			return nil, fmt.Errorf("failed to register tree %d: %w", p.header, err)
		}
		return &BTree{rootPageID: p.header, pool: pool, paged: p}, nil
	}
	rootPage, err := pool.NewPage(storage.PageTypeLeaf)
	if err != nil {
		return nil, fmt.Errorf("failed to create root page: %w", err)
	}
	defer pool.Unpin(rootPage)

	t := &BTree{
		rootPageID: rootPage.ID(),
		pool:       pool,
		order:      100,
		shards:     new([numShards]btreeShard),
		flushBuf:   new(bytes.Buffer),
	}
	atomic.StoreInt64(&t.memoryLimit, limit)
	t.lruOn.Store(limit > 0)
	for i := range t.shards {
		// No size hints: 256 shards with room for 64 entries each made
		// an empty tree ~2 MB, and a schema of 800 tables and indexes
		// 1.4 GB (TestEmptyTreesAreSmall).
		t.shards[i].data = make(map[string][]byte)
		t.shards[i].evicted = make(map[string]bool)
		t.shards[i].lruMap = make(map[string]*lruEntry)
	}
	return t, nil
}

// NewTransientBTree creates an in-memory tree that is never written to the
// file and takes no page (a foreign table materialized for one scan), even
// when new trees are paged.
func NewTransientBTree(pool *storage.BufferPool) *BTree {
	t := &BTree{pool: pool, order: 100, shards: new([numShards]btreeShard), flushBuf: new(bytes.Buffer)}
	for i := range t.shards {
		t.shards[i].data = make(map[string][]byte)
		t.shards[i].evicted = make(map[string]bool)
		t.shards[i].lruMap = make(map[string]*lruEntry)
	}
	return t
}

// OpenBTree opens an existing B+Tree with the given root page ID
func OpenBTree(pool *storage.BufferPool, rootPageID uint32) *BTree {
	return OpenBTreeWithLimit(pool, rootPageID, DefaultMemoryLimit)
}

// OpenBTreeStrict opens an existing B+Tree and returns load errors to callers.
func OpenBTreeStrict(pool *storage.BufferPool, rootPageID uint32) (*BTree, error) {
	return OpenBTreeWithLimitStrict(pool, rootPageID, DefaultMemoryLimit)
}

// OpenBTreeWithLimit opens an existing B+Tree with a specified memory limit
func OpenBTreeWithLimit(pool *storage.BufferPool, rootPageID uint32, limit int64) *BTree {
	t, _ := OpenBTreeWithLimitStrict(pool, rootPageID, limit)
	return t
}

// OpenBTreeWithLimitStrict opens an existing B+Tree with a specified memory
// limit and returns any page load error instead of only creating an empty tree.
func OpenBTreeWithLimitStrict(pool *storage.BufferPool, rootPageID uint32, limit int64) (*BTree, error) {
	if pg, err := pool.GetPage(rootPageID); err == nil {
		paged := isPagedHeader(pg.Data())
		pool.Unpin(pg)
		if paged {
			p, err := openPagedTree(pool, rootPageID)
			if err != nil {
				t := &BTree{rootPageID: rootPageID, pool: pool, loadErr: err}
				return t, fmt.Errorf("failed to open B+Tree %d: %w", rootPageID, err)
			}
			return &BTree{rootPageID: rootPageID, pool: pool, paged: p}, nil
		}
		if pagedTrees.Load() {
			return convertLegacyTree(pool, rootPageID)
		}
	}
	t := &BTree{
		rootPageID: rootPageID,
		pool:       pool,
		order:      100,
		shards:     new([numShards]btreeShard),
		flushBuf:   new(bytes.Buffer),
	}
	atomic.StoreInt64(&t.memoryLimit, limit)
	t.lruOn.Store(limit > 0)
	for i := range t.shards {
		// No size hints: 256 shards with room for 64 entries each made
		// an empty tree ~2 MB, and a schema of 800 tables and indexes
		// 1.4 GB (TestEmptyTreesAreSmall).
		t.shards[i].data = make(map[string][]byte)
		t.shards[i].evicted = make(map[string]bool)
		t.shards[i].lruMap = make(map[string]*lruEntry)
	}
	if err := t.loadFromPages(); err != nil {
		t.loadErr = err
		return t, fmt.Errorf("failed to load B+Tree pages for root %d: %w", rootPageID, err)
	}
	return t, nil
}

// convertLegacyTree opens a tree stored in a legacy format (v1, v1c, v2: a
// serialization of all its entries) as a paged tree: the entries are read,
// the root page becomes the paged header (its ID, which the catalog
// records, stays the tree's), the old data and directory pages are freed
// and the entries inserted in key order. The writes go through the buffer
// pool and the rollback journal like any other: a crash before the next
// checkpoint leaves the legacy image, which the next open converts again.
func convertLegacyTree(pool *storage.BufferPool, rootPageID uint32) (*BTree, error) {
	legacy := &BTree{rootPageID: rootPageID, pool: pool}
	_, _, dataPages, dirPages, err := legacy.readSerialized()
	if err == nil {
		var entries map[string][]byte
		if entries, err = legacy.readKVFromPages(); err == nil {
			var p *pagedTree
			if p, err = newPagedTreeAt(pool, rootPageID); err == nil {
				for _, id := range append(dataPages, dirPages...) {
					_ = pool.FreePage(id) // the entries are in memory now
				}
				err = p.bulkInsert(entries)
				if err == nil {
					return &BTree{rootPageID: rootPageID, pool: pool, paged: p}, nil
				}
			}
		}
	}
	t := &BTree{rootPageID: rootPageID, pool: pool, loadErr: err}
	return t, fmt.Errorf("failed to convert B+Tree %d to the paged format: %w", rootPageID, err)
}

// LoadError returns any error encountered while opening an existing tree.
func (t *BTree) LoadError() error {
	if t == nil {
		return nil
	}
	return t.loadErr
}

// loadFromPages loads serialized key-value pairs from root + overflow pages into shards
func (t *BTree) loadFromPages() error {
	totalCount, allData, dataPages, dirPages, err := t.readSerialized()
	if err != nil {
		return err
	}
	if totalCount == 0 {
		return nil
	}
	t.overflowPages = dataPages
	t.dirPages = dirPages

	const minSerializedEntrySize = 2 + 4 // keyLen uint16 + valLen uint32
	maxPossibleEntries := len(allData) / minSerializedEntrySize
	if int64(totalCount) > int64(maxPossibleEntries) {
		return fmt.Errorf("corrupt root page %d: entry count %d exceeds maximum possible entries %d for %d bytes", t.rootPageID, totalCount, maxPossibleEntries, len(allData))
	}

	// Pre-size shard maps to eliminate growth allocations during load.
	perShard := int(totalCount)/numShards + 1
	for i := range t.shards {
		t.shards[i].data = make(map[string][]byte, perShard)
	}

	offset := 0
	loadedCount := int64(0)
	lru := t.lruOn.Load()
	for i := uint32(0); i < totalCount; i++ {
		if offset+2 > len(allData) {
			return fmt.Errorf("corrupt root page %d: truncated key length for entry %d", t.rootPageID, i)
		}
		keyLen := int(binary.LittleEndian.Uint16(allData[offset : offset+2]))
		offset += 2
		if keyLen == 0 {
			return fmt.Errorf("corrupt root page %d: empty key for entry %d", t.rootPageID, i)
		}
		if offset+keyLen > len(allData) {
			return fmt.Errorf("corrupt root page %d: key length %d for entry %d exceeds remaining data %d", t.rootPageID, keyLen, i, len(allData)-offset)
		}
		key := make([]byte, keyLen)
		copy(key, allData[offset:offset+keyLen])
		offset += keyLen
		if offset+4 > len(allData) {
			return fmt.Errorf("corrupt root page %d: truncated value length for entry %d", t.rootPageID, i)
		}
		valLen := int(binary.LittleEndian.Uint32(allData[offset : offset+4]))
		offset += 4
		if offset+valLen > len(allData) {
			return fmt.Errorf("corrupt root page %d: value length %d for entry %d exceeds remaining data %d", t.rootPageID, valLen, i, len(allData)-offset)
		}
		val := make([]byte, valLen)
		copy(val, allData[offset:offset+valLen])
		offset += valLen

		keyStr := string(key)
		sh := &t.shards[shardIndex(keyStr)]
		sh.data[keyStr] = val
		size := int64(len(keyStr) + len(val))
		if lru {
			entry := &lruEntry{
				key:       keyStr,
				size:      size,
				timestamp: lruTimestamp.Add(1),
			}
			sh.lruList.PushFront(entry)
			sh.lruMap[keyStr] = entry
		}
		loadedCount++
		atomic.AddInt64(&t.memoryUsed, size)
	}
	atomic.StoreInt64(&t.keyCount, loadedCount)
	atomic.StoreInt64(&t.lastFlushTS, lruTimestamp.Load())
	if limit := atomic.LoadInt64(&t.memoryLimit); limit > 0 && atomic.LoadInt64(&t.memoryUsed) > limit {
		if err := t.evictToMakeSpace(0); err != nil {
			return fmt.Errorf("enforce memory limit while loading root page %d: %w", t.rootPageID, err)
		}
	}
	return nil
}

// readKVFromPagesForRead is readKVFromPages for the read paths (Get and Scan
// of evicted keys). A flush rewrites the pages in place, so reading them
// concurrently could mix old and new pages; serialize with flushes.
func (t *BTree) readKVFromPagesForRead() (map[string][]byte, error) {
	t.flushMu.Lock()
	defer t.flushMu.Unlock()
	return t.readKVFromPages()
}

// readKVFromPages reads all key-value pairs from disk pages without modifying
// tree state. Callers hold flushMu (see readKVFromPagesForRead).
func (t *BTree) readKVFromPages() (map[string][]byte, error) {
	result := make(map[string][]byte)
	totalCount, allData, _, _, err := t.readSerialized()
	if err != nil {
		return result, err
	}
	if totalCount == 0 {
		return result, nil
	}

	const minSerializedEntrySize = 2 + 4 // keyLen uint16 + valLen uint32
	maxPossibleEntries := len(allData) / minSerializedEntrySize
	if int64(totalCount) > int64(maxPossibleEntries) {
		return result, fmt.Errorf("corrupt root page %d: entry count %d exceeds maximum possible entries %d for %d bytes", t.rootPageID, totalCount, maxPossibleEntries, len(allData))
	}

	offset := 0
	for i := uint32(0); i < totalCount; i++ {
		if offset+2 > len(allData) {
			return result, fmt.Errorf("corrupt root page %d: truncated key length for entry %d", t.rootPageID, i)
		}
		keyLen := int(binary.LittleEndian.Uint16(allData[offset : offset+2]))
		offset += 2
		if keyLen == 0 {
			return result, fmt.Errorf("corrupt root page %d: empty key for entry %d", t.rootPageID, i)
		}
		if offset+keyLen > len(allData) {
			return result, fmt.Errorf("corrupt root page %d: key length %d for entry %d exceeds remaining data %d", t.rootPageID, keyLen, i, len(allData)-offset)
		}
		key := string(allData[offset : offset+keyLen])
		offset += keyLen
		if offset+4 > len(allData) {
			return result, fmt.Errorf("corrupt root page %d: truncated value length for entry %d", t.rootPageID, i)
		}
		valLen := int(binary.LittleEndian.Uint32(allData[offset : offset+4]))
		offset += 4
		if offset+valLen > len(allData) {
			return result, fmt.Errorf("corrupt root page %d: value length %d for entry %d exceeds remaining data %d", t.rootPageID, valLen, i, len(allData)-offset)
		}
		val := make([]byte, valLen)
		copy(val, allData[offset:offset+valLen])
		offset += valLen

		result[key] = val
	}
	return result, nil
}

// RootPageID returns the root page ID of the tree
func (t *BTree) RootPageID() uint32 {
	return t.rootPageID
}

// SetMemoryLimit sets the memory limit for the BTree (0 = unlimited). The
// first limit starts LRU tracking of the keys already in memory.
func (t *BTree) SetMemoryLimit(limit int64) {
	if t.paged != nil {
		return // the buffer pool bounds a paged tree's memory
	}
	if limit > 0 && !t.lruOn.Load() {
		t.enableLRU()
	}
	atomic.StoreInt64(&t.memoryLimit, limit)
}

// enableLRU starts LRU tracking. Writes see the flag under their shard
// lock, so a key is either added here or by its write, never both.
func (t *BTree) enableLRU() {
	t.lruOn.Store(true)
	for i := range t.shards {
		sh := &t.shards[i]
		sh.mu.Lock()
		sh.lruMu.Lock()
		for k, v := range sh.data {
			if _, ok := sh.lruMap[k]; ok {
				continue
			}
			entry := &lruEntry{key: k, size: int64(len(k) + len(v)), timestamp: lruTimestamp.Add(1)}
			sh.lruList.PushFront(entry)
			sh.lruMap[k] = entry
		}
		sh.lruMu.Unlock()
		sh.mu.Unlock()
	}
}

// MemoryLimit returns the current memory limit
func (t *BTree) MemoryLimit() int64 {
	return atomic.LoadInt64(&t.memoryLimit)
}

// MemoryUsed returns the current memory usage
func (t *BTree) MemoryUsed() int64 {
	return atomic.LoadInt64(&t.memoryUsed)
}

// Get retrieves a value by key
func (t *BTree) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrInvalidKey
	}
	return t.GetString(string(key))
}

// GetMany returns the values of keys (nil for an absent key). A paged
// tree reads keys in order through a leaf cursor, so a sorted list of
// neighbors (an index's candidates, a primary-key range) costs one
// descent per leaf instead of one per key; any order is correct.
func (t *BTree) GetMany(keys []string) ([][]byte, error) {
	if t.loadErr != nil {
		return nil, t.loadErr
	}
	if snap := t.boundSnapshot(); snap != nil && t.paged != nil {
		return snap.pagedGetMany(keys)
	}
	if t.paged != nil {
		bk := make([][]byte, len(keys))
		for i, k := range keys {
			if len(k) == 0 {
				return nil, ErrInvalidKey
			}
			bk[i] = []byte(k)
		}
		return t.paged.getMany(bk)
	}
	vals := make([][]byte, len(keys))
	for i, k := range keys {
		v, err := t.GetString(k)
		switch {
		case err == nil:
			vals[i] = v
		case errors.Is(err, ErrKeyNotFound):
		default:
			return nil, err
		}
	}
	return vals, nil
}

// GetString is identical to Get but accepts a string key, avoiding an
// allocation when the caller already holds the key as a string.
func (t *BTree) GetString(keyStr string) ([]byte, error) {
	if len(keyStr) == 0 {
		return nil, ErrInvalidKey
	}
	if t.loadErr != nil {
		// A tree that failed to load must not masquerade as an empty tree.
		return nil, t.loadErr
	}
	if s := t.boundSnapshot(); s != nil {
		return s.get(keyStr)
	}
	if t.paged != nil {
		return t.paged.Get([]byte(keyStr))
	}

	sh := &t.shards[shardIndex(keyStr)]
	sh.mu.RLock()
	val, ok := sh.data[keyStr]
	if ok {
		result := make([]byte, len(val))
		copy(result, val)
		sh.mu.RUnlock()

		if t.lruOn.Load() {
			sh.lruMu.Lock()
			if entry, ok := sh.lruMap[keyStr]; ok {
				// MoveToFront removes the entry itself; an extra Remove first
				// would run Remove twice on a detached node and reset the
				// list's head/tail, orphaning every other entry in the shard.
				sh.lruList.MoveToFront(entry)
			}
			sh.lruMu.Unlock()
		}
		return result, nil
	}

	if sh.evicted[keyStr] {
		sh.mu.RUnlock()
		diskData, err := t.readKVFromPagesForRead()
		if err != nil {
			return nil, err
		}
		if val, ok := diskData[keyStr]; ok {
			result := make([]byte, len(val))
			copy(result, val)
			return result, nil
		}
		return nil, ErrKeyNotFound
	}

	sh.mu.RUnlock()
	return nil, ErrKeyNotFound
}

// Put inserts or updates a key-value pair
func (t *BTree) Put(key, value []byte) error {
	return t.PutString(string(key), value)
}

// PutString is identical to Put but accepts a string key, avoiding an
// unnecessary []byte→string conversion when the caller already has a string.
func (t *BTree) PutString(keyCopy string, value []byte) error {
	if len(keyCopy) == 0 {
		return ErrInvalidKey
	}
	if len(keyCopy) > MaxKeyLength {
		return ErrKeyTooLong
	}
	if len(value) == 0 {
		return ErrInvalidValue
	}

	valCopy := getValueBuf(len(value))
	copy(valCopy, value)
	if err := t.putStringInternal(keyCopy, valCopy); err != nil {
		return err
	}
	if t.observed() {
		t.observeWrite(keyCopy, valCopy, false)
	}
	return nil
}

// PutStringNoCopy inserts or updates a key-value pair without copying the
// value slice. The caller must ensure the value slice is not modified after
// this call, as the B-tree takes ownership of it.
func (t *BTree) PutStringNoCopy(keyCopy string, value []byte) error {
	if len(keyCopy) == 0 {
		return ErrInvalidKey
	}
	if len(keyCopy) > MaxKeyLength {
		return ErrKeyTooLong
	}
	if len(value) == 0 {
		return ErrInvalidValue
	}

	if err := t.putStringInternal(keyCopy, value); err != nil {
		return err
	}
	if t.observed() {
		t.observeWrite(keyCopy, value, false)
	}
	return nil
}

var lruEntryPool sync.Pool

// valueBufPool recycles small buffers for B-tree values, eliminating one heap
// allocation per insert for values up to 128 bytes. We store *valueBuf (a
// single pointer) instead of []byte so the sync.Pool interface boxing is free.
type valueBuf struct {
	b [128]byte
}

var valueBufPool sync.Pool

func init() {
	// Seed the pool so the hot insert path never allocates an lruEntry.
	for i := 0; i < 1024; i++ {
		lruEntryPool.Put(&lruEntry{})
	}
}

// getValueBuf returns a []byte of length n. For n <= 128 it draws from a
// batch-allocated pool (one make([]valueBuf, 64) serves 64 inserts), keeping
// the effective allocation rate at ~1/64 per small value.
func getValueBuf(n int) []byte {
	if n > 128 {
		return make([]byte, n)
	}
	if v := valueBufPool.Get(); v != nil {
		buf := v.(*valueBuf)
		return buf.b[:n]
	}
	const batchSize = 64
	batch := make([]valueBuf, batchSize)
	for i := 1; i < batchSize; i++ {
		valueBufPool.Put(&batch[i])
	}
	return batch[0].b[:n]
}

func (t *BTree) putStringInternal(keyCopy string, value []byte) error {
	if t.loadErr != nil {
		// Never write into (and later flush over) a tree whose on-disk state
		// could not be loaded — flushing would overwrite the existing root
		// with only the new data, silently discarding everything else.
		return t.loadErr
	}
	if t.paged != nil {
		return t.paged.Put([]byte(keyCopy), value, t)
	}
	newSize := int64(len(keyCopy) + len(value))

	sh := &t.shards[shardIndex(keyCopy)]

	for {
		sh.mu.Lock()

		oldSize := int64(0)
		if oldVal, exists := sh.data[keyCopy]; exists {
			oldSize = int64(len(keyCopy) + len(oldVal))
		}
		delta := newSize - oldSize

		limit := atomic.LoadInt64(&t.memoryLimit)
		if limit > 0 && atomic.LoadInt64(&t.memoryUsed)+delta > limit {
			sh.mu.Unlock()
			if err := t.evictToMakeSpace(delta); err != nil {
				return err
			}
			continue
		}

		wasEvicted := sh.evicted[keyCopy]
		delete(sh.evicted, keyCopy)
		var oldEntry *lruEntry
		if oldVal, exists := sh.data[keyCopy]; t.mvcc.active.Load() != 0 || sh.hist != nil {
			t.recordHistLocked(sh, keyCopy, oldVal, exists)
		}
		if oldVal, exists := sh.data[keyCopy]; exists {
			atomic.AddInt64(&t.memoryUsed, -int64(len(keyCopy)+len(oldVal)))
			sh.lruMu.Lock()
			if entry, ok := sh.lruMap[keyCopy]; ok {
				sh.lruList.Remove(entry)
				delete(sh.lruMap, keyCopy)
				oldEntry = entry
			}
			sh.lruMu.Unlock()
		} else if !wasEvicted {
			atomic.AddInt64(&t.keyCount, 1)
			if t.sortedKeys.on.Load() {
				t.sortedKeys.insert(keyCopy)
			}
		}
		sh.data[keyCopy] = value
		atomic.AddInt64(&t.memoryUsed, newSize)
		atomic.StoreInt32(&t.dirty, 1)
		if !t.lruOn.Load() {
			sh.mu.Unlock()
			return nil
		}

		sh.lruMu.Lock()
		var entry *lruEntry
		if oldEntry != nil {
			entry = oldEntry
		} else if v := lruEntryPool.Get(); v != nil {
			entry = v.(*lruEntry)
		} else {
			// Batch-allocate entries to amortize the per-insert allocation.
			// One make([]lruEntry, 64) is counted as a single alloc by the
			// profiler, dropping the effective LRU entry alloc rate to ~1/64.
			batch := make([]lruEntry, 64)
			for i := 1; i < len(batch); i++ {
				lruEntryPool.Put(&batch[i])
			}
			entry = &batch[0]
		}
		entry.key = keyCopy
		entry.size = newSize
		entry.timestamp = lruTimestamp.Add(1)
		entry.next = nil
		entry.prev = nil
		sh.lruList.PushFront(entry)
		sh.lruMap[keyCopy] = entry
		sh.lruMu.Unlock()

		sh.mu.Unlock()
		return nil
	}
}

// PutBatch inserts or updates multiple key-value pairs.  It groups keys by
// shard, acquires shard locks in deterministic order to avoid deadlock, and
// applies writes atomically with respect to memory-limit failures.
func (t *BTree) PutBatch(keys [][]byte, values [][]byte) error {
	if err := t.putBatchInternal(keys, values); err != nil {
		return err
	}
	if t.observed() {
		for i := range keys {
			t.observeWrite(string(keys[i]), values[i], false)
		}
	}
	return nil
}

func (t *BTree) putBatchInternal(keys [][]byte, values [][]byte) error {
	if len(keys) != len(values) {
		return errors.New("key and value count mismatch")
	}
	if len(keys) == 0 {
		return nil
	}
	if t.loadErr != nil {
		return t.loadErr
	}

	for i, key := range keys {
		if len(key) == 0 {
			return ErrInvalidKey
		}
		if len(key) > MaxKeyLength {
			return ErrKeyTooLong
		}
		if len(values[i]) == 0 {
			return ErrInvalidValue
		}
	}
	if t.paged != nil {
		// Node pages copy what they store: the copies below (a batch's
		// keys and values again, 300 MB for a 1M row commit) are the
		// in-memory shards' own.
		return t.paged.PutBatch(keys, values, t)
	}
	keyCopies := make([]string, len(keys))
	valCopies := make([][]byte, len(keys))
	lastIndex := make(map[string]int, len(keys))
	for i, key := range keys {
		keyCopies[i] = string(key)
		lastIndex[keyCopies[i]] = i
		valCopies[i] = getValueBuf(len(values[i]))
		copy(valCopies[i], values[i])
	}

	// Group indices by shard.
	type shardWork struct {
		indices []int
	}
	shardWorks := make([]shardWork, numShards)
	for i, kc := range keyCopies {
		// Only the final write to each key contributes to the batch's size.
		if lastIndex[kc] != i {
			continue
		}
		idx := shardIndex(kc)
		shardWorks[idx].indices = append(shardWorks[idx].indices, i)
	}

	neededShards := make([]int, 0, numShards)
	for i, sw := range shardWorks {
		if len(sw.indices) > 0 {
			neededShards = append(neededShards, i)
		}
	}
	sort.Ints(neededShards)

	// Retry loop: compute delta, evict if needed, apply.
	for {
		for _, si := range neededShards {
			t.shards[si].mu.Lock()
		}

		var totalDelta int64
		for _, si := range neededShards {
			for _, idx := range shardWorks[si].indices {
				oldSize := int64(0)
				if oldVal, exists := t.shards[si].data[keyCopies[idx]]; exists {
					oldSize = int64(len(keyCopies[idx]) + len(oldVal))
				}
				totalDelta += int64(len(keyCopies[idx])+len(valCopies[idx])) - oldSize
			}
		}

		limit := atomic.LoadInt64(&t.memoryLimit)
		if limit > 0 && atomic.LoadInt64(&t.memoryUsed)+totalDelta > limit {
			for _, si := range neededShards {
				t.shards[si].mu.Unlock()
			}
			if err := t.evictToMakeSpace(totalDelta); err != nil {
				return err
			}
			continue
		}

		lru := t.lruOn.Load()
		for _, si := range neededShards {
			sh := &t.shards[si]
			sh.lruMu.Lock()
			for _, idx := range shardWorks[si].indices {
				kc := keyCopies[idx]
				vc := valCopies[idx]

				wasEvicted := sh.evicted[kc]
				delete(sh.evicted, kc)
				var oldEntry *lruEntry
				if oldVal, exists := sh.data[kc]; t.mvcc.active.Load() != 0 || sh.hist != nil {
					t.recordHistLocked(sh, kc, oldVal, exists)
				}
				if oldVal, exists := sh.data[kc]; exists {
					atomic.AddInt64(&t.memoryUsed, -int64(len(kc)+len(oldVal)))
					if entry, ok := sh.lruMap[kc]; ok {
						sh.lruList.Remove(entry)
						delete(sh.lruMap, kc)
						oldEntry = entry
					}
				} else if !wasEvicted {
					atomic.AddInt64(&t.keyCount, 1)
					if t.sortedKeys.on.Load() {
						t.sortedKeys.insert(kc)
					}
				}
				sh.data[kc] = vc
				atomic.AddInt64(&t.memoryUsed, int64(len(kc)+len(vc)))
				atomic.StoreInt32(&t.dirty, 1)
				if !lru {
					continue
				}

				// Reuse the removed node when updating an existing key, mirroring
				// the single-key path, to avoid an allocation per batch entry.
				// New entries draw from lruEntryPool (batch-allocating on miss)
				// exactly like putStringInternal.
				entry := oldEntry
				if entry == nil {
					if v := lruEntryPool.Get(); v != nil {
						entry = v.(*lruEntry)
					} else {
						batch := make([]lruEntry, 64)
						for i := 1; i < len(batch); i++ {
							lruEntryPool.Put(&batch[i])
						}
						entry = &batch[0]
					}
				}
				entry.key = kc
				entry.size = int64(len(kc) + len(vc))
				entry.timestamp = lruTimestamp.Add(1)
				entry.next = nil
				entry.prev = nil
				sh.lruList.PushFront(entry)
				sh.lruMap[kc] = entry
			}
			sh.lruMu.Unlock()
		}

		for _, si := range neededShards {
			t.shards[si].mu.Unlock()
		}
		return nil
	}
}

// DeleteBatch removes multiple keys in a single operation.
func (t *BTree) DeleteBatch(keys [][]byte) error {
	if err := t.deleteBatchInternal(keys); err != nil {
		return err
	}
	if t.observed() {
		for _, k := range keys {
			t.observeWrite(string(k), nil, true)
		}
	}
	return nil
}

func (t *BTree) deleteBatchInternal(keys [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	if t.loadErr != nil {
		return t.loadErr
	}

	if t.paged != nil {
		_, err := t.paged.DeleteBatch(keys, t)
		return err
	}
	keyCopies := make([]string, len(keys))
	for i, key := range keys {
		keyCopies[i] = string(key)
	}

	shardWorks := make([][]string, numShards)
	for _, kc := range keyCopies {
		idx := shardIndex(kc)
		shardWorks[idx] = append(shardWorks[idx], kc)
	}

	neededShards := make([]int, 0, numShards)
	for i, work := range shardWorks {
		if len(work) > 0 {
			neededShards = append(neededShards, i)
		}
	}
	sort.Ints(neededShards)

	for _, si := range neededShards {
		sh := &t.shards[si]
		sh.mu.Lock()
		sh.lruMu.Lock()
		for _, kc := range shardWorks[si] {
			present := false
			if val, exists := sh.data[kc]; exists {
				if t.mvcc.active.Load() != 0 || sh.hist != nil {
					t.recordHistLocked(sh, kc, val, true)
				}
				delete(sh.data, kc)
				atomic.AddInt64(&t.memoryUsed, -int64(len(kc)+len(val)))
				present = true
				if entry, ok := sh.lruMap[kc]; ok {
					sh.lruList.Remove(entry)
					// entry freed for GC
					delete(sh.lruMap, kc)
				}
			}
			if sh.evicted[kc] {
				delete(sh.evicted, kc)
				present = true
			}
			if present {
				atomic.AddInt64(&t.keyCount, -1)
				atomic.StoreInt32(&t.dirty, 1)
				if t.sortedKeys.on.Load() {
					t.sortedKeys.remove(kc)
				}
			}
		}
		sh.lruMu.Unlock()
		sh.mu.Unlock()
	}
	return nil
}

func (t *BTree) evictToMakeSpace(needed int64) error {
	limit := atomic.LoadInt64(&t.memoryLimit)
	if needed > limit {
		return ErrMemoryLimit
	}

	// If the tree is dirty, flush once before evicting multiple entries.
	// Previously we flushed inside the loop, which could flush the entire
	// tree on every single eviction when memory pressure was high.
	if atomic.LoadInt32(&t.dirty) != 0 {
		if err := t.flushInternal(); err != nil {
			return fmt.Errorf("failed to flush during eviction: %w", err)
		}
	}

	for atomic.LoadInt64(&t.memoryUsed)+needed > limit {
		// Find the globally oldest entry across all shard LRUs.
		type candidate struct {
			shardIdx int
			key      string
			ts       int64
		}
		var best *candidate
		for i := 0; i < numShards; i++ {
			sh := &t.shards[i]
			sh.lruMu.Lock()
			if entry := sh.lruList.Back(); entry != nil {
				if best == nil || entry.timestamp < best.ts {
					best = &candidate{shardIdx: i, key: entry.key, ts: entry.timestamp}
				}
			}
			sh.lruMu.Unlock()
		}
		if best == nil {
			break
		}

		sh := &t.shards[best.shardIdx]
		// The safe-to-evict decision must be made under flushMu: flushLocked
		// clears the dirty flag BEFORE taking its shard snapshots, so without
		// flushMu an in-flight flush opens a window where dirty==0 yet a value
		// newer than lastFlushTS exists only in memory. Evicting in that
		// window deletes the value before the flush snapshots its shard; the
		// flush then sees the key in `evicted`, merges the OLD disk value and
		// persists it — the newer write is lost durably (stale value
		// resurrected on the next read). Holding flushMu guarantees no flush
		// is in flight, so dirty==0 really means everything is on disk.
		t.flushMu.Lock()
		sh.lruMu.Lock()
		// Verify the back element is still the one we picked (or re-check).
		entry := sh.lruList.Back()
		if entry != nil &&
			entry.timestamp > atomic.LoadInt64(&t.lastFlushTS) &&
			atomic.LoadInt32(&t.dirty) != 0 {
			// This entry was written after the horizon covered by the last
			// flush, so its current value may exist only in memory. Re-flush
			// before evicting; evicting now would discard the only copy
			// (stale value or ErrKeyNotFound on the next read). If dirty==0
			// everything in memory is known to be on disk, so eviction is
			// safe regardless of the timestamp.
			sh.lruMu.Unlock()
			err := t.flushLocked()
			t.flushMu.Unlock()
			if err != nil {
				return fmt.Errorf("failed to flush during eviction: %w", err)
			}
			continue
		}
		if entry != nil {
			sh.lruList.Remove(entry)
			delete(sh.lruMap, entry.key)
			// entry freed for GC
		}
		sh.lruMu.Unlock()
		t.flushMu.Unlock()

		if entry == nil {
			continue // Another goroutine evicted it already; retry.
		}
		// Evict the data for the LRU node we actually removed (entry), NOT
		// best.key: a concurrent eviction on this shard may have changed which
		// node is at the back between picking `best` and re-locking, so
		// lruList.Back() can return a different node. Using best.key here would
		// delete the wrong key's data and orphan entry.key (data with no LRU
		// node, never reclaimable, still counted in memoryUsed).
		evictKey := entry.key

		sh.mu.Lock()
		sh.lruMu.Lock()
		// Skip if a concurrent Put re-added the key after we removed its LRU
		// node: that Put's value is newer than the flush and dropping it here
		// would lose the write. Put re-registers the key in lruMap under
		// sh.mu, so this check is stable while we hold the lock.
		if _, reAdded := sh.lruMap[evictKey]; !reAdded {
			if val, ok := sh.data[evictKey]; ok {
				atomic.AddInt64(&t.memoryUsed, -int64(len(evictKey)+len(val)))
				delete(sh.data, evictKey)
				sh.evicted[evictKey] = true
			}
		}
		sh.lruMu.Unlock()
		sh.mu.Unlock()
	}

	if atomic.LoadInt64(&t.memoryUsed)+needed > limit {
		return ErrMemoryLimit
	}
	return nil
}

// flushInternal flushes data to disk pages.  It acquires all shard RLocks to
// read the current memStorage snapshot, then writes to the buffer pool.
func (t *BTree) flushInternal() error {
	if t.loadErr != nil {
		// Flushing a tree whose on-disk state could not be loaded would
		// overwrite the existing (possibly recoverable) root with the empty
		// in-memory view — total silent data loss.
		return t.loadErr
	}
	if atomic.LoadInt32(&t.dirty) == 0 {
		return nil
	}

	t.flushMu.Lock()
	defer t.flushMu.Unlock()
	return t.flushLocked()
}

// flushLocked is the body of flushInternal; the caller must hold t.flushMu.
// evictToMakeSpace calls it directly while already holding flushMu for its
// safe-to-evict check.
// maxRetainedFlushBuf is the largest serialization buffer a tree keeps
// for its next flush.
const maxRetainedFlushBuf = 256 << 10

func (t *BTree) flushLocked() (err error) {
	if t.loadErr != nil {
		return t.loadErr
	}
	// Re-check dirty under flushMu.
	if atomic.LoadInt32(&t.dirty) == 0 {
		return nil
	}

	// Record the LRU-timestamp horizon covered by this flush: any entry whose
	// timestamp is <= flushStartTS is guaranteed to be captured by the shard
	// snapshots below (its Put still held the shard lock when the timestamp
	// was assigned, so the snapshot's RLock observes its data). Published on
	// success for evictToMakeSpace to consult.
	flushStartTS := lruTimestamp.Load()

	// Clear the dirty flag BEFORE snapshotting and restore it on error or
	// panic. A concurrent Put landing after its shard was snapshotted sets
	// dirty=1 and the tree is re-flushed later; clearing AFTER the snapshots
	// would clobber that Put's dirty=1 and let evictToMakeSpace evict a
	// never-flushed key (stale value / ErrKeyNotFound on read-back). Same
	// pattern as BufferPool.FlushPage.
	//
	// The named-return + panic-recovery defer is required: the named-return
	// defer alone misses panics (Go does not assign to a named return on
	// panic), so the snapshot map allocations below — `make(map[string][]byte)`
	// at line ~1014 and `make([]map[string]bool, numShards)` — could panic
	// under memory pressure and leave the tree permanently marked clean with
	// its data only in memory. The recover() + re-panic path preserves the
	// panic for upstream recovery but guarantees dirty is restored first.
	atomic.StoreInt32(&t.dirty, 0)
	defer func() {
		if err != nil {
			atomic.StoreInt32(&t.dirty, 1)
		}
		if r := recover(); r != nil {
			atomic.StoreInt32(&t.dirty, 1)
			panic(r)
		}
	}()

	// Shards are read one at a time, so writers to other shards proceed
	// while this one is serialized.
	if flushTestPanicHook != nil {
		flushTestPanicHook()
	}
	t.flushBuf.Reset()
	// The buffer holds the whole serialized tree; keeping it between
	// flushes doubled the memory of every flushed tree (384 MB of a 1M-row
	// sysbench database). lastFlushLen still sizes the next one at once.
	defer func() {
		if t.flushBuf.Cap() > maxRetainedFlushBuf {
			t.flushBuf = new(bytes.Buffer)
		}
	}()
	var count uint32
	var lenBuf [4]byte
	writeEntry := func(k string, v []byte) error {
		keyLen, err := checkedUint16Len(len(k), "key length")
		if err != nil {
			return err
		}
		// A []byte value cannot exceed uint32 on supported deployments; the
		// process would exhaust its configured memory limit first.
		valueLen := uint32(len(v)) // #nosec G115 -- bounded by memory
		binary.LittleEndian.PutUint16(lenBuf[:2], keyLen)
		t.flushBuf.Write(lenBuf[:2])
		t.flushBuf.WriteString(k)
		binary.LittleEndian.PutUint32(lenBuf[:4], valueLen)
		t.flushBuf.Write(lenBuf[:4])
		t.flushBuf.Write(v)
		count++
		return nil
	}

	// Evictions take flushMu, which this flush holds, so a tree without
	// evicted keys now gets none until it is done.
	hasEvicted := false
	for i := 0; i < numShards && !hasEvicted; i++ {
		t.shards[i].mu.RLock()
		hasEvicted = len(t.shards[i].evicted) > 0
		t.shards[i].mu.RUnlock()
	}

	if !hasEvicted {
		// Serialize each shard under its read lock. Copying every entry into
		// one map first took most of a checkpoint (5 of 8 s at 2 million
		// rows), while commits waited for it.
		if t.lastFlushLen > t.flushBuf.Cap() {
			t.flushBuf.Grow(t.lastFlushLen + t.lastFlushLen/8)
		}
		for i := 0; i < numShards; i++ {
			sh := &t.shards[i]
			sh.mu.RLock()
			for k, v := range sh.data {
				if err := writeEntry(k, v); err != nil {
					sh.mu.RUnlock()
					return err
				}
			}
			sh.mu.RUnlock()
		}
	} else {
		dataSnap := make(map[string][]byte)
		evictedSnap := make([]map[string]bool, numShards)
		memCount := 0
		for i := 0; i < numShards; i++ {
			t.shards[i].mu.RLock()
			for k, v := range t.shards[i].data {
				dataSnap[k] = v
			}
			if len(t.shards[i].evicted) > 0 {
				evictedSnap[i] = make(map[string]bool, len(t.shards[i].evicted))
				for k := range t.shards[i].evicted {
					evictedSnap[i][k] = true
				}
			}
			memCount += len(t.shards[i].data)
			t.shards[i].mu.RUnlock()
		}
		toSerialize := make(map[string][]byte, memCount)
		diskData, err := t.readKVFromPages()
		if err != nil {
			return err
		}
		for k, v := range diskData {
			// evictedSnap may be stale: a concurrent Delete of an evicted key
			// removes it from the live set after this flush snapshotted its
			// shard (and before the merge below). Trusting the snapshot would
			// write the deleted key back to disk, resurrecting it on the next
			// loadFromPages. Re-check the live set under the shard read lock.
			sh := &t.shards[shardIndex(k)]
			sh.mu.RLock()
			_, stillEvicted := sh.evicted[k]
			sh.mu.RUnlock()
			if stillEvicted {
				toSerialize[k] = v
			}
		}
		for k, v := range dataSnap {
			toSerialize[k] = v
		}
		for k, v := range toSerialize {
			if err := writeEntry(k, v); err != nil {
				return err
			}
		}
	}

	kvData := t.flushBuf.Bytes()
	t.lastFlushLen = len(kvData)
	t.flushedBytes.Store(int64(len(kvData)))

	// Calculate overflow pages
	overflowCount := uint32(0)
	rootHeaderSize := rootV1CHeaderSize
	rootDataSpace := usablePageSize - rootHeaderSize

	if len(kvData) > rootDataSpace {
		remaining := len(kvData) - rootDataSpace
		overflowCount = uint32((remaining + usablePageSize - 1) / usablePageSize) // #nosec G115 -- bounded below
		for {
			rootHeaderSize = rootV1CHeaderSize + 4*int(overflowCount)
			rootDataSpace = usablePageSize - rootHeaderSize
			if rootDataSpace < 0 {
				rootDataSpace = 0
			}
			remaining = len(kvData) - rootDataSpace
			needed := uint32((remaining + usablePageSize - 1) / usablePageSize) // #nosec G115 -- bounded below
			if needed <= overflowCount {
				overflowCount = needed
				break
			}
			overflowCount = needed
		}
	}

	checksum := treeChecksum(count, kvData)
	previousPages := t.ownedPagesLocked()

	// A v1c root holds the overflow page ID list itself; past
	// maxOverflowPages it cannot, so the tree is written in the v2 format
	// (directory pages).
	if int(overflowCount) > maxOverflowPages {
		if err := t.writeV2Locked(kvData, count, checksum); err != nil {
			return err
		}
		atomic.StoreInt64(&t.lastFlushTS, flushStartTS)
		t.releaseUnusedPagesLocked(previousPages)
		return nil
	}
	t.dirPages = nil // back to v1c: directory pages are no longer referenced

	for len(t.overflowPages) > int(overflowCount) {
		t.overflowPages = t.overflowPages[:len(t.overflowPages)-1]
	}
	for len(t.overflowPages) < int(overflowCount) {
		newPage, err := t.pool.NewPage(storage.PageTypeLeaf)
		if err != nil {
			return fmt.Errorf("failed to allocate overflow page: %w", err)
		}
		t.overflowPages = append(t.overflowPages, newPage.ID())
		t.pool.Unpin(newPage)
	}

	// Compute hashes for each page so we can skip writing unchanged pages.
	numPages := 1 + int(overflowCount)
	newPageHashes := make([]uint64, numPages)
	h := crc64.New(crc64Table)
	zeroPad := make([]byte, usablePageSize)

	// Root page hash. The header always fits: overflowCount was bounded by
	// maxOverflowPages above.
	rootHeaderSize = rootV1CHeaderSize + 4*int(overflowCount)
	rootDataSpace = usablePageSize - rootHeaderSize
	dataLen := uint32(len(kvData)) // #nosec G115 -- at most maxOverflowPages+1 pages

	h.Reset()
	for _, v := range []uint32{count, rootFormatV1C, overflowCount, dataLen, checksum} {
		binary.LittleEndian.PutUint32(lenBuf[:4], v)
		_, _ = h.Write(lenBuf[:4])
	}
	for _, pgID := range t.overflowPages {
		binary.LittleEndian.PutUint32(lenBuf[:4], pgID)
		_, _ = h.Write(lenBuf[:4])
	}
	rootDataWriteLen := rootDataSpace
	if rootDataWriteLen > len(kvData) {
		rootDataWriteLen = len(kvData)
	}
	if rootDataWriteLen > 0 {
		_, _ = h.Write(kvData[:rootDataWriteLen])
	}
	if pad := rootDataSpace - rootDataWriteLen; pad > 0 {
		_, _ = h.Write(zeroPad[:pad])
	}
	newPageHashes[0] = h.Sum64()

	// Overflow page hashes.
	dataWritten := rootDataWriteLen
	for i := 0; i < int(overflowCount); i++ {
		h.Reset()
		writeLen := usablePageSize
		remaining := len(kvData) - dataWritten
		if writeLen > remaining {
			writeLen = remaining
		}
		if writeLen > 0 {
			_, _ = h.Write(kvData[dataWritten : dataWritten+writeLen])
		}
		if pad := usablePageSize - writeLen; pad > 0 {
			_, _ = h.Write(zeroPad[:pad])
		}
		newPageHashes[i+1] = h.Sum64()
		dataWritten += writeLen
	}

	canSkip := len(t.lastPageHashes) == numPages

	// Write root page if changed.
	if !canSkip || newPageHashes[0] != t.lastPageHashes[0] {
		root, err := t.pool.GetPage(t.rootPageID)
		if err != nil {
			return err
		}
		root.WithDataWrite(func(data []byte) {
			rootBuf := data[storage.PageHeaderSize:]
			for i := range rootBuf {
				rootBuf[i] = 0
			}
			binary.LittleEndian.PutUint32(rootBuf[0:4], count)
			binary.LittleEndian.PutUint32(rootBuf[4:8], rootFormatV1C)
			binary.LittleEndian.PutUint32(rootBuf[8:12], overflowCount)
			binary.LittleEndian.PutUint32(rootBuf[12:16], dataLen)
			binary.LittleEndian.PutUint32(rootBuf[16:20], checksum)
			for i, pgID := range t.overflowPages {
				off := rootV1CHeaderSize + 4*i
				binary.LittleEndian.PutUint32(rootBuf[off:off+4], pgID)
			}
			if rootDataWriteLen > 0 {
				copy(rootBuf[rootHeaderSize:], kvData[:rootDataWriteLen])
			}
		})
		root.SetDirty(true)
		t.pool.Unpin(root)
	}

	// Write overflow pages if changed.
	dataWritten = rootDataWriteLen
	for i, pgID := range t.overflowPages {
		writeLen := usablePageSize
		remaining := len(kvData) - dataWritten
		if writeLen > remaining {
			writeLen = remaining
		}
		if !canSkip || newPageHashes[i+1] != t.lastPageHashes[i+1] {
			pg, err := t.pool.GetPage(pgID)
			if err != nil {
				return fmt.Errorf("failed to get overflow page %d: %w", pgID, err)
			}
			pg.WithDataWrite(func(data []byte) {
				pgBuf := data[storage.PageHeaderSize:]
				for j := range pgBuf {
					pgBuf[j] = 0
				}
				if writeLen > 0 {
					copy(pgBuf, kvData[dataWritten:dataWritten+writeLen])
				}
			})
			pg.SetDirty(true)
			t.pool.Unpin(pg)
		}
		dataWritten += writeLen
	}

	t.lastPageHashes = newPageHashes
	// dirty was already cleared before the snapshots (see above); publish the
	// timestamp horizon this flush is guaranteed to have covered.
	atomic.StoreInt64(&t.lastFlushTS, flushStartTS)
	t.releaseUnusedPagesLocked(previousPages)
	return nil
}

// ownedPagesLocked returns the overflow and directory pages the tree
// currently references (not the root). Callers hold flushMu.
func (t *BTree) ownedPagesLocked() []uint32 {
	pages := make([]uint32, 0, len(t.overflowPages)+len(t.dirPages))
	pages = append(pages, t.overflowPages...)
	return append(pages, t.dirPages...)
}

// releaseUnusedPagesLocked returns the pages of previous that the tree no
// longer references to the buffer pool's free list (P7: a shrinking tree used
// to leak them, so the file only grew). Only the tree's own pages are
// released, after the flush that stopped referencing them succeeded, and
// readers of the old page set hold flushMu, so nothing can still read them.
// A page that cannot be released stays leaked, which is safe.
func (t *BTree) releaseUnusedPagesLocked(previous []uint32) {
	if len(previous) == 0 || t.pool == nil {
		return
	}
	current := make(map[uint32]struct{}, len(t.overflowPages)+len(t.dirPages)+1)
	current[t.rootPageID] = struct{}{}
	for _, id := range t.ownedPagesLocked() {
		current[id] = struct{}{}
	}
	for _, id := range previous {
		if _, used := current[id]; !used {
			_ = t.pool.FreePage(id)
		}
	}
}

// PageIDs returns every page the tree references: its root and its overflow
// and directory pages. The engine uses it to find the unreferenced pages of
// the data file when a database opens.
func (t *BTree) PageIDs() []uint32 {
	if t.paged != nil {
		ids, err := t.paged.PageIDs()
		if err != nil {
			return []uint32{t.rootPageID}
		}
		return ids
	}
	t.flushMu.Lock()
	defer t.flushMu.Unlock()
	return append([]uint32{t.rootPageID}, t.ownedPagesLocked()...)
}

// writeV2Locked writes kvData in the v2 root format: data pages, directory
// pages listing them, then the root. Callers hold flushMu.
func (t *BTree) writeV2Locked(kvData []byte, count, checksum uint32) error {
	dataNeeded := (len(kvData) + usablePageSize - 1) / usablePageSize
	dirNeeded := (dataNeeded + idsPerDirPage - 1) / idsPerDirPage
	if dirNeeded > maxV2DirPages {
		return fmt.Errorf("btree flush: serialized size %d bytes exceeds the per-tree limit of %d bytes",
			len(kvData), maxV2DirPages*idsPerDirPage*usablePageSize)
	}
	resize := func(ids []uint32, n int) ([]uint32, error) {
		if len(ids) > n {
			return ids[:n], nil
		}
		for len(ids) < n {
			pg, err := t.pool.NewPage(storage.PageTypeLeaf)
			if err != nil {
				return ids, fmt.Errorf("failed to allocate overflow page: %w", err)
			}
			ids = append(ids, pg.ID())
			t.pool.Unpin(pg)
		}
		return ids, nil
	}
	var err error
	if t.overflowPages, err = resize(t.overflowPages, dataNeeded); err != nil {
		return err
	}
	if t.dirPages, err = resize(t.dirPages, dirNeeded); err != nil {
		return err
	}
	writePage := func(id uint32, fill func(buf []byte)) error {
		pg, err := t.pool.GetPage(id)
		if err != nil {
			return fmt.Errorf("failed to get page %d: %w", id, err)
		}
		pg.WithDataWrite(func(data []byte) {
			buf := data[storage.PageHeaderSize:]
			for i := range buf {
				buf[i] = 0
			}
			fill(buf)
		})
		pg.SetDirty(true)
		t.pool.Unpin(pg)
		return nil
	}
	for i, id := range t.overflowPages {
		start := i * usablePageSize
		end := start + usablePageSize
		if end > len(kvData) {
			end = len(kvData)
		}
		if err := writePage(id, func(buf []byte) { copy(buf, kvData[start:end]) }); err != nil {
			return err
		}
	}
	for d, id := range t.dirPages {
		start := d * idsPerDirPage
		end := start + idsPerDirPage
		if end > len(t.overflowPages) {
			end = len(t.overflowPages)
		}
		ids := t.overflowPages[start:end]
		if err := writePage(id, func(buf []byte) {
			binary.LittleEndian.PutUint32(buf[0:4], uint32(len(ids))) // #nosec G115 -- at most idsPerDirPage
			for i, pid := range ids {
				binary.LittleEndian.PutUint32(buf[4+4*i:8+4*i], pid)
			}
		}); err != nil {
			return err
		}
	}
	if err := writePage(t.rootPageID, func(buf []byte) {
		binary.LittleEndian.PutUint32(buf[0:4], count)
		binary.LittleEndian.PutUint32(buf[4:8], rootFormatV2)
		binary.LittleEndian.PutUint32(buf[8:12], uint32(len(t.dirPages))) // #nosec G115 -- at most maxV2DirPages
		binary.LittleEndian.PutUint64(buf[12:20], uint64(len(kvData)))
		binary.LittleEndian.PutUint32(buf[20:24], checksum)
		for i, pid := range t.dirPages {
			off := rootV2HeaderSize + 4*i
			binary.LittleEndian.PutUint32(buf[off:off+4], pid)
		}
	}); err != nil {
		return err
	}
	t.lastPageHashes = nil // v1 change detection does not apply to v2 pages
	return nil
}

// Delete removes a key from the tree
func (t *BTree) Delete(key []byte) error {
	return t.DeleteString(string(key))
}

// DeleteString removes a key from the tree without allocating a string copy.
func (t *BTree) DeleteString(keyStr string) error {
	existed, err := t.deleteStringInternal(keyStr)
	if err == nil && existed && t.observed() {
		t.observeWrite(keyStr, nil, true)
	}
	return err
}

func (t *BTree) deleteStringInternal(keyStr string) (bool, error) {
	if len(keyStr) == 0 {
		return false, ErrInvalidKey
	}
	if t.loadErr != nil {
		return false, t.loadErr
	}
	if t.paged != nil {
		existed, err := t.paged.Delete([]byte(keyStr), t)
		if err == nil && !existed {
			err = ErrKeyNotFound
		}
		return existed, err
	}

	sh := &t.shards[shardIndex(keyStr)]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if val, ok := sh.data[keyStr]; ok {
		if t.mvcc.active.Load() != 0 || sh.hist != nil {
			t.recordHistLocked(sh, keyStr, val, true)
		}
		atomic.AddInt64(&t.memoryUsed, -int64(len(keyStr)+len(val)))
		delete(sh.data, keyStr)
		atomic.AddInt64(&t.keyCount, -1)
		atomic.StoreInt32(&t.dirty, 1)
		if t.sortedKeys.on.Load() {
			t.sortedKeys.remove(keyStr)
		}

		sh.lruMu.Lock()
		if entry, ok := sh.lruMap[keyStr]; ok {
			sh.lruList.Remove(entry)
			// entry freed for GC
			delete(sh.lruMap, keyStr)
		}
		sh.lruMu.Unlock()
		return true, nil
	}

	if sh.evicted[keyStr] {
		delete(sh.evicted, keyStr)
		atomic.AddInt64(&t.keyCount, -1)
		atomic.StoreInt32(&t.dirty, 1)
		if t.sortedKeys.on.Load() {
			t.sortedKeys.remove(keyStr)
		}
		return true, nil
	}

	return false, ErrKeyNotFound
}

type kvPair struct {
	key   string
	value []byte
}

// Iterator provides range scan capability
type Iterator struct {
	tree      *BTree
	pairs     []kvPair
	idx       int
	endKey    string
	hasEndKey bool
	done      bool
}

// Scan returns an iterator for range scanning
func (t *BTree) Scan(startKey, endKey []byte) (TreeIterator, error) {
	if t.loadErr != nil {
		// A tree that failed to load must not masquerade as an empty tree.
		return nil, t.loadErr
	}
	if s := t.boundSnapshot(); s != nil {
		if t.paged == nil && len(startKey) > 0 && !t.sortedKeys.on.Load() {
			t.enableSortedKeys()
		}
		return s.scan(startKey, endKey)
	}
	if t.paged != nil {
		// Read a batch at a time: a copy of the range held a whole table in
		// memory for every scan of it.
		var start, end []byte
		if startKey != nil {
			start = append([]byte(nil), startKey...)
		}
		if endKey != nil {
			end = append([]byte(nil), endKey...)
		}
		return &pagedBatchIterator{tree: t.paged, start: start, end: end}, nil
	}
	// A range covering a small part of the tree (an index lookup: one
	// value's entries) reads just its keys from sortedKeys; a scan of most
	// of the tree is cheaper as one pass over the shards and a sort.
	// The sorted key set is built on the first scan with a start key (full
	// scans of table trees pass none).
	if len(startKey) > 0 && !t.sortedKeys.on.Load() {
		t.enableSortedKeys()
	}
	if t.sortedKeys.on.Load() {
		// A full scan reads the keys in order rather than sorting a copy
		// of the tree (over half of a full scan's time).
		limit := t.Size() / 4
		if startKey == nil && endKey == nil {
			limit = -1
		}
		if keys, ok := t.sortedKeys.rangeKeys(startKey, endKey, limit); ok {
			return t.scanKeys(keys, endKey)
		}
	}
	return t.scanShards(startKey, endKey)
}

// KeysInRange returns the keys k with start <= k <= end in order (a nil
// bound is open), or ok false when more than limit keys match. Like a Scan
// with a start key, it builds the tree's sorted key set on first use.
func (t *BTree) KeysInRange(start, end []byte, limit int) ([]string, bool, error) {
	if t.loadErr != nil {
		return nil, false, t.loadErr
	}
	if t.paged != nil {
		if s := t.boundSnapshot(); s != nil {
			return s.pagedKeysInRange(start, end, limit)
		}
		return t.paged.KeysInRange(start, end, limit)
	}
	if !t.sortedKeys.on.Load() {
		t.enableSortedKeys()
	}
	if s := t.boundSnapshot(); s != nil {
		keys, ok := s.keysInRange(start, end, limit)
		return keys, ok, nil
	}
	keys, ok := t.sortedKeys.rangeKeys(start, end, limit)
	return keys, ok, nil
}

// KeysPage returns up to n keys after the key from in sorted order (desc:
// before it, in descending order); from == "" starts at the first (last)
// key. Like KeysInRange, it builds the tree's sorted key set on first use.
// A key deleted after the call is still listed: callers read each key.
func (t *BTree) KeysPage(from string, n int, desc bool) ([]string, error) {
	if t.loadErr != nil {
		return nil, t.loadErr
	}
	if n < 0 {
		n = 0
	}
	if t.paged != nil {
		if s := t.boundSnapshot(); s != nil {
			return s.pagedKeysPage(from, n, desc)
		}
		return t.paged.KeysPage(from, n, desc)
	}
	if !t.sortedKeys.on.Load() {
		t.enableSortedKeys()
	}
	if s := t.boundSnapshot(); s != nil {
		return s.keysPage(from, n, desc), nil
	}
	return t.sortedKeys.page(from, n, desc), nil
}

// enableSortedKeys builds sortedKeys from every key (in memory or evicted)
// and turns on its maintenance, with every shard locked so no write is
// missed.
func (t *BTree) enableSortedKeys() {
	for i := range t.shards {
		t.shards[i].mu.Lock()
	}
	defer func() {
		for i := range t.shards {
			t.shards[i].mu.Unlock()
		}
	}()
	if t.sortedKeys.on.Load() {
		return
	}
	keys := make([]string, 0, t.Size())
	for i := range t.shards {
		for k := range t.shards[i].data {
			keys = append(keys, k)
		}
		for k := range t.shards[i].evicted {
			if _, inMemory := t.shards[i].data[k]; !inMemory {
				keys = append(keys, k)
			}
		}
	}
	t.sortedKeys.reset(keys)
	t.sortedKeys.on.Store(true)
}

// scanKeys returns an iterator over keys (sorted) with their current
// values; keys deleted since they were listed are skipped.
func (t *BTree) scanKeys(keys []string, endKey []byte) (TreeIterator, error) {
	pairs := make([]kvPair, 0, len(keys))
	needDisk := false
	var arena valueArena
	for _, k := range keys {
		sh := &t.shards[shardIndex(k)]
		sh.mu.RLock()
		if v, ok := sh.data[k]; ok {
			pairs = append(pairs, kvPair{k, arena.clone(v)})
		} else if sh.evicted[k] {
			pairs = append(pairs, kvPair{key: k})
			needDisk = true
		}
		sh.mu.RUnlock()
	}
	if needDisk {
		diskData, err := t.readKVFromPagesForRead()
		if err != nil {
			return nil, err
		}
		kept := pairs[:0]
		for _, p := range pairs {
			if p.value == nil {
				v, ok := diskData[p.key]
				if !ok {
					continue
				}
				p.value = arena.clone(v)
			}
			kept = append(kept, p)
		}
		pairs = kept
	}
	return &Iterator{
		tree:      t,
		pairs:     pairs,
		endKey:    string(endKey),
		hasEndKey: endKey != nil,
	}, nil
}

// scanShards collects the range from every shard and sorts it.
func (t *BTree) scanShards(startKey, endKey []byte) (TreeIterator, error) {
	// Pre-size slice to avoid reallocations; t.Size() is an upper bound.
	approxSize := t.Size()
	pairs := make([]kvPair, 0, approxSize)

	var seen map[string]bool
	var evicted map[string]bool
	hasEvicted := false
	var arena valueArena

	startStr := ""
	if startKey != nil {
		startStr = string(startKey)
	}
	endStr := ""
	if endKey != nil {
		endStr = string(endKey)
	}

	// Snapshot each shard individually so writers to other shards can proceed.
	for i := 0; i < numShards; i++ {
		t.shards[i].mu.RLock()
		for k, v := range t.shards[i].data {
			if startKey != nil && strings.Compare(k, startStr) < 0 {
				continue
			}
			if endKey != nil && strings.Compare(k, endStr) > 0 {
				continue
			}
			pairs = append(pairs, kvPair{k, arena.clone(v)})
			if hasEvicted {
				seen[k] = true
			}
		}
		if len(t.shards[i].evicted) > 0 {
			if !hasEvicted {
				hasEvicted = true
				seen = make(map[string]bool, approxSize)
				// Mark all previously collected keys
				for j := 0; j < len(pairs); j++ {
					seen[pairs[j].key] = true
				}
			}
			if evicted == nil {
				evicted = make(map[string]bool)
			}
			for k := range t.shards[i].evicted {
				evicted[k] = true
			}
		}
		t.shards[i].mu.RUnlock()
	}

	if hasEvicted {
		diskData, err := t.readKVFromPagesForRead()
		if err != nil {
			return nil, err
		}
		for k, v := range diskData {
			if !evicted[k] || seen[k] {
				continue
			}
			if startKey != nil && strings.Compare(k, startStr) < 0 {
				continue
			}
			if endKey != nil && strings.Compare(k, endStr) > 0 {
				continue
			}
			pairs = append(pairs, kvPair{k, arena.clone(v)})
		}
	}

	sortPairs(pairs)

	return &Iterator{
		tree:      t,
		pairs:     pairs,
		idx:       0,
		endKey:    endStr,
		hasEndKey: endKey != nil,
		done:      false,
	}, nil
}

// Next advances the iterator
func (it *Iterator) Next() ([]byte, []byte, error) {
	if it.done || it.idx >= len(it.pairs) {
		it.done = true
		return nil, nil, nil
	}

	p := it.pairs[it.idx]
	it.idx++

	if it.hasEndKey && strings.Compare(p.key, it.endKey) > 0 {
		it.done = true
		return nil, nil, nil
	}

	// p.value is already a private copy made by Scan (cloneBytes at snapshot
	// time), owned exclusively by this iterator — no second clone needed.
	return []byte(p.key), p.value, nil
}

// NextString returns the next entry with the key as a string,
// avoiding an allocation when the caller needs a string key.
func (it *Iterator) NextString() (string, []byte, error) {
	if it.done || it.idx >= len(it.pairs) {
		it.done = true
		return "", nil, nil
	}

	p := it.pairs[it.idx]
	it.idx++

	if it.hasEndKey && strings.Compare(p.key, it.endKey) > 0 {
		it.done = true
		return "", nil, nil
	}

	// p.value is already a private copy made by Scan (cloneBytes at snapshot
	// time), owned exclusively by this iterator — no second clone needed.
	return p.key, p.value, nil
}

func cloneBytes(value []byte) []byte {
	if value == nil {
		return nil
	}
	cloned := make([]byte, len(value))
	copy(cloned, value)
	return cloned
}

// Valid returns true if the iterator has more items
func (it *Iterator) Valid() bool {
	return !it.done && it.idx < len(it.pairs)
}

// Close closes the iterator
func (it *Iterator) Close() error {
	it.done = true
	return nil
}

// HasNext returns true if there are more items to iterate
func (it *Iterator) HasNext() bool {
	return it.Valid()
}

// First positions the iterator at the first item
func (it *Iterator) First() bool {
	if len(it.pairs) == 0 {
		it.done = true
		return false
	}
	it.idx = 0
	it.done = false
	return true
}

// Size returns the number of keys in the tree (including evicted keys on disk)
// SerializedBytes is the size of the tree's last flushed serialization (0
// before its first flush): information_schema's DATA_LENGTH and
// INDEX_LENGTH.
func (t *BTree) SerializedBytes() int64 {
	if t.paged != nil {
		return t.paged.pages.Load() * storage.PageSize
	}
	return t.flushedBytes.Load()
}

func (t *BTree) Size() int {
	if t.paged != nil {
		return t.paged.Len()
	}
	return int(atomic.LoadInt64(&t.keyCount))
}

// Flush writes all in-memory data to disk pages (with multi-page overflow
// support). A paged tree's pages are in the buffer pool already: its
// checkpoint writes them.
func (t *BTree) Flush() error {
	if t.paged != nil {
		return nil
	}
	return t.flushInternal()
}

// Cell represents a key-value pair in a leaf node (kept for compatibility)
type Cell struct {
	KeySize   uint16
	ValueSize uint32
	Key       []byte
	Value     []byte
}
