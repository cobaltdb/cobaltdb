package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func newFixTestTree(t *testing.T, poolCap int, memLimit int64) (*BTree, *storage.BufferPool) {
	t.Helper()
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(poolCap, backend)
	tree, err := NewBTreeWithLimit(pool, memLimit)
	if err != nil {
		t.Fatalf("NewBTreeWithLimit: %v", err)
	}
	return tree, pool
}

// ---------------------------------------------------------------------------
// Fix 2 (revised): a tree whose overflow page ID list does not fit in the root
// page used to be refused at flush (it was once silently truncated, losing the
// tree on reopen). A table past ~4 MiB therefore could never be persisted:
// checkpoint, COMMIT and Close failed. Such trees are now written in the v2
// root format (directory pages) and reload intact.
// ---------------------------------------------------------------------------

func TestFlushPersistsTreeBeyondRootOverflowList(t *testing.T) {
	tree, pool := newFixTestTree(t, 256, 0 /* unlimited memory */)
	defer pool.Close()

	if err := tree.Put([]byte("k0"), []byte("v0")); err != nil {
		t.Fatalf("Put small: %v", err)
	}
	if err := tree.Flush(); err != nil {
		t.Fatalf("Flush small: %v", err)
	}

	// Grow past the v1 limit (maxOverflowPages pages ≈ 4.15MB serialized).
	bigVal := bytes.Repeat([]byte{'z'}, 100_000)
	for i := 0; i < 45; i++ { // ~4.5MB serialized
		if err := tree.Put([]byte(fmt.Sprintf("big%02d", i)), bigVal); err != nil {
			t.Fatalf("Put big %d: %v", i, err)
		}
	}
	if err := tree.Flush(); err != nil {
		t.Fatalf("Flush of a tree past the v1 root limit: %v", err)
	}
	if atomic.LoadInt32(&tree.dirty) != 0 {
		t.Fatal("successful flush left the tree dirty")
	}

	reopened, err := OpenBTreeStrict(pool, tree.RootPageID())
	if err != nil {
		t.Fatalf("reopen v2 tree: %v", err)
	}
	if got, err := reopened.Get([]byte("k0")); err != nil || string(got) != "v0" {
		t.Fatalf("Get(k0) = %q, %v; want v0", got, err)
	}
	for i := 0; i < 45; i++ {
		got, err := reopened.Get([]byte(fmt.Sprintf("big%02d", i)))
		if err != nil || !bytes.Equal(got, bigVal) {
			t.Fatalf("Get(big%02d) after reopen: len %d, %v", i, len(got), err)
		}
	}

	// Shrinking back below the limit returns to the v1 format and still reloads.
	for i := 0; i < 45; i++ {
		if err := reopened.Delete([]byte(fmt.Sprintf("big%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := reopened.Flush(); err != nil {
		t.Fatalf("Flush after shrinking: %v", err)
	}
	again, err := OpenBTreeStrict(pool, tree.RootPageID())
	if err != nil {
		t.Fatalf("reopen after shrinking: %v", err)
	}
	if got, err := again.Get([]byte("k0")); err != nil || string(got) != "v0" {
		t.Fatalf("Get(k0) after shrink = %q, %v", got, err)
	}
	if _, err := again.Get([]byte("big00")); err == nil {
		t.Fatal("deleted key came back after shrink")
	}
}

// ---------------------------------------------------------------------------
// Fix 2b: a NON-strict open of a corrupt/inconsistent root must not behave
// like an empty tree — reads, writes, scans, and flushes must surface the
// load error instead of silently losing/overwriting the data.
// ---------------------------------------------------------------------------

func TestCorruptRootNonStrictOpenPropagatesLoadError(t *testing.T) {
	tree, pool := newFixTestTree(t, 64, 0)
	defer pool.Close()

	if err := tree.Put([]byte("alpha"), []byte("one")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := tree.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	rootID := tree.RootPageID()

	// Corrupt the root header: impossible entry count.
	root, err := pool.GetPage(rootID)
	if err != nil {
		t.Fatalf("GetPage(root): %v", err)
	}
	root.WithDataWrite(func(data []byte) {
		binary.LittleEndian.PutUint32(data[storage.PageHeaderSize:], 0xFFFFFFF0)
	})
	root.SetDirty(true)
	pool.Unpin(root)

	corrupt := OpenBTreeWithLimit(pool, rootID, DefaultMemoryLimit)
	loadErr := corrupt.LoadError()
	if loadErr == nil {
		t.Fatal("expected LoadError for corrupt root")
	}

	if _, err := corrupt.Get([]byte("alpha")); err == nil || err == ErrKeyNotFound {
		t.Fatalf("Get on corrupt tree = %v; want the load error, not empty-tree behavior", err)
	}
	if err := corrupt.Put([]byte("new"), []byte("val")); err == nil {
		t.Fatal("Put on corrupt tree succeeded; would later overwrite the root")
	}
	if err := corrupt.PutBatch([][]byte{[]byte("a")}, [][]byte{[]byte("b")}); err == nil {
		t.Fatal("PutBatch on corrupt tree succeeded")
	}
	if err := corrupt.Delete([]byte("alpha")); err == nil || err == ErrKeyNotFound {
		t.Fatalf("Delete on corrupt tree = %v; want the load error", err)
	}
	if err := corrupt.DeleteBatch([][]byte{[]byte("alpha")}); err == nil {
		t.Fatal("DeleteBatch on corrupt tree succeeded")
	}
	if _, err := corrupt.Scan(nil, nil); err == nil {
		t.Fatal("Scan on corrupt tree succeeded; would report an empty tree")
	}
	if err := corrupt.Flush(); err == nil {
		t.Fatal("Flush on corrupt tree succeeded; would overwrite the root with an empty tree")
	}
}

// ---------------------------------------------------------------------------
// Fix 3: Get must not corrupt the shard LRU list. The old code called
// Remove(entry) and then MoveToFront(entry); MoveToFront removes again, and
// removing an already-detached node resets head/tail, orphaning every other
// entry in the shard's list.
// ---------------------------------------------------------------------------

func TestGetPreservesShardLRUIntegrity(t *testing.T) {
	tree, pool := newFixTestTree(t, 64, 1<<30) // a limit: only limited trees keep LRU lists
	defer pool.Close()

	const n = 300 // spread over 256 shards -> many shards get >= 2 entries
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%03d", i)
		if err := tree.PutString(key, []byte("value")); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	multiEntryShards := 0
	for i := range tree.shards {
		tree.shards[i].lruMu.Lock()
		if len(tree.shards[i].lruMap) >= 2 {
			multiEntryShards++
		}
		tree.shards[i].lruMu.Unlock()
	}
	if multiEntryShards == 0 {
		t.Fatal("test setup: no shard received two or more entries")
	}

	// Hit every key once — the buggy code destroyed a shard's list on the
	// first Get for any shard holding >= 2 entries.
	for i := 0; i < n; i++ {
		if _, err := tree.GetString(fmt.Sprintf("key-%03d", i)); err != nil {
			t.Fatalf("Get key-%03d: %v", i, err)
		}
	}

	totalList, totalMap := 0, 0
	for i := range tree.shards {
		sh := &tree.shards[i]
		sh.lruMu.Lock()
		listLen, mapLen := sh.lruList.Len(), len(sh.lruMap)
		sh.lruMu.Unlock()
		if listLen != mapLen {
			t.Errorf("shard %d: lruList has %d nodes but lruMap has %d entries (list corrupted)",
				i, listLen, mapLen)
		}
		totalList += listLen
		totalMap += mapLen
	}
	if totalList != n || totalMap != n {
		t.Fatalf("LRU bookkeeping lost entries: list=%d map=%d want %d", totalList, totalMap, n)
	}
}

// ---------------------------------------------------------------------------
// Fixes 4 + 5: a Put that lands while a flush snapshot is being written must
// not have its dirty bit clobbered, and eviction must never discard a value
// written after the flush it relies on. Exercised as a concurrent stress:
// with either bug, some keys come back stale or ErrKeyNotFound.
// ---------------------------------------------------------------------------

func TestEvictionNeverLosesConcurrentWrites(t *testing.T) {
	tree, pool := newFixTestTree(t, 512, 16*1024) // small limit -> constant evict+flush churn
	defer pool.Close()

	const workers = 8
	const perWorker = 250
	const passes = 3

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			pad := strings.Repeat("p", 48)
			// Two passes: the second overwrites, so a lost update shows up
			// as a stale first-pass value, not just a missing key.
			for pass := 1; pass <= passes; pass++ {
				for i := 0; i < perWorker; i++ {
					key := fmt.Sprintf("w%d-k%03d", w, i)
					val := fmt.Sprintf("v%d-%s-%s", pass, key, pad)
					// ErrMemoryLimit can transiently fire when several
					// workers race the evictor (pre-existing behavior of the
					// single memory budget) — retry; the write must
					// eventually be accepted and then never be lost.
					var err error
					for attempt := 0; attempt < 1000; attempt++ {
						if err = tree.PutString(key, []byte(val)); err == nil || err != ErrMemoryLimit {
							break
						}
						runtime.Gosched()
					}
					if err != nil {
						errCh <- fmt.Errorf("Put %s: %w", key, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	pad := strings.Repeat("p", 48)
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i++ {
			key := fmt.Sprintf("w%d-k%03d", w, i)
			want := fmt.Sprintf("v%d-%s-%s", passes, key, pad)
			got, err := tree.GetString(key)
			if err != nil {
				t.Fatalf("Get %s: %v (write lost by eviction)", key, err)
			}
			if string(got) != want {
				t.Fatalf("Get %s = %q, want %q (stale value resurrected by eviction)", key, got, want)
			}
		}
	}
}

// TestFlushDirtyLifecycle is a direct sanity check of the clear-before-
// snapshot protocol: flush clears dirty, a new Put re-sets it, a failed
// flush restores it (covered in TestFlushErrorsWhenOverflowListExceedsRootPage).
func TestFlushDirtyLifecycle(t *testing.T) {
	tree, pool := newFixTestTree(t, 64, 0)
	defer pool.Close()

	if err := tree.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if atomic.LoadInt32(&tree.dirty) != 1 {
		t.Fatal("Put did not mark tree dirty")
	}
	if err := tree.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if atomic.LoadInt32(&tree.dirty) != 0 {
		t.Fatal("Flush did not clear dirty")
	}
	if err := tree.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if atomic.LoadInt32(&tree.dirty) != 1 {
		t.Fatal("Put after flush did not re-mark tree dirty")
	}
}

// ---------------------------------------------------------------------------
// Fix 12: PutBatch draws LRU entries from lruEntryPool like the single-key
// path; verify batch inserts and batch updates keep list/map consistent.
// ---------------------------------------------------------------------------

func TestPutBatchKeepsLRUConsistent(t *testing.T) {
	tree, pool := newFixTestTree(t, 64, 1<<30) // a limit: only limited trees keep LRU lists
	defer pool.Close()

	const n = 128
	keys := make([][]byte, n)
	vals := make([][]byte, n)
	for i := 0; i < n; i++ {
		keys[i] = []byte(fmt.Sprintf("batch-%03d", i))
		vals[i] = []byte(fmt.Sprintf("val-%03d", i))
	}
	if err := tree.PutBatch(keys, vals); err != nil {
		t.Fatalf("PutBatch insert: %v", err)
	}
	// Update pass reuses the removed nodes.
	for i := 0; i < n; i++ {
		vals[i] = []byte(fmt.Sprintf("upd-%03d", i))
	}
	if err := tree.PutBatch(keys, vals); err != nil {
		t.Fatalf("PutBatch update: %v", err)
	}

	totalList, totalMap := 0, 0
	for i := range tree.shards {
		sh := &tree.shards[i]
		sh.lruMu.Lock()
		listLen, mapLen := sh.lruList.Len(), len(sh.lruMap)
		sh.lruMu.Unlock()
		if listLen != mapLen {
			t.Errorf("shard %d: list %d != map %d after PutBatch", i, listLen, mapLen)
		}
		totalList += listLen
		totalMap += mapLen
	}
	if totalList != n || totalMap != n {
		t.Fatalf("LRU totals after PutBatch: list=%d map=%d want %d", totalList, totalMap, n)
	}
	for i := 0; i < n; i++ {
		got, err := tree.Get(keys[i])
		if err != nil || string(got) != string(vals[i]) {
			t.Fatalf("Get %s = %q, %v; want %q", keys[i], got, err, vals[i])
		}
	}
}

// ---------------------------------------------------------------------------
// P4: tree pages carried no checksum, so bytes flipped on disk came back as
// silently changed rows. Every root format written now carries a CRC-32C of
// the serialized entries, verified on load.
// ---------------------------------------------------------------------------

func TestTreeChecksumDetectsFlippedBytes(t *testing.T) {
	flip := func(t *testing.T, pool *storage.BufferPool, pageID uint32, off int) {
		t.Helper()
		pg, err := pool.GetPage(pageID)
		if err != nil {
			t.Fatalf("GetPage(%d): %v", pageID, err)
		}
		pg.WithDataWrite(func(data []byte) { data[storage.PageHeaderSize+off] ^= 0x01 })
		pg.SetDirty(true)
		pool.Unpin(pg)
	}
	cases := []struct {
		name    string
		entries int
		valSize int
		page    func(tree *BTree) uint32
		off     int
	}{
		{"v1c root data", 3, 10, func(tree *BTree) uint32 { return tree.RootPageID() }, rootV1CHeaderSize + 5},
		{"v1c overflow page", 20, 1000, func(tree *BTree) uint32 { return tree.overflowPages[2] }, 100},
		{"v1c entry count", 3, 10, func(tree *BTree) uint32 { return tree.RootPageID() }, 0},
		{"v2 data page", 45, 100_000, func(tree *BTree) uint32 { return tree.overflowPages[500] }, 100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tree, pool := newFixTestTree(t, 256, 0)
			defer pool.Close()
			val := bytes.Repeat([]byte{'v'}, tc.valSize)
			for i := 0; i < tc.entries; i++ {
				if err := tree.Put([]byte(fmt.Sprintf("key%03d", i)), val); err != nil {
					t.Fatal(err)
				}
			}
			if err := tree.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			if _, err := OpenBTreeStrict(pool, tree.RootPageID()); err != nil {
				t.Fatalf("reopen before damage: %v", err)
			}
			flip(t, pool, tc.page(tree), tc.off)
			if _, err := OpenBTreeStrict(pool, tree.RootPageID()); !errors.Is(err, ErrTreeChecksum) {
				t.Fatalf("reopen after a flipped byte: got %v, want ErrTreeChecksum", err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Reads of evicted keys re-read the tree's pages. They did so without
// flushMu, so a concurrent flush rewriting those pages in place could hand
// them a mix of old and new pages: garbage before tree checksums, and a
// spurious ErrTreeChecksum since. They now serialize with flushes.
// ---------------------------------------------------------------------------

func TestEvictedReadsDuringFlushesSeeConsistentPages(t *testing.T) {
	tree, pool := newFixTestTree(t, 1024, 32*1024)
	defer pool.Close()

	const keys = 600
	val := func(i, gen int) []byte { return []byte(fmt.Sprintf("v%04d-%d-%s", i, gen, strings.Repeat("x", 40))) }
	put := func(key string, v []byte) error {
		var err error
		for attempt := 0; attempt < 1000; attempt++ {
			if err = tree.PutString(key, v); err != ErrMemoryLimit {
				return err
			}
			runtime.Gosched()
		}
		return err
	}
	for i := 0; i < keys; i++ {
		if err := put(fmt.Sprintf("k%04d", i), val(i, 0)); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	errCh := make(chan error, 4)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // churn: rewrites and flushes keep replacing the pages
		defer wg.Done()
		for gen := 1; ; gen++ {
			select {
			case <-stop:
				return
			default:
			}
			i := gen % keys
			if err := put(fmt.Sprintf("k%04d", i), val(i, gen)); err != nil {
				errCh <- fmt.Errorf("put: %w", err)
				return
			}
			if gen%50 == 0 {
				if err := tree.Flush(); err != nil {
					errCh <- fmt.Errorf("flush: %w", err)
					return
				}
			}
		}
	}()
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("k%04d", (n*7+r)%keys)
				if _, err := tree.GetString(key); err != nil {
					errCh <- fmt.Errorf("get %s: %w", key, err)
					return
				}
			}
		}(r)
	}
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
