package catalog

import (
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Atomic table copies for long reads. Statement-level consistency
// (catalog_apply_guard.go) reruns a read whose tables were applied to while
// it ran, and runs it with every write excluded after a few tries. A long
// read of a busy table (a report over a million rows while the application
// writes) was almost always disturbed: it ran four times and stopped every
// write for the last run (2.3 s alone, 9.4 s under 300 writes per second,
// writes waiting 2.3 s).
//
// A read of one base table only needs the table's rows to be copied while
// no commit is applied to it. In atomic-scan mode (BeginAtomicScan, bound
// to the goroutine) the read gets its table tree wrapped (tableTreeForRead):
// a scan copies the whole tree while holding the table's applyGuard as a
// reader, which applies wait for (beginApply), and the rest of the query
// works on the copy while writes go on. Reads that do not copy (Get, a
// lazy iterator) make the read not atomic, and the caller falls back to
// checking versions.

// atomicCopyWait bounds how long a copy waits for applies to end before it
// gives up (the read is then checked the ordinary way).
const atomicCopyWait = 2 * time.Second

type atomicScanState struct {
	mu       sync.Mutex
	versions map[string][2]uint64 // table -> versions of its guard and of ""
	copies   int
	raw      bool
}

func (s *atomicScanState) markRaw() {
	s.mu.Lock()
	s.raw = true
	s.mu.Unlock()
}

func (s *atomicScanState) noteCopy(table string, v [2]uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, ok := s.versions[table]; ok && prev != v {
		s.raw = true // two copies of the table from different moments
	}
	s.versions[table] = v
	s.copies++
}

// BeginAtomicScan puts the calling goroutine's reads into atomic-scan mode
// until the returned function is called; it reports whether every read of
// table data was a copy made with no apply running and all copies of a
// table are of one moment, so the read is consistent without a version
// check.
func (c *Catalog) BeginAtomicScan() func() bool {
	gid := goroutineID()
	st := &atomicScanState{versions: make(map[string][2]uint64)}
	c.atomicScans.Store(gid, st)
	return func() bool {
		c.atomicScans.Delete(gid)
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.copies > 0 && !st.raw
	}
}

// AtomicScanEligible reports whether a read can run in atomic-scan mode: a
// SELECT of one base table without joins or subqueries (tables is its
// ReadTables result), whose only reads of table data are that table's.
func (c *Catalog) AtomicScanEligible(stmt query.Statement, tables []string) bool {
	names := singleTableRead(stmt)
	if len(names) != 1 || len(tables) != 2 || tables[0] != "" {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, ok := c.tables[names[0]]
	return ok && table.Type != "foreign" && strings.EqualFold(tables[1], table.Name)
}

// tableTreeForRead returns the tree a SELECT reads table data from: tree
// itself, or in atomic-scan mode a wrapper whose scans are atomic copies.
// name is the table or partition tree name.
func (c *Catalog) tableTreeForRead(name string, tree btree.TreeStore) btree.TreeStore {
	if tree == nil {
		return tree
	}
	v, ok := c.atomicScans.Load(goroutineID())
	if !ok {
		return tree
	}
	return &atomicScanTree{TreeStore: tree, c: c, table: strings.ToLower(logicalTreeName(name)), st: v.(*atomicScanState)}
}

// holdForCopy waits until no write is applied to table (or through the ""
// guard), then registers as a reader of both guards, which applies wait
// for. It returns the guards' versions and the release function, or false
// after atomicCopyWait.
func (c *Catalog) holdForCopy(table string) ([2]uint64, func(), bool) {
	release, ok := c.holdGuards([]string{table, ""}, atomicCopyWait)
	if !ok {
		return [2]uint64{}, nil, false
	}
	v := [2]uint64{c.applyGuardFor(table).version.Load(), c.applyGuardFor("").version.Load()}
	return v, release, true
}

// waitForReaders returns once no atomic copy holds g. Applies call it
// after marking themselves active, so no new copy starts meanwhile.
func (g *applyGuard) waitForReaders() {
	for spin := 0; g.readers.Load() != 0; spin++ {
		if spin < 50 {
			continue
		}
		time.Sleep(20 * time.Microsecond)
	}
}

// atomicScanTree is a table tree in atomic-scan mode.
type atomicScanTree struct {
	btree.TreeStore
	c     *Catalog
	table string
	st    *atomicScanState
}

// copied runs scan (which must materialize everything it returns) as one
// atomic copy.
func (t *atomicScanTree) copied(scan func() (btree.TreeIterator, error)) (btree.TreeIterator, error) {
	v, release, ok := t.c.holdForCopy(t.table)
	if !ok {
		t.st.markRaw()
		return scan()
	}
	it, err := scan()
	release()
	if err == nil {
		t.st.noteCopy(t.table, v)
	}
	return it, err
}

// Scan copies the range: a BTree's Scan materializes it; other trees'
// iterators may read lazily, which is not a copy.
func (t *atomicScanTree) Scan(startKey, endKey []byte) (btree.TreeIterator, error) {
	bt, ok := t.TreeStore.(*btree.BTree)
	if !ok || bt.IsPaged() {
		// A paged tree is read a batch at a time, not copied (a copy held
		// the whole table in memory): the read is version-checked.
		t.st.markRaw()
		return t.TreeStore.Scan(startKey, endKey)
	}
	if startKey == nil && endKey == nil {
		// Copy while holding the table, sort after.
		it, err := t.copied(bt.CopyUnordered)
		if err == nil {
			btree.SortIterator(it)
		}
		return it, err
	}
	return t.copied(func() (btree.TreeIterator, error) { return t.TreeStore.Scan(startKey, endKey) })
}

// ScanUnordered copies the whole tree without sorting it.
func (t *atomicScanTree) ScanUnordered() (btree.TreeIterator, error) {
	bt, ok := t.TreeStore.(*btree.BTree)
	if !ok {
		return t.Scan(nil, nil)
	}
	if bt.IsPaged() {
		t.st.markRaw()
		return bt.ScanUnordered()
	}
	return t.copied(bt.CopyUnordered)
}

// ForEachLocked visits the tree in place while holding the table as one
// copy would.
func (t *atomicScanTree) ForEachLocked(fn func(key string, value []byte) bool) (bool, error) {
	bt, ok := t.TreeStore.(*btree.BTree)
	if !ok {
		return false, nil
	}
	v, release, held := t.c.holdForCopy(t.table)
	if !held {
		t.st.markRaw()
		return bt.ForEachLocked(fn)
	}
	ok, err := bt.ForEachLocked(fn)
	release()
	if ok && err == nil {
		t.st.noteCopy(t.table, v)
	}
	return ok, err
}

func (t *atomicScanTree) Get(key []byte) ([]byte, error) {
	t.st.markRaw()
	return t.TreeStore.Get(key)
}

// GetMany is Get of many keys (scanTableRows' index candidates).
func (t *atomicScanTree) GetMany(keys []string) ([][]byte, error) {
	t.st.markRaw()
	if m, ok := t.TreeStore.(multiGetter); ok {
		return m.GetMany(keys)
	}
	vals := make([][]byte, len(keys))
	for i, k := range keys {
		if v, err := t.TreeStore.Get([]byte(k)); err == nil {
			vals[i] = v
		}
	}
	return vals, nil
}

func (t *atomicScanTree) Put(key, value []byte) error {
	t.st.markRaw()
	return t.TreeStore.Put(key, value)
}

func (t *atomicScanTree) Delete(key []byte) error {
	t.st.markRaw()
	return t.TreeStore.Delete(key)
}

func (t *atomicScanTree) PutBatch(keys [][]byte, values [][]byte) error {
	t.st.markRaw()
	return t.TreeStore.PutBatch(keys, values)
}

func (t *atomicScanTree) DeleteBatch(keys [][]byte) error {
	t.st.markRaw()
	return t.TreeStore.DeleteBatch(keys)
}

// KeysInRange and KeysPage serve primary-key ranges and ordered walks,
// which then read rows one by one: not a copy, so the read is checked by
// version. Without them those paths would fall back to scanning.
func (t *atomicScanTree) KeysInRange(start, end []byte, limit int) ([]string, bool, error) {
	t.st.markRaw()
	if bt, ok := t.TreeStore.(*btree.BTree); ok {
		return bt.KeysInRange(start, end, limit)
	}
	return nil, false, nil
}

func (t *atomicScanTree) KeysPage(from string, n int, desc bool) ([]string, error) {
	t.st.markRaw()
	if bt, ok := t.TreeStore.(*btree.BTree); ok {
		return bt.KeysPage(from, n, desc)
	}
	return nil, errors.New("tree cannot list keys in order")
}
