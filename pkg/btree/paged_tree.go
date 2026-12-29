package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// pagedTree is a B+tree of node pages in the buffer pool
// (docs/PAGED_STORAGE_PLAN.md). Only the pages an operation touches are in
// memory; the buffer pool bounds how many stay cached.
//
// The tree is named by its header page, whose ID never changes; the header
// points at the current root. Reads hold mu shared, writes hold it alone
// (and the process-wide checkpoint gate shared). A write that fails part
// way leaves the tree marked failed: every later operation returns the
// error, and a restart recovers the last checkpoint image plus the WAL.
type pagedTree struct {
	pool   *storage.BufferPool
	header uint32

	mu     sync.RWMutex
	root   uint32
	height int // 1: the root is a leaf
	count  atomic.Int64
	pages  atomic.Int64 // node and overflow pages, header excluded
	failed error
}

// Header page body: [magic u32][version u16][flags u16][root u32]
// [height u16][pad u16][count u64][pages u64].
const (
	pagedMagic   = 0x54504243 // "CBPT"
	pagedVersion = 1
)

// isPagedHeader reports whether a page holds a paged-tree header.
func isPagedHeader(d []byte) bool {
	return len(d) == storage.PageSize && d[5]&storage.PageFlagChecksum != 0 &&
		binary.LittleEndian.Uint32(d[pnBody:]) == pagedMagic
}

// newPagedTree creates an empty tree: a header page and an empty root leaf.
func newPagedTree(pool *storage.BufferPool) (*pagedTree, error) {
	hdr, err := pool.NewPage(storage.PageTypeLeaf)
	if err != nil {
		return nil, fmt.Errorf("failed to create tree header page: %w", err)
	}
	defer pool.Unpin(hdr)
	t := &pagedTree{pool: pool, header: hdr.ID(), height: 1}
	rootPg, err := pool.NewPage(storage.PageTypeLeaf)
	if err != nil {
		return nil, fmt.Errorf("failed to create tree root page: %w", err)
	}
	rootPg.WithDataWrite(func(d []byte) { initNode(d, rootPg.ID(), storage.PageTypeLeaf, 0) })
	rootPg.SetDirty(true)
	t.root = rootPg.ID()
	pool.Unpin(rootPg)
	t.pages.Store(1)
	t.writeHeaderTo(hdr)
	return t, nil
}

// newPagedTreeAt creates an empty tree whose header is the existing page
// header (a legacy tree's root page, converted in place so its ID, which
// the catalog records, stays the tree's).
func newPagedTreeAt(pool *storage.BufferPool, header uint32) (*pagedTree, error) {
	hdr, err := pool.GetPage(header)
	if err != nil {
		return nil, err
	}
	defer pool.Unpin(hdr)
	t := &pagedTree{pool: pool, header: header, height: 1}
	rootPg, err := pool.NewPage(storage.PageTypeLeaf)
	if err != nil {
		return nil, fmt.Errorf("failed to create tree root page: %w", err)
	}
	rootPg.WithDataWrite(func(d []byte) { initNode(d, rootPg.ID(), storage.PageTypeLeaf, 0) })
	rootPg.SetDirty(true)
	t.root = rootPg.ID()
	pool.Unpin(rootPg)
	t.pages.Store(1)
	t.writeHeaderTo(hdr)
	return t, nil
}

// openPagedTree opens the tree whose header page is header.
func openPagedTree(pool *storage.BufferPool, header uint32) (*pagedTree, error) {
	pg, err := pool.GetPage(header)
	if err != nil {
		return nil, err
	}
	defer pool.Unpin(pg)
	d := pg.Data()
	if !isPagedHeader(d) {
		return nil, fmt.Errorf("%w: page %d is no tree header", errCorruptNode, header)
	}
	b := d[pnBody:]
	if v := binary.LittleEndian.Uint16(b[4:]); v != pagedVersion {
		return nil, fmt.Errorf("btree: tree header %d has unsupported version %d", header, v)
	}
	t := &pagedTree{
		pool:   pool,
		header: header,
		root:   binary.LittleEndian.Uint32(b[8:]),
		height: int(binary.LittleEndian.Uint16(b[12:])),
	}
	t.count.Store(int64(binary.LittleEndian.Uint64(b[16:]))) // #nosec G115 -- a key count
	t.pages.Store(int64(binary.LittleEndian.Uint64(b[24:]))) // #nosec G115 -- a page count
	if t.root == 0 || t.height < 1 || t.height > 64 {
		return nil, fmt.Errorf("%w: tree header %d (root %d, height %d)", errCorruptNode, header, t.root, t.height)
	}
	return t, nil
}

// writeHeaderTo stores the tree's root, height and counts in its header.
func (t *pagedTree) writeHeaderTo(pg *storage.CachedPage) {
	pg.WithDataWrite(func(d []byte) {
		clear(d)
		binary.LittleEndian.PutUint32(d[0:4], t.header)
		d[4] = byte(storage.PageTypeLeaf)
		d[5] = storage.PageFlagChecksum
		b := d[pnBody:]
		binary.LittleEndian.PutUint32(b[0:], pagedMagic)
		binary.LittleEndian.PutUint16(b[4:], pagedVersion)
		binary.LittleEndian.PutUint32(b[8:], t.root)
		binary.LittleEndian.PutUint16(b[12:], uint16(t.height))       // #nosec G115 -- at most 64
		binary.LittleEndian.PutUint64(b[16:], uint64(t.count.Load())) // #nosec G115 -- non-negative
		binary.LittleEndian.PutUint64(b[24:], uint64(t.pages.Load())) // #nosec G115 -- non-negative
	})
	pg.SetDirty(true)
}

func (t *pagedTree) writeHeader() error {
	pg, err := t.pool.GetPage(t.header)
	if err != nil {
		return err
	}
	t.writeHeaderTo(pg)
	t.pool.Unpin(pg)
	return nil
}

// fail marks the tree failed after a write that could not complete.
func (t *pagedTree) fail(err error) error {
	if err != nil && t.failed == nil {
		t.failed = fmt.Errorf("btree: tree %d is unusable after a failed write: %w", t.header, err)
	}
	return err
}

// ---- pages ----

func (t *pagedTree) newNode(typ storage.PageType, right uint32) (*storage.CachedPage, error) {
	pg, err := t.pool.NewPage(typ)
	if err != nil {
		return nil, err
	}
	pg.WithDataWrite(func(d []byte) { initNode(d, pg.ID(), typ, right) })
	pg.SetDirty(true)
	t.pages.Add(1)
	return pg, nil
}

func (t *pagedTree) freePage(id uint32) error {
	t.pages.Add(-1)
	return t.pool.FreePage(id)
}

// node reads a node page and checks its type.
func (t *pagedTree) node(id uint32) (*storage.CachedPage, error) {
	pg, err := t.pool.GetPage(id)
	if err != nil {
		return nil, err
	}
	switch nodeType(pg.Data()) {
	case storage.PageTypeLeaf, storage.PageTypeInternal:
		return pg, nil
	}
	t.pool.Unpin(pg)
	return nil, fmt.Errorf("%w: page %d is not a node", errCorruptNode, id)
}

func (t *pagedTree) mutate(pg *storage.CachedPage, fn func(d []byte) error) error {
	var err error
	pg.WithDataWrite(func(d []byte) { err = fn(d) })
	pg.SetDirty(true)
	return err
}

// ---- overflow chains ----

// writeOverflow stores data in a new chain of overflow pages. The chain is
// written from its end, one page pinned at a time, so a value larger than
// the buffer pool (a 16 MiB row) still fits.
func (t *pagedTree) writeOverflow(data []byte) (uint32, error) {
	n := (len(data) + ovfCapacity - 1) / ovfCapacity
	var next uint32
	for i := n - 1; i >= 0; i-- {
		chunk := data[i*ovfCapacity:]
		if len(chunk) > ovfCapacity {
			chunk = chunk[:ovfCapacity]
		}
		pg, err := t.newNode(storage.PageTypeOverflow, next)
		if err != nil {
			if next != 0 {
				_ = t.freeOverflow(next)
			}
			return 0, err
		}
		pg.WithDataWrite(func(d []byte) {
			binary.LittleEndian.PutUint32(d[pnBody:], uint32(len(chunk))) // #nosec G115 -- at most ovfCapacity
			copy(d[pnBody+ovfHeader:], chunk)
		})
		next = pg.ID()
		t.pool.Unpin(pg)
	}
	return next, nil
}

// readOverflow reads n bytes from the chain starting at first.
func (t *pagedTree) readOverflow(first uint32, n int) ([]byte, error) {
	out := make([]byte, 0, n)
	seen := make(map[uint32]struct{})
	for id := first; len(out) < n; {
		if id == 0 {
			return nil, fmt.Errorf("%w: overflow chain ends early", errCorruptNode)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("%w: overflow chain cycle at page %d", errCorruptNode, id)
		}
		seen[id] = struct{}{}
		pg, err := t.pool.GetPage(id)
		if err != nil {
			return nil, err
		}
		d := pg.Data()
		if nodeType(d) != storage.PageTypeOverflow {
			t.pool.Unpin(pg)
			return nil, fmt.Errorf("%w: page %d is not an overflow page", errCorruptNode, id)
		}
		l := int(binary.LittleEndian.Uint32(d[pnBody:]))
		if l == 0 || l > ovfCapacity {
			t.pool.Unpin(pg)
			return nil, fmt.Errorf("%w: overflow page %d length %d", errCorruptNode, id, l)
		}
		if rest := n - len(out); l > rest {
			l = rest
		}
		out = append(out, d[pnBody+ovfHeader:pnBody+ovfHeader+l]...)
		id = nodeRight(d)
		t.pool.Unpin(pg)
	}
	return out, nil
}

// freeOverflow frees the chain starting at first.
func (t *pagedTree) freeOverflow(first uint32) error {
	seen := make(map[uint32]struct{})
	for id := first; id != 0; {
		if _, dup := seen[id]; dup {
			return fmt.Errorf("%w: overflow chain cycle at page %d", errCorruptNode, id)
		}
		seen[id] = struct{}{}
		pg, err := t.pool.GetPage(id)
		if err != nil {
			return err
		}
		next := nodeRight(pg.Data())
		t.pool.Unpin(pg)
		if err := t.freePage(id); err != nil {
			return err
		}
		id = next
	}
	return nil
}

// ---- cells ----

// cellKey returns the full key of a decoded cell (a view of the page when
// it is inline, a copy otherwise).
func (t *pagedTree) cellKey(c cellRef) ([]byte, error) {
	if c.keyLen <= len(c.local) {
		return c.local[:c.keyLen], nil
	}
	rest, err := t.readOverflow(c.overflow, c.keyLen-len(c.local))
	if err != nil {
		return nil, err
	}
	return append(append(make([]byte, 0, c.keyLen), c.local...), rest...), nil
}

// cellValue returns a leaf cell's value; copy reports whether it is a
// fresh slice (otherwise it is a view of the page).
func (t *pagedTree) cellValue(c cellRef) (v []byte, fresh bool, err error) {
	total := c.keyLen + c.valLen
	if total <= len(c.local) {
		return c.local[c.keyLen:total], false, nil
	}
	rest, err := t.readOverflow(c.overflow, total-len(c.local))
	if err != nil {
		return nil, false, err
	}
	payload := append(append(make([]byte, 0, total), c.local...), rest...)
	return payload[c.keyLen:], true, nil
}

// compareCell compares a cell's key with key.
func (t *pagedTree) compareCell(c cellRef, key []byte) (int, error) {
	if c.keyLen <= len(c.local) {
		return bytes.Compare(c.local[:c.keyLen], key), nil
	}
	n := len(c.local)
	if len(key) < n {
		if r := bytes.Compare(c.local[:len(key)], key); r != 0 {
			return r, nil
		}
		return 1, nil // key is a proper prefix of the cell's key
	}
	if r := bytes.Compare(c.local, key[:n]); r != 0 {
		return r, nil
	}
	full, err := t.cellKey(c)
	if err != nil {
		return 0, err
	}
	return bytes.Compare(full, key), nil
}

// search returns the first slot of node d whose key is >= key, and
// whether that key equals key.
func (t *pagedTree) search(d []byte, key []byte) (int, bool, error) {
	lo, hi := 0, nodeCount(d)
	leaf := nodeIsLeaf(d)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c, err := decodeCell(d, nodeSlot(d, mid), leaf)
		if err != nil {
			return 0, false, err
		}
		r, err := t.compareCell(c, key)
		if err != nil {
			return 0, false, err
		}
		switch {
		case r < 0:
			lo = mid + 1
		case r > 0:
			hi = mid
		default:
			return mid, true, nil
		}
	}
	return lo, false, nil
}

// childAt returns the i-th child pointer of internal node d (i == count:
// the rightmost child).
func childAt(d []byte, i int) (uint32, error) {
	if i == nodeCount(d) {
		return nodeRight(d), nil
	}
	c, err := cellAt(d, i)
	if err != nil {
		return 0, err
	}
	return c.child, nil
}

// setChildAt rewrites the i-th child pointer of internal node d.
func setChildAt(d []byte, i int, child uint32) {
	if i == nodeCount(d) {
		setNodeRight(d, child)
		return
	}
	setCellChild(d, nodeSlot(d, i), child)
}

// makeLeafCell encodes a leaf cell, spilling a long payload to overflow pages.
func (t *pagedTree) makeLeafCell(key, value []byte) ([]byte, error) {
	total := len(key) + len(value)
	payload := make([]byte, 0, total)
	payload = append(append(payload, key...), value...)
	var ovf uint32
	if total > maxLocalPayload {
		var err error
		if ovf, err = t.writeOverflow(payload[maxLocalPayload:]); err != nil {
			return nil, err
		}
	}
	return encodeCell(true, 0, len(key), len(value), payload, ovf), nil
}

// makeInternalCell encodes an internal cell for child holding keys < key.
func (t *pagedTree) makeInternalCell(child uint32, key []byte) ([]byte, error) {
	var ovf uint32
	if len(key) > maxLocalPayload {
		var err error
		if ovf, err = t.writeOverflow(key[maxLocalPayload:]); err != nil {
			return nil, err
		}
	}
	return encodeCell(false, child, len(key), 0, key, ovf), nil
}

// rawCellKey returns the full key of an encoded cell.
func (t *pagedTree) rawCellKey(cell []byte, leaf bool) ([]byte, error) {
	var page [storage.PageSize]byte
	off := pnEnd - len(cell)
	copy(page[off:], cell)
	c, err := decodeCell(page[:], off, leaf)
	if err != nil {
		return nil, err
	}
	k, err := t.cellKey(c)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), k...), nil
}

// shortestSeparator returns the shortest prefix of hi that sorts after lo
// (lo < hi): keys below it go left, keys at or above it go right.
func shortestSeparator(lo, hi []byte) []byte {
	n := 0
	for n < len(lo) && n < len(hi) && lo[n] == hi[n] {
		n++
	}
	if n < len(hi) {
		return append([]byte(nil), hi[:n+1]...)
	}
	return append([]byte(nil), hi...)
}

// ---- descent ----

type pathFrame struct {
	id  uint32
	idx int // child index taken (count: the rightmost child)
}

// descend walks from the root to the leaf that holds key, returning the
// internal nodes passed and the leaf.
func (t *pagedTree) descend(key []byte) ([]pathFrame, uint32, error) {
	path, leaf, _, err := t.descendBounded(key, false)
	return path, leaf, err
}

// descendBounded is descend that can also return the leaf's upper bound
// (with bound set): the separator right of the deepest child taken, which
// every key of the leaf is below (nil for the rightmost leaf).
func (t *pagedTree) descendBounded(key []byte, bound bool) ([]pathFrame, uint32, []byte, error) {
	var hi []byte
	path := make([]pathFrame, 0, t.height)
	id := t.root
	for level := t.height; level > 1; level-- {
		pg, err := t.node(id)
		if err != nil {
			return nil, 0, nil, err
		}
		d := pg.Data()
		if nodeIsLeaf(d) {
			t.pool.Unpin(pg)
			return nil, 0, nil, fmt.Errorf("%w: leaf %d above the leaf level", errCorruptNode, id)
		}
		i, found, err := t.search(d, key)
		if err == nil && found {
			i++
		}
		var child uint32
		if err == nil {
			child, err = childAt(d, i)
		}
		if err == nil && bound && i < nodeCount(d) {
			var c cellRef
			if c, err = cellAt(d, i); err == nil {
				var k []byte
				if k, err = t.cellKey(c); err == nil {
					hi = append(hi[:0], k...)
				}
			}
		}
		t.pool.Unpin(pg)
		if err != nil {
			return nil, 0, nil, err
		}
		path = append(path, pathFrame{id: id, idx: i})
		id = child
	}
	return path, id, hi, nil
}

// ---- reads ----

func (t *pagedTree) get(key []byte) ([]byte, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.failed != nil {
		return nil, t.failed
	}
	return t.getLocked(key)
}

// getLocked is get for callers holding mu.
func (t *pagedTree) getLocked(key []byte) ([]byte, error) {
	_, leaf, err := t.descend(key)
	if err != nil {
		return nil, err
	}
	pg, err := t.node(leaf)
	if err != nil {
		return nil, err
	}
	defer t.pool.Unpin(pg)
	d := pg.Data()
	i, found, err := t.search(d, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrKeyNotFound
	}
	c, err := cellAt(d, i)
	if err != nil {
		return nil, err
	}
	v, fresh, err := t.cellValue(c)
	if err != nil {
		return nil, err
	}
	if !fresh {
		v = append([]byte(nil), v...)
	}
	return v, nil
}

// ---- writes ----

// histRecorder receives, before a write, the value it replaces (present
// false: the key did not exist) when want reports that snapshots need it.
// Both run under the tree's write latch.
type histRecorder interface {
	want() bool
	record(key []byte, old []byte, present bool)
}

// put inserts or replaces key's value. Callers hold mu and the gate.
func (t *pagedTree) put(key, value []byte, rec histRecorder) error {
	path, leafID, err := t.descend(key)
	if err != nil {
		return err
	}
	_, err = t.putAt(path, leafID, key, value, rec)
	return err
}

// leafCursor remembers the leaf a sorted batch of puts last wrote
// (PutBatch): a key from the one the leaf was found for up to its bound
// goes to it without descending from the root again.
type leafCursor struct {
	ok    bool
	path  []pathFrame
	leaf  uint32
	from  []byte // the key the leaf was found for
	bound []byte // nil: the rightmost leaf
}

// putCursor is put through c.
func (t *pagedTree) putCursor(key, value []byte, rec histRecorder, c *leafCursor) error {
	if !c.ok || bytes.Compare(key, c.from) < 0 || (c.bound != nil && bytes.Compare(key, c.bound) >= 0) {
		path, leaf, bound, err := t.descendBounded(key, true)
		if err != nil {
			return err
		}
		*c = leafCursor{ok: true, path: path, leaf: leaf, from: append(c.from[:0], key...), bound: bound}
	}
	split, err := t.putAt(c.path, c.leaf, key, value, rec)
	if err != nil || split {
		c.ok = false // the leaf (and maybe its parents) changed shape
	}
	return err
}

// putAt writes key into leaf leafID, reached through path; split reports
// that the leaf split.
func (t *pagedTree) putAt(path []pathFrame, leafID uint32, key, value []byte, rec histRecorder) (split bool, err error) {
	pg, err := t.node(leafID)
	if err != nil {
		return false, err
	}
	defer t.pool.Unpin(pg)
	d := pg.Data()
	i, found, err := t.search(d, key)
	if err != nil {
		return false, err
	}
	var oldOverflow uint32
	wantOld := rec != nil && rec.want()
	if found {
		c, err := cellAt(d, i)
		if err != nil {
			return false, err
		}
		if wantOld {
			v, _, err := t.cellValue(c)
			if err != nil {
				return false, err
			}
			rec.record(key, append([]byte(nil), v...), true)
		}
		oldOverflow = c.overflow
	} else if wantOld {
		rec.record(key, nil, false)
	}
	cell, err := t.makeLeafCell(key, value)
	if err != nil {
		return false, err
	}
	// An append to the rightmost leaf (keys arriving in order: AUTO_INCREMENT
	// ids, timestamps) splits off just the new entry, leaving the old leaf
	// full; a split in the middle left every page of a sequential load half
	// empty, doubling the file.
	appending := !found && i == nodeCount(d) && nodeRight(d) == 0
	var fits bool
	err = t.mutate(pg, func(d []byte) error {
		if found {
			removeCellAt(d, i)
		}
		var err error
		fits, err = insertCellAt(d, i, cell)
		return err
	})
	if err != nil {
		return false, t.fail(err)
	}
	if oldOverflow != 0 {
		if err := t.freeOverflow(oldOverflow); err != nil {
			return false, t.fail(err)
		}
	}
	if !found {
		t.count.Add(1)
	}
	if !fits {
		cells, err := nodeCells(d)
		if err != nil {
			return false, t.fail(err)
		}
		cells = append(cells, nil)
		copy(cells[i+1:], cells[i:])
		cells[i] = cell
		at := splitPoint(cells)
		if appending {
			at = len(cells) - 1
		}
		if err := t.splitLeaf(path, pg, cells, at); err != nil {
			return true, t.fail(err)
		}
		return true, nil
	}
	return false, nil
}

// splitPoint returns the index at which cells split into two halves of
// about equal size that each fit a page.
func splitPoint(cells [][]byte) int {
	total := cellsSize(cells)
	acc := 0
	for i, c := range cells {
		if acc+len(c)+2 > total/2 && i > 0 {
			if cellsSize(cells[i:]) <= pnUsable {
				return i
			}
		}
		acc += len(c) + 2
	}
	return len(cells) - 1
}

// splitLeaf rewrites leaf pg (whose cells, the new one included, are
// cells) as two leaves, cells[:m] and cells[m:], and links the new one
// into the parent.
func (t *pagedTree) splitLeaf(path []pathFrame, pg *storage.CachedPage, cells [][]byte, m int) error {
	left, right := cells[:m], cells[m:]
	if cellsSize(left) > pnUsable || cellsSize(right) > pnUsable {
		return fmt.Errorf("btree: leaf split of %d cells does not fit", len(cells))
	}
	loKey, err := t.rawCellKey(left[len(left)-1], true)
	if err != nil {
		return err
	}
	hiKey, err := t.rawCellKey(right[0], true)
	if err != nil {
		return err
	}
	sep := shortestSeparator(loKey, hiKey)
	sib, err := t.newNode(storage.PageTypeLeaf, nodeRight(pg.Data()))
	if err != nil {
		return err
	}
	defer t.pool.Unpin(sib)
	if err := t.mutate(sib, func(d []byte) error { return writeNodeCells(d, right, nodeRight(pg.Data())) }); err != nil {
		return err
	}
	if err := t.mutate(pg, func(d []byte) error { return writeNodeCells(d, left, sib.ID()) }); err != nil {
		return err
	}
	sepCell, err := t.makeInternalCell(pg.ID(), sep)
	if err != nil {
		return err
	}
	return t.insertIntoParent(path, pg.ID(), sepCell, sib.ID())
}

// insertIntoParent links right, the new right half of left, into the
// parent of left with sepCell (an internal cell for left).
func (t *pagedTree) insertIntoParent(path []pathFrame, left uint32, sepCell []byte, right uint32) error {
	if len(path) == 0 {
		root, err := t.newNode(storage.PageTypeInternal, right)
		if err != nil {
			return err
		}
		defer t.pool.Unpin(root)
		if err := t.mutate(root, func(d []byte) error { return writeNodeCells(d, [][]byte{sepCell}, right) }); err != nil {
			return err
		}
		t.root = root.ID()
		t.height++
		return nil
	}
	f := path[len(path)-1]
	pg, err := t.node(f.id)
	if err != nil {
		return err
	}
	defer t.pool.Unpin(pg)
	var fits bool
	err = t.mutate(pg, func(d []byte) error {
		var err error
		if fits, err = insertCellAt(d, f.idx, sepCell); err != nil || !fits {
			return err
		}
		setChildAt(d, f.idx+1, right)
		return nil
	})
	if err != nil || fits {
		return err
	}
	d := pg.Data()
	cells, err := nodeCells(d)
	if err != nil {
		return err
	}
	rightmost := nodeRight(d)
	cells = append(cells, nil)
	copy(cells[f.idx+1:], cells[f.idx:])
	cells[f.idx] = sepCell
	if f.idx+1 < len(cells) {
		c := append([]byte(nil), cells[f.idx+1]...)
		binary.LittleEndian.PutUint32(c[1:], right)
		cells[f.idx+1] = c
	} else {
		rightmost = right
	}
	// The middle cell moves up; its child becomes the left half's
	// rightmost child.
	m := splitPoint(cells)
	if f.idx == len(cells)-1 && len(cells) >= 3 {
		// The new separator is the node's last: an append (see put), so
		// the left half keeps every old cell but the one that moves up.
		m = len(cells) - 2
	}
	if m == 0 {
		m = 1
	}
	if m >= len(cells)-1 {
		m = len(cells) - 2
	}
	mid := cells[m]
	leftCells, rightCells := cells[:m], cells[m+1:]
	midChild := binary.LittleEndian.Uint32(mid[1:])
	sib, err := t.newNode(storage.PageTypeInternal, rightmost)
	if err != nil {
		return err
	}
	defer t.pool.Unpin(sib)
	if err := t.mutate(sib, func(d []byte) error { return writeNodeCells(d, rightCells, rightmost) }); err != nil {
		return err
	}
	if err := t.mutate(pg, func(d []byte) error { return writeNodeCells(d, leftCells, midChild) }); err != nil {
		return err
	}
	up := append([]byte(nil), mid...)
	binary.LittleEndian.PutUint32(up[1:], pg.ID())
	return t.insertIntoParent(path[:len(path)-1], pg.ID(), up, sib.ID())
}

// del removes key. Callers hold mu and the gate.
func (t *pagedTree) del(key []byte, rec histRecorder) (bool, error) {
	path, leafID, err := t.descend(key)
	if err != nil {
		return false, err
	}
	pg, err := t.node(leafID)
	if err != nil {
		return false, err
	}
	d := pg.Data()
	i, found, err := t.search(d, key)
	if err != nil || !found {
		t.pool.Unpin(pg)
		return false, err
	}
	c, err := cellAt(d, i)
	if err != nil {
		t.pool.Unpin(pg)
		return false, err
	}
	if rec != nil && rec.want() {
		v, _, err := t.cellValue(c)
		if err != nil {
			t.pool.Unpin(pg)
			return false, err
		}
		rec.record(key, append([]byte(nil), v...), true)
	}
	ovf := c.overflow
	_ = t.mutate(pg, func(d []byte) error { removeCellAt(d, i); return nil })
	t.pool.Unpin(pg)
	t.count.Add(-1)
	if ovf != 0 {
		if err := t.freeOverflow(ovf); err != nil {
			return true, t.fail(err)
		}
	}
	return true, t.fail(t.rebalance(path, leafID))
}

// rebalance merges node id, which just lost a cell, with a sibling when
// both fit one page, and shrinks the tree when the root empties.
func (t *pagedTree) rebalance(path []pathFrame, id uint32) error {
	for {
		merged, err := t.mergeStep(path, id)
		if err != nil || !merged {
			return err
		}
		id = path[len(path)-1].id
		path = path[:len(path)-1]
	}
}

// mergeStep is one level of rebalance; merged reports that node id was
// merged with a sibling, so its parent lost a cell and is checked next.
func (t *pagedTree) mergeStep(path []pathFrame, id uint32) (merged bool, err error) {
	pg, err := t.node(id)
	if err != nil {
		return false, err
	}
	d := pg.Data()
	if len(path) == 0 {
		// The root: an internal root without cells hands over to its only child.
		shrink := !nodeIsLeaf(d) && nodeCount(d) == 0
		child := nodeRight(d)
		t.pool.Unpin(pg)
		if !shrink {
			return false, nil
		}
		t.root = child
		t.height--
		return false, t.freePage(id)
	}
	used, err := nodeUsed(d)
	leaf := nodeIsLeaf(d)
	t.pool.Unpin(pg)
	if err != nil || used >= pnUsable/4 {
		return false, err
	}
	f := path[len(path)-1]
	parent, err := t.node(f.id)
	if err != nil {
		return false, err
	}
	pd := parent.Data()
	pn := nodeCount(pd)
	if pn == 0 {
		t.pool.Unpin(parent)
		return false, nil
	}
	sepIdx := f.idx // merge child sepIdx with child sepIdx+1
	if f.idx == pn {
		sepIdx = pn - 1
	}
	leftID, err1 := childAt(pd, sepIdx)
	rightID, err2 := childAt(pd, sepIdx+1)
	sep, err3 := cellAt(pd, sepIdx)
	if err := errors.Join(err1, err2, err3); err != nil {
		t.pool.Unpin(parent)
		return false, err
	}
	sepRaw := append([]byte(nil), pd[sep.off:sep.off+sep.size]...)

	readCells := func(id uint32) ([][]byte, uint32, error) {
		p, err := t.node(id)
		if err != nil {
			return nil, 0, err
		}
		defer t.pool.Unpin(p)
		cells, err := nodeCells(p.Data())
		return cells, nodeRight(p.Data()), err
	}
	lcells, lright, err := readCells(leftID)
	if err != nil {
		t.pool.Unpin(parent)
		return false, err
	}
	rcells, rright, err := readCells(rightID)
	if err != nil {
		t.pool.Unpin(parent)
		return false, err
	}
	var all [][]byte
	if leaf {
		all = append(lcells, rcells...)
	} else {
		down := sepRaw
		binary.LittleEndian.PutUint32(down[1:], lright)
		all = append(append(lcells, down), rcells...)
	}
	if cellsSize(all) > pnUsable {
		// No merge: share the cells with the sibling instead. Without it an
		// internal node next to a full sibling (sequential inserts leave
		// them full) drained to no separators, and the leaf below it, with
		// no sibling to merge with, stayed empty.
		err := t.redistribute(parent, sepIdx, sep, leftID, rightID, all, leaf, rright)
		t.pool.Unpin(parent)
		return false, err
	}
	lp, err := t.node(leftID)
	if err != nil {
		t.pool.Unpin(parent)
		return false, err
	}
	err = t.mutate(lp, func(d []byte) error { return writeNodeCells(d, all, rright) })
	t.pool.Unpin(lp)
	if err != nil {
		t.pool.Unpin(parent)
		return false, err
	}
	_ = t.mutate(parent, func(d []byte) error {
		removeCellAt(d, sepIdx)
		setChildAt(d, sepIdx, leftID)
		return nil
	})
	t.pool.Unpin(parent)
	if leaf && sep.overflow != 0 {
		// The separator's key does not move down into a leaf.
		if err := t.freeOverflow(sep.overflow); err != nil {
			return false, err
		}
	}
	return true, t.freePage(rightID)
}

// redistribute shares all, the cells of siblings leftID and rightID (with
// the separator between them moved down for internal nodes), between the
// two when they do not fit one page, and puts the new separator in the
// parent at sepIdx. Leaves split by bytes under a shortest separator;
// internal nodes send their middle cell up. Nothing changes when the parent
// would not fit the new separator.
func (t *pagedTree) redistribute(parent *storage.CachedPage, sepIdx int, sep cellRef, leftID, rightID uint32, all [][]byte, leaf bool, rright uint32) error {
	if len(all) < 3 {
		return nil
	}
	m := splitPoint(all)
	var left, right [][]byte
	var leftRight uint32
	var sepCell []byte
	if leaf {
		if m < 1 || m > len(all)-1 {
			return nil
		}
		left, right = all[:m], all[m:]
		lo, err := t.rawCellKey(left[len(left)-1], true)
		if err != nil {
			return err
		}
		hi, err := t.rawCellKey(right[0], true)
		if err != nil {
			return err
		}
		leftRight = rightID
		if sepCell, err = t.makeInternalCell(leftID, shortestSeparator(lo, hi)); err != nil {
			return err
		}
	} else {
		if m < 1 {
			m = 1
		}
		if m > len(all)-2 {
			m = len(all) - 2
		}
		mid := all[m]
		left, right = all[:m], all[m+1:]
		leftRight = binary.LittleEndian.Uint32(mid[1:])
		sepCell = append([]byte(nil), mid...)
		binary.LittleEndian.PutUint32(sepCell[1:], leftID)
	}
	dropSep := func() error {
		if leaf {
			var page [storage.PageSize]byte
			off := pnEnd - len(sepCell)
			copy(page[off:], sepCell)
			if c, err := decodeCell(page[:], off, false); err == nil && c.overflow != 0 {
				return t.freeOverflow(c.overflow)
			}
		}
		return nil
	}
	if cellsSize(left) > pnUsable || cellsSize(right) > pnUsable {
		return dropSep()
	}
	pcells, err := nodeCells(parent.Data())
	if err != nil {
		return err
	}
	pcells[sepIdx] = sepCell
	if cellsSize(pcells) > pnUsable {
		return dropSep()
	}
	lp, err := t.node(leftID)
	if err != nil {
		return err
	}
	err = t.mutate(lp, func(d []byte) error { return writeNodeCells(d, left, leftRight) })
	t.pool.Unpin(lp)
	if err != nil {
		return err
	}
	rp, err := t.node(rightID)
	if err != nil {
		return err
	}
	err = t.mutate(rp, func(d []byte) error { return writeNodeCells(d, right, rright) })
	t.pool.Unpin(rp)
	if err != nil {
		return err
	}
	if err := t.mutate(parent, func(d []byte) error { return writeNodeCells(d, pcells, nodeRight(d)) }); err != nil {
		return err
	}
	if leaf && sep.overflow != 0 {
		// The old separator was only a separator: its key is gone.
		return t.freeOverflow(sep.overflow)
	}
	return nil
}

// ---- iteration ----

// cursor walks a tree's entries in key order (either direction). It keeps
// page IDs only, so callers hold mu (shared) while they use it.
type cursor struct {
	t     *pagedTree
	path  []pathFrame
	leaf  uint32
	idx   int
	valid bool
}

// descendEdge goes down from node id to its leftmost (or rightmost) leaf.
func (cu *cursor) descendEdge(id uint32, levels int, last bool) error {
	t := cu.t
	for ; levels > 1; levels-- {
		pg, err := t.node(id)
		if err != nil {
			return err
		}
		d := pg.Data()
		i := 0
		if last {
			i = nodeCount(d)
		}
		child, err := childAt(d, i)
		t.pool.Unpin(pg)
		if err != nil {
			return err
		}
		cu.path = append(cu.path, pathFrame{id: id, idx: i})
		id = child
	}
	cu.leaf = id
	pg, err := t.node(id)
	if err != nil {
		return err
	}
	n := nodeCount(pg.Data())
	t.pool.Unpin(pg)
	if last {
		cu.idx = n - 1
	} else {
		cu.idx = 0
	}
	// An empty leaf leaves the cursor invalid; nextLeaf and prevLeaf go on
	// to the next one, and first and last too.
	cu.valid = n > 0
	return nil
}

// first and last position a cursor at the tree's first or last entry. The
// edge leaf may be empty in a tree of any height, not only as an empty
// root: deletes leave an internal node that cannot merge with a full
// sibling with no separators over an empty leaf. Stopping there made a full
// scan of a table with rows read nothing.
func (t *pagedTree) first() (*cursor, error) {
	cu := &cursor{t: t}
	if err := cu.descendEdge(t.root, t.height, false); err != nil || cu.valid {
		return cu, err
	}
	return cu, cu.nextLeaf()
}

func (t *pagedTree) last() (*cursor, error) {
	cu := &cursor{t: t}
	if err := cu.descendEdge(t.root, t.height, true); err != nil || cu.valid {
		return cu, err
	}
	return cu, cu.prevLeaf()
}

// seek positions a cursor at the first key >= key (after: > key).
func (t *pagedTree) seek(key []byte, after bool) (*cursor, error) {
	path, leaf, err := t.descend(key)
	if err != nil {
		return nil, err
	}
	cu := &cursor{t: t, path: path, leaf: leaf}
	pg, err := t.node(leaf)
	if err != nil {
		return nil, err
	}
	d := pg.Data()
	i, found, err := t.search(d, key)
	n := nodeCount(d)
	t.pool.Unpin(pg)
	if err != nil {
		return nil, err
	}
	if found && after {
		i++
	}
	cu.idx = i
	cu.valid = true
	if i >= n {
		return cu, cu.nextLeaf()
	}
	return cu, nil
}

// seekBefore positions a cursor at the last key < key.
func (t *pagedTree) seekBefore(key []byte) (*cursor, error) {
	cu, err := t.seek(key, false)
	if err != nil {
		return nil, err
	}
	if !cu.valid {
		return t.last()
	}
	return cu, cu.prev()
}

// nextLeaf moves to the first entry of the next non-empty leaf.
func (cu *cursor) nextLeaf() error {
	t := cu.t
	for {
		k := len(cu.path) - 1
		for k >= 0 {
			pg, err := t.node(cu.path[k].id)
			if err != nil {
				return err
			}
			n := nodeCount(pg.Data())
			t.pool.Unpin(pg)
			if cu.path[k].idx < n {
				break
			}
			k--
		}
		if k < 0 {
			cu.valid = false
			return nil
		}
		cu.path[k].idx++
		pg, err := t.node(cu.path[k].id)
		if err != nil {
			return err
		}
		child, err := childAt(pg.Data(), cu.path[k].idx)
		t.pool.Unpin(pg)
		if err != nil {
			return err
		}
		cu.path = cu.path[:k+1]
		if err := cu.descendEdge(child, t.height-k-1, false); err != nil {
			return err
		}
		if cu.valid {
			return nil
		}
	}
}

// prevLeaf moves to the last entry of the previous non-empty leaf.
func (cu *cursor) prevLeaf() error {
	t := cu.t
	for {
		k := len(cu.path) - 1
		for k >= 0 && cu.path[k].idx == 0 {
			k--
		}
		if k < 0 {
			cu.valid = false
			return nil
		}
		cu.path[k].idx--
		pg, err := t.node(cu.path[k].id)
		if err != nil {
			return err
		}
		child, err := childAt(pg.Data(), cu.path[k].idx)
		t.pool.Unpin(pg)
		if err != nil {
			return err
		}
		cu.path = cu.path[:k+1]
		if err := cu.descendEdge(child, t.height-k-1, true); err != nil {
			return err
		}
		if cu.valid {
			return nil
		}
	}
}

func (cu *cursor) next() error {
	pg, err := cu.t.node(cu.leaf)
	if err != nil {
		return err
	}
	n := nodeCount(pg.Data())
	cu.t.pool.Unpin(pg)
	cu.idx++
	if cu.idx < n {
		return nil
	}
	return cu.nextLeaf()
}

func (cu *cursor) prev() error {
	cu.idx--
	if cu.idx >= 0 {
		return nil
	}
	return cu.prevLeaf()
}

// entry reads the cursor's key and value. With wantValue false only the
// key is read. The returned slices are copies.
func (cu *cursor) entry(wantValue bool) (key, value []byte, err error) {
	pg, err := cu.t.node(cu.leaf)
	if err != nil {
		return nil, nil, err
	}
	defer cu.t.pool.Unpin(pg)
	c, err := cellAt(pg.Data(), cu.idx)
	if err != nil {
		return nil, nil, err
	}
	k, err := cu.t.cellKey(c)
	if err != nil {
		return nil, nil, err
	}
	key = append([]byte(nil), k...)
	if wantValue {
		v, fresh, err := cu.t.cellValue(c)
		if err != nil {
			return nil, nil, err
		}
		if !fresh {
			v = append([]byte(nil), v...)
		}
		value = v
	}
	return key, value, nil
}

// leafEntries visits the cursor's leaf from its position to the end,
// passing page views (fn must not keep them), and leaves the cursor at the
// next leaf. fn returns false to stop.
func (cu *cursor) leafEntries(fn func(key, value []byte) (bool, error)) (bool, error) {
	t := cu.t
	pg, err := t.node(cu.leaf)
	if err != nil {
		return false, err
	}
	d := pg.Data()
	n := nodeCount(d)
	for ; cu.idx < n; cu.idx++ {
		c, err := cellAt(d, cu.idx)
		if err != nil {
			t.pool.Unpin(pg)
			return false, err
		}
		k, err := t.cellKey(c)
		if err != nil {
			t.pool.Unpin(pg)
			return false, err
		}
		v, _, err := t.cellValue(c)
		if err != nil {
			t.pool.Unpin(pg)
			return false, err
		}
		more, err := fn(k, v)
		if err != nil || !more {
			t.pool.Unpin(pg)
			return false, err
		}
	}
	t.pool.Unpin(pg)
	return true, cu.nextLeaf()
}

// ascend calls fn for every entry with start <= key <= end (nil: open) in
// order, passing page views, until fn returns false. Callers hold mu.
func (t *pagedTree) ascend(start, end []byte, fn func(key, value []byte) bool) error {
	var cu *cursor
	var err error
	if start != nil {
		cu, err = t.seek(start, false)
	} else {
		cu, err = t.first()
	}
	if err != nil {
		return err
	}
	for cu.valid {
		more, err := cu.leafEntries(func(k, v []byte) (bool, error) {
			if end != nil && bytes.Compare(k, end) > 0 {
				return false, nil
			}
			return fn(k, v), nil
		})
		if err != nil || !more {
			return err
		}
	}
	return nil
}

// pageIDs returns the tree's header, node and overflow pages.
func (t *pagedTree) pageIDs() ([]uint32, error) {
	ids := []uint32{t.header}
	var walk func(id uint32, level int) error
	walk = func(id uint32, level int) error {
		ids = append(ids, id)
		pg, err := t.node(id)
		if err != nil {
			return err
		}
		d := pg.Data()
		n := nodeCount(d)
		leaf := nodeIsLeaf(d)
		var children, chains []uint32
		for i := 0; i < n; i++ {
			c, err := cellAt(d, i)
			if err != nil {
				t.pool.Unpin(pg)
				return err
			}
			if c.overflow != 0 {
				chains = append(chains, c.overflow)
			}
			if !leaf {
				children = append(children, c.child)
			}
		}
		if !leaf {
			children = append(children, nodeRight(d))
		}
		t.pool.Unpin(pg)
		for _, first := range chains {
			seenOvf := make(map[uint32]struct{})
			for id := first; id != 0; {
				if _, dup := seenOvf[id]; dup {
					return fmt.Errorf("%w: overflow chain cycle at page %d", errCorruptNode, id)
				}
				seenOvf[id] = struct{}{}
				ids = append(ids, id)
				p, err := t.pool.GetPage(id)
				if err != nil {
					return err
				}
				id = nodeRight(p.Data())
				t.pool.Unpin(p)
			}
		}
		if leaf != (level == 1) {
			return fmt.Errorf("%w: page %d at level %d", errCorruptNode, id, level)
		}
		for _, c := range children {
			if err := walk(c, level-1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(t.root, t.height); err != nil {
		return nil, err
	}
	return ids, nil
}
