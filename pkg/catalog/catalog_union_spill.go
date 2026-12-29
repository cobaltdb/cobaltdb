package catalog

import (
	"bufio"
	"fmt"
	"hash/maphash"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Streamed derived UNIONs. A derived UNION (executeCTEUnion) returned its
// whole result, and UNION held every distinct row to find repeats: SELECT
// COUNT(*) FROM (SELECT * FROM t UNION SELECT * FROM t) u over 1M rows
// peaked at 900 MB. When the derived table is read a batch at a time
// (catalog_derived_stream.go) and the UNION has no ORDER BY, LIMIT or
// OFFSET of its own, eachUnionBatch passes its rows on as they are made
// instead:
//
//   - the left side's rows are held until the right side's first rows
//     settle the text/number conversions (unionMerge), in memory up to
//     unionSpillBytes and then in a scratch file (unionHold);
//   - UNION remembers the rows it passed by their dedupe keys, not the
//     rows (keyDedupe): 32 bits of each key's hash in memory, the keys
//     themselves in memory up to keyLogMemBytes and then in a scratch
//     file, read back to confirm a repeat.
//
// Rows go out in the order the held result has them.

// unionSpillBytes is what a streamed UNION holds in memory of left rows
// before using a scratch file (of row keys an eighth of it,
// keyLogMemBytes).
var unionSpillBytes atomic.Int64

func init() {
	unionSpillBytes.Store(32 << 20)
	if v := os.Getenv("COBALTDB_UNION_SPILL_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			unionSpillBytes.Store(n)
		}
	}
}

// SetUnionSpillBytes sets unionSpillBytes and returns a function restoring
// it (tests).
func SetUnionSpillBytes(n int64) func() {
	old := unionSpillBytes.Swap(n)
	return func() { unionSpillBytes.Store(old) }
}

// unionSpills counts the scratch files streamed UNIONs made
// (UnionSpillCount).
var unionSpills atomic.Int64

// UnionSpillCount is the number of scratch files streamed UNIONs made.
func UnionSpillCount() int64 { return unionSpills.Load() }

// newRowSpool makes a spool of rows in a new scratch file; ok is false
// when the database has no scratch files.
func (c *Catalog) newRowSpool(cols []string, kind string) (*rowSpool, bool, error) {
	p := c.scratchPrefix.Load()
	if p == nil || *p == "" {
		return nil, false, nil
	}
	f, err := storage.CreateScratchFile(fmt.Sprintf("%s%d-%s%d", *p, os.Getpid(), kind, spillFiles.Add(1)))
	if err != nil {
		return nil, true, fmt.Errorf("row spool: %w", err)
	}
	spool := &rowSpool{columns: cols, file: f}
	spool.w = bufio.NewWriterSize(spool, 1<<20)
	return spool, true, nil
}

// unionHold holds a UNION's left rows until they go out. spill: past
// unionSpillBytes they move to a scratch file; detach: rows kept in
// memory are copied (a sink's rows are valid only during its call).
type unionHold struct {
	c      *Catalog
	spill  bool
	detach bool
	rows   [][]interface{}
	bytes  int64
	spool  *rowSpool
	one    [][]interface{}
}

func (h *unionHold) add(row []interface{}) error {
	if h.spool != nil {
		h.one = append(h.one[:0], row)
		return h.spool.add(nil, h.one)
	}
	if h.detach {
		row = detachRow(row, nil)
	}
	h.rows = append(h.rows, row)
	if !h.spill {
		return nil
	}
	h.bytes += heldRowBytes(row)
	if h.bytes <= unionSpillBytes.Load() {
		return nil
	}
	spool, ok, err := h.c.newRowSpool(nil, "u")
	if err != nil || !ok {
		h.spill = ok
		return err
	}
	unionSpills.Add(1)
	h.spool = spool
	err = spool.add(nil, h.rows)
	h.rows, h.bytes = nil, 0
	return err
}

// each passes the held rows in order.
func (h *unionHold) each(fn func([]interface{}) error) error {
	if h.spool == nil {
		for _, row := range h.rows {
			if err := fn(row); err != nil {
				return err
			}
		}
		return nil
	}
	return h.spool.replay(func(_ []string, rows [][]interface{}) error {
		for _, row := range rows {
			if err := fn(row); err != nil {
				return err
			}
		}
		return nil
	})
}

// close drops the held rows.
func (h *unionHold) close() {
	h.rows = nil
	if h.spool != nil {
		h.spool.close()
		h.spool = nil
	}
}

// heldRowBytes estimates the memory row takes.
func heldRowBytes(row []interface{}) int64 {
	n := int64(24 + 16*len(row))
	for _, v := range row {
		switch x := v.(type) {
		case string:
			n += int64(len(x))
		case StringBox:
			if x.ptr != nil {
				n += 16 + int64(len(*x.ptr))
			}
		case []byte:
			n += int64(len(x))
		case query.Decimal:
			n += int64(len(x))
		case query.JSONText:
			n += int64(len(x))
		}
	}
	return n
}

// keyDedupe tells rows met before (equal keys:
// rowKeyForDedup(FoldRowForCompare(row, folds))) from new ones, keeping
// the keys of the new ones: a log of them, held in memory (tail) until it
// passes keyLogMemBytes, then written to a scratch file a MiB at a time.
// The keys are found through an open-addressing table of 64-bit slots
// (the key hash's high 32 bits, then the key's index + 1), about 15 bytes
// a key with the log's 8-byte end offset; a key is read back from the
// log only when its slot's hash bits match.
type keyDedupe struct {
	c      *Catalog
	folds  RowFolds
	slots  []uint64 // hash>>32<<32 | index+1; 0 = empty; a power of two long
	ends   []int64  // per key: its end in the log (it starts at the previous one's)
	miss   int      // slot+1 where find last stopped at an empty slot
	missH  uint64   // the hash it was looking for
	tail   []byte   // the log from tailAt on, not written
	tailAt int64
	file   *storage.ScratchFile
	noFile bool // no scratch files: the log stays in memory
	buf    []byte
	key    func([]interface{}) string // the rows' key, when not the default
}

// keyLogMemBytes is how much of a keyDedupe's log stays in memory: an
// eighth of unionSpillBytes, as the log is read only to confirm a hash
// match (a repeated row), unlike held rows.
func keyLogMemBytes() int64 { return unionSpillBytes.Load() / 8 }

func newKeyDedupe(c *Catalog, folds RowFolds) *keyDedupe {
	return &keyDedupe{c: c, folds: folds}
}

// add reports whether row is new, remembering it if so.
func (d *keyDedupe) add(row []interface{}) (bool, error) {
	k, h := d.rowKey(row)
	i, err := d.find(k, h)
	if err != nil || i >= 0 {
		return false, err
	}
	_, err = d.insert(k, h)
	return true, err
}

// rowKey returns row's key and its hash.
func (d *keyDedupe) rowKey(row []interface{}) (string, uint64) {
	var k string
	if d.key != nil {
		k = d.key(row)
	} else {
		k = rowKeyForDedup(FoldRowForCompare(row, d.folds))
	}
	return k, maphash.String(unionHashSeed, k)
}

// find returns the index of key k (hash h), or -1.
func (d *keyDedupe) find(k string, h uint64) (int, error) {
	if len(d.slots) == 0 {
		return -1, nil
	}
	mask := uint64(len(d.slots) - 1)
	tag := h >> 32
	for p := tag & mask; ; p = (p + 1) & mask {
		s := d.slots[p]
		if s == 0 {
			d.miss, d.missH = int(p)+1, h // #nosec G115 -- a slot index
			return -1, nil
		}
		if s>>32 != tag {
			continue
		}
		i := int(uint32(s)) - 1 // #nosec G115 -- the low half holds index+1
		kept, err := d.keyAt(i)
		if err != nil {
			return -1, err
		}
		if string(kept) == k {
			return i, nil
		}
	}
}

// insert remembers key k (hash h, not found), returning its index.
func (d *keyDedupe) insert(k string, h uint64) (int, error) {
	if (len(d.ends)+1)*4 > len(d.slots)*3 {
		d.grow()
	}
	i := len(d.ends)
	p := d.miss - 1
	if d.miss == 0 || d.missH != h {
		mask := uint64(len(d.slots) - 1)
		q := (h >> 32) & mask
		for d.slots[q] != 0 {
			q = (q + 1) & mask
		}
		p = int(q) // #nosec G115 -- a slot index
	}
	d.miss = 0
	d.slots[p] = h>>32<<32 | uint64(i+1) // #nosec G115 -- bounded like rowDedupe's
	d.tail = append(d.tail, k...)
	d.ends = append(d.ends, d.tailAt+int64(len(d.tail)))
	return i, d.write()
}

// grow doubles the slot table (64 slots at first), placing each slot by
// the hash bits it holds.
func (d *keyDedupe) grow() {
	n := max(64, 2*len(d.slots))
	slots := make([]uint64, n)
	mask := uint64(n - 1)
	for _, s := range d.slots {
		if s == 0 {
			continue
		}
		q := (s >> 32) & mask
		for slots[q] != 0 {
			q = (q + 1) & mask
		}
		slots[q] = s
	}
	d.slots, d.miss = slots, 0
}

// keyAt returns key i (valid until the next call).
func (d *keyDedupe) keyAt(i int) ([]byte, error) {
	var off int64
	if i > 0 {
		off = d.ends[i-1]
	}
	n := d.ends[i] - off
	if off >= d.tailAt {
		return d.tail[off-d.tailAt : off-d.tailAt+n], nil
	}
	if int64(cap(d.buf)) < n {
		d.buf = make([]byte, n)
	}
	b := d.buf[:n]
	if _, err := storage.ReadFullAt(d.file, b, off); err != nil {
		return nil, fmt.Errorf("union keys: %w", err)
	}
	return b, nil
}

// write moves the log's tail to the scratch file once the log has passed
// keyLogMemBytes, a MiB or more at a time.
func (d *keyDedupe) write() error {
	if d.file == nil {
		if d.noFile || d.tailAt+int64(len(d.tail)) <= keyLogMemBytes() {
			return nil
		}
		p := d.c.scratchPrefix.Load()
		if p == nil || *p == "" {
			d.noFile = true
			return nil
		}
		f, err := storage.CreateScratchFile(fmt.Sprintf("%s%d-k%d", *p, os.Getpid(), spillFiles.Add(1)))
		if err != nil {
			return fmt.Errorf("union keys: %w", err)
		}
		unionSpills.Add(1)
		d.file = f
	} else if len(d.tail) < 1<<20 {
		return nil
	}
	if _, err := storage.WriteFullAt(d.file, d.tail, d.tailAt); err != nil {
		return fmt.Errorf("union keys: %w", err)
	}
	d.tailAt += int64(len(d.tail))
	if cap(d.tail) > 2<<20 {
		d.tail = nil // the first write's whole log
	} else {
		d.tail = d.tail[:0]
	}
	return nil
}

func (d *keyDedupe) close() {
	if d.file != nil {
		_ = d.file.Close()
		d.file = nil
	}
	d.slots, d.ends, d.tail = nil, nil, nil
}

// RowKeySet tells rows met before from new ones by a key of each row,
// holding a 64-bit hash per key in memory and the keys themselves in
// memory up to unionSpillBytes, then in a scratch file next to the
// database (keyDedupe). The engine's streamed top-level UNION uses it.
type RowKeySet struct{ d *keyDedupe }

// NewRowKeySet makes a RowKeySet keying rows by key; Close it.
func (c *Catalog) NewRowKeySet(key func([]interface{}) string) *RowKeySet {
	d := newKeyDedupe(c, nil)
	d.key = key
	return &RowKeySet{d: d}
}

// Add reports whether row's key is new, remembering it if so.
func (s *RowKeySet) Add(row []interface{}) (bool, error) { return s.d.add(row) }

// Find returns the index of row's key (keys are numbered from 0 as they
// are added), or -1.
func (s *RowKeySet) Find(row []interface{}) (int, error) {
	k, h := s.d.rowKey(row)
	return s.d.find(k, h)
}

// Index returns the index of row's key, adding the key when it is new
// (fresh).
func (s *RowKeySet) Index(row []interface{}) (i int, fresh bool, err error) {
	k, h := s.d.rowKey(row)
	if i, err = s.d.find(k, h); err != nil || i >= 0 {
		return i, false, err
	}
	i, err = s.d.insert(k, h)
	return i, true, err
}

// Close drops the keys and the scratch file.
func (s *RowKeySet) Close() { s.d.close() }

// RowHold holds rows in order, detached from the scan's bytes: in memory
// up to unionSpillBytes, then in a scratch file next to the database
// (unionHold). The engine's streamed top-level INTERSECT ALL and EXCEPT
// ALL hold each distinct left row in one.
type RowHold struct{ h *unionHold }

// NewRowHold makes an empty RowHold; Close it.
func (c *Catalog) NewRowHold() *RowHold {
	return &RowHold{h: &unionHold{c: c, spill: true, detach: true}}
}

// Add holds row.
func (r *RowHold) Add(row []interface{}) error { return r.h.add(row) }

// Each passes the held rows in the order they were added.
func (r *RowHold) Each(fn func([]interface{}) error) error { return r.h.each(fn) }

// Close drops the rows and the scratch file.
func (r *RowHold) Close() { r.h.close() }

// unionStreamable reports whether eachUnionBatch passes stmt's rows on as
// they are made: a set operation without ORDER BY, LIMIT or OFFSET of its
// own (INTERSECT and EXCEPT through eachSetOpBatch).
func unionStreamable(stmt *query.UnionStmt) bool {
	return !unionStreamOff.Load() && len(stmt.OrderBy) == 0 && stmt.Limit == nil && stmt.Offset == nil
}

// eachUnionBatch passes the rows of stmt (unionStreamable) to fn a batch
// at a time, in the held result's order, with the left side's columns;
// fn is called at least once.
func (c *Catalog) eachUnionBatch(stmt *query.UnionStmt, args []interface{}, fn batchFunc) (err error) {
	c.noteSetOpRoot(stmt)
	if stmt.Op != query.SetOpUnion {
		return c.eachSetOpBatch(stmt, args, fn)
	}
	var cols []string
	var batch [][]interface{}
	called := false
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		called = true
		err := fn(cols, batch)
		batch = batch[:0]
		return err
	}
	var d *keyDedupe
	if !stmt.All {
		d = newKeyDedupe(c, c.setOpFolds(stmt))
		defer d.close()
	}
	put := func(row []interface{}) error {
		if d != nil {
			if fresh, err := d.add(row); err != nil || !fresh {
				return err
			}
		}
		batch = append(batch, row)
		if len(batch) >= rowStreamBatch {
			return flush()
		}
		return nil
	}
	hold := &unionHold{c: c, spill: true}
	defer hold.close()
	if _, err := c.mergeSides(stmt, args, &cols, hold, put, nil); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	if !called {
		return fn(cols, nil)
	}
	return nil
}

// mergeSides runs stmt's left side into a unionMerge holding its rows in
// hold, then its right side, returning the merge after its finish; *cols
// is set to the left side's columns with its first batch. put
// takes the result's rows (UNION); with putRight set the right rows go
// there and the left ones wait for the merge's eachLeft (INTERSECT,
// EXCEPT).
func (c *Catalog) mergeSides(stmt *query.UnionStmt, args []interface{}, cols *[]string, hold *unionHold, put, putRight func([]interface{}) error) (*unionMerge, error) {
	var m *unionMerge
	left := func(leftCols []string, rows [][]interface{}) error {
		if m == nil {
			*cols = leftCols
			m = newUnionMerge(c, stmt, len(leftCols), hold, put)
			m.putRight = putRight
		}
		for _, row := range rows {
			if err := m.left(row); err != nil {
				return err
			}
		}
		return nil
	}
	var err error
	switch l := stmt.Left.(type) {
	case *query.SelectStmt:
		hold.detach = true // a sink's rows
		err = c.eachSelectBatch(l, args, left)
	case *query.UnionStmt:
		if unionStreamable(l) {
			err = c.eachUnionBatch(l, args, left)
		} else {
			var leftCols []string
			var rows [][]interface{}
			if leftCols, rows, err = c.executeCTEUnion(l, args); err == nil {
				err = left(leftCols, rows)
			}
		}
	default:
		return nil, fmt.Errorf("unsupported left side of UNION in CTE: %T", stmt.Left)
	}
	if err != nil {
		return nil, err
	}
	m.endLeft()
	if _, err := c.rightSide(stmt, m.n, args, m.right); err != nil {
		return nil, err
	}
	return m, m.finish()
}
