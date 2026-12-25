package catalog

import (
	"bufio"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// External sort for streamed ORDER BY results. A single-table SELECT with
// ORDER BY kept every row the WHERE passed, sorted them and only then
// passed them on: SELECT id, c FROM t ORDER BY c over 1M rows peaked at
// 755 MB, and a page far into the result (LIMIT 3 OFFSET 900000) kept its
// 900,003 rows in the top-N heap. When the statement's rows go to a bound
// sink (catalog_row_stream.go) and the database has scratch files
// (SetScratchPrefix), sortedScan takes the scan's rows instead: it holds
// up to sortSpillBytes of them, sorts them and writes them as a run to a
// scratch file, and at the end merges the runs (at most sortMergeFan at
// once, merging runs into longer ones first when there are more) and
// passes the rows in order to the sink, where OFFSET and LIMIT apply. Rows
// are ordered as applyOrderBy orders them (rowOrder), ties in scan order
// (reversed for indexBackwardTies): within a run by scan position, across
// runs by run, since runs hold consecutive stretches of the scan.
//
// A probe read (BindRowSinkProbe) stops once it has more rows than the
// probe takes, so the engine's probe of a large result costs a few
// thousand rows before the streamed read.
//
// Values are written with their Go types (sortValue tags); a row holding a
// type the codec does not know keeps the sort in memory, as before.

// sortSpillBytes is the estimated size of the rows a sort holds before it
// writes a run; COBALTDB_SORT_SPILL_BYTES sets it (1 writes a run per
// row) and 0 never writes runs.
var sortSpillBytes atomic.Int64

func init() {
	sortSpillBytes.Store(32 << 20)
	if v := os.Getenv("COBALTDB_SORT_SPILL_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			sortSpillBytes.Store(n)
		}
	}
}

// SetSortSpillBytes sets sortSpillBytes and returns a function restoring
// it (tests).
func SetSortSpillBytes(n int64) func() {
	old := sortSpillBytes.Swap(n)
	return func() { sortSpillBytes.Store(old) }
}

// sortRuns counts the runs sorts wrote (SortRunCount).
var sortRuns atomic.Int64

// SortRunCount is the number of sorted runs ORDER BY sorts wrote to
// scratch files.
func SortRunCount() int64 { return sortRuns.Load() }

// maxStreamTopNRows is the largest LIMIT + OFFSET a streamed ORDER BY
// keeps in the top-N heap (catalog_order_topn.go); larger pages sort
// externally and stop at LIMIT while passing rows on.
const maxStreamTopNRows = 1 << 16

// sortMergeFan is the number of runs merged at once.
const sortMergeFan = 64

var errSortValueType = errors.New("value type not spillable")

type sortedEntry struct {
	keys []orderKey
	seq  int
	row  []interface{}
}

type sortRun struct {
	off, n int64 // byte range in the scratch file
}

// sortedScan collects a scan's rows and passes them on sorted.
type sortedScan struct {
	order    *rowOrder
	nkeys    int
	backward bool // ties: the later row first
	visible  int  // columns passed on (hidden ORDER BY columns dropped)
	prefix   string
	win      *windowStream // ranking windows counted as rows are passed on

	mem      []sortedEntry
	memBytes int64
	seq      int
	inMemory bool // a value the codec does not take: no more runs

	probeRows int   // > 0: stop past this many rows with probeFull
	probeFull error // (a probe read, BindRowSinkProbe)

	filesort *filesortPlan // ties in MySQL's filesort order (in memory only)

	file *storage.ScratchFile
	size int64
	runs []sortRun
	enc  []byte
}

// newSortedScan returns the external sort of a streamed single-table
// ORDER BY, or nil when the rows are sorted after the scan as before.
func (cat *Catalog) newSortedScan(b *rowSinkBinding, stmt *query.SelectStmt, selectCols []selectColInfo, hidden int, backward bool) *sortedScan {
	if b == nil || len(stmt.OrderBy) == 0 {
		return nil
	}
	s := &sortedScan{
		order:     newRowOrder(selectCols, stmt.OrderBy),
		nkeys:     len(stmt.OrderBy),
		backward:  backward,
		visible:   len(selectCols) - hidden,
		probeRows: b.probeRows,
		probeFull: b.probeFull,
	}
	cat.setSortScratch(s)
	return s
}

// newWindowSortedScan returns the sort of a streamed ranking window's
// rows by their window keys (catalog_window_stream.go).
func (cat *Catalog) newWindowSortedScan(b *rowSinkBinding, ws *windowStream) *sortedScan {
	o := ws.order()
	s := &sortedScan{
		order:     o,
		nkeys:     len(o.orderBy),
		visible:   ws.base,
		probeRows: b.probeRows,
		probeFull: b.probeFull,
		win:       ws,
	}
	cat.setSortScratch(s)
	return s
}

// setSortScratch names s's scratch files, or keeps it in memory when the
// database has none.
func (cat *Catalog) setSortScratch(s *sortedScan) {
	if p := cat.scratchPrefix.Load(); p != nil && *p != "" {
		s.prefix = *p
	} else {
		s.inMemory = true // no scratch files (an in-memory database)
	}
}

// add takes the next scanned row (it may view the scan's buffers).
func (s *sortedScan) add(row []interface{}) error {
	if s.probeRows > 0 && s.seq >= s.probeRows {
		return s.probeFull
	}
	row = detachRow(row, nil)
	e := sortedEntry{keys: make([]orderKey, s.nkeys), seq: s.seq, row: row}
	s.seq++
	s.order.keysOf(row, e.keys)
	s.mem = append(s.mem, e)
	s.memBytes += sortRowSize(row, s.nkeys)
	if limit := sortSpillBytes.Load(); limit > 0 && !s.inMemory && s.memBytes >= limit {
		return s.spill()
	}
	return nil
}

// sortRowSize estimates the memory a held row takes.
func sortRowSize(row []interface{}, nkeys int) int64 {
	n := int64(64 + 16*len(row) + 40*nkeys)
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

func (s *sortedScan) less(a, b *sortedEntry) int {
	if c := s.order.compare(a.keys, b.keys); c != 0 {
		return c
	}
	if s.backward {
		return b.seq - a.seq
	}
	return a.seq - b.seq
}

func (s *sortedScan) sortMem() {
	slices.SortFunc(s.mem, func(a, b sortedEntry) int { return s.less(&a, &b) })
}

// spill sorts the rows held and writes them as a run.
func (s *sortedScan) spill() error {
	s.sortMem()
	enc := s.enc[:0]
	for i := range s.mem {
		var err error
		if enc, err = appendSortRow(enc, s.mem[i].row); err != nil {
			if errors.Is(err, errSortValueType) {
				s.inMemory = true // keep sorting in memory
				return nil
			}
			return err
		}
	}
	if s.file == nil {
		name := fmt.Sprintf("%s%d-s%d", s.prefix, os.Getpid(), spillFiles.Add(1))
		f, err := storage.CreateScratchFile(name)
		if err != nil {
			return fmt.Errorf("sort: %w", err)
		}
		s.file = f
	}
	if _, err := storage.WriteFullAt(s.file, enc, s.size); err != nil {
		return fmt.Errorf("sort: %w", err)
	}
	s.runs = append(s.runs, sortRun{off: s.size, n: int64(len(enc))})
	s.size += int64(len(enc))
	sortRuns.Add(1)
	clear(s.mem)
	s.mem = s.mem[:0]
	s.memBytes = 0
	if cap(enc) <= 64<<20 {
		s.enc = enc[:0]
	}
	return nil
}

// close drops the scratch files.
func (s *sortedScan) close() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	if s.win != nil {
		s.win.dropSpool()
	}
}

// finish passes every row in order to emit (true stops: LIMIT reached).
func (s *sortedScan) finish(emit func(row []interface{}) (bool, error)) error {
	defer s.close()
	visible := func(row []interface{}) (bool, error) { return emit(s.visibleRow(row)) }
	pass := visible
	if s.win != nil {
		// Window values are set as the rows go out; aggregates hold
		// each peer group until it ends.
		w := s.win
		w.reset()
		pass = func(row []interface{}) (bool, error) { return w.push(row, visible) }
	}
	if len(s.runs) == 0 && s.filesort != nil && s.win == nil {
		less := func(a, b int) bool { return s.order.compare(s.mem[a].keys, s.mem[b].keys) < 0 }
		if order, ok := s.filesort.order(len(s.mem), less); ok {
			for _, i := range order {
				if stop, err := pass(s.mem[i].row); stop || err != nil {
					return err
				}
			}
			return nil
		}
	}
	s.sortMem()
	if len(s.runs) == 0 {
		for i := range s.mem {
			if stop, err := pass(s.mem[i].row); stop || err != nil {
				return err
			}
		}
		return s.flushWindow(visible)
	}
	// Merge runs into longer ones until the rest merge at once (the rows
	// in memory are one more source).
	for len(s.runs)+1 > sortMergeFan {
		merged, err := s.mergeRuns(s.runs[:sortMergeFan])
		if err != nil {
			return err
		}
		s.runs = append([]sortRun{merged}, s.runs[sortMergeFan:]...)
	}
	m, err := s.newMerger(s.runs, true)
	if err != nil {
		return err
	}
	for {
		row, ok, err := m.next()
		if err != nil {
			return err
		}
		if !ok {
			return s.flushWindow(visible)
		}
		if stop, err := pass(row); stop || err != nil {
			return err
		}
	}
}

// flushWindow passes a streamed window's last peer group on.
func (s *sortedScan) flushWindow(out func([]interface{}) (bool, error)) error {
	if s.win == nil {
		return nil
	}
	_, err := s.win.flush(out)
	return err
}

// visibleRow is a sorted row as passed on: keys and hidden columns
// dropped (window values are set by windowStream.push).
func (s *sortedScan) visibleRow(row []interface{}) []interface{} {
	if s.visible >= 0 && s.visible < len(row) {
		return row[:s.visible]
	}
	return row
}

// mergeRuns merges runs (consecutive, in scan order) into one new run.
func (s *sortedScan) mergeRuns(runs []sortRun) (sortRun, error) {
	m, err := s.newMerger(runs, false)
	if err != nil {
		return sortRun{}, err
	}
	out := sortRun{off: s.size}
	w := bufio.NewWriterSize(&scratchAppender{s: s}, 1<<20)
	var enc []byte
	for {
		row, ok, err := m.next()
		if err != nil {
			return sortRun{}, err
		}
		if !ok {
			break
		}
		if enc, err = appendSortRow(enc[:0], row); err != nil {
			return sortRun{}, err
		}
		if _, err := w.Write(enc); err != nil {
			return sortRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		return sortRun{}, err
	}
	out.n = s.size - out.off
	sortRuns.Add(1)
	return out, nil
}

// scratchAppender appends to the sort's scratch file.
type scratchAppender struct{ s *sortedScan }

func (a *scratchAppender) Write(p []byte) (int, error) {
	n, err := storage.WriteFullAt(a.s.file, p, a.s.size)
	a.s.size += int64(n)
	if err != nil {
		return n, fmt.Errorf("sort: %w", err)
	}
	return n, nil
}

// runCursor reads one source of a merge.
type runCursor struct {
	src  int // source order: earlier sources hold earlier scan rows
	r    *bufio.Reader
	mem  []sortedEntry // the rows held in memory (r nil)
	row  []interface{}
	keys []orderKey
}

func (c *runCursor) advance(s *sortedScan) (bool, error) {
	if c.r == nil {
		if len(c.mem) == 0 {
			return false, nil
		}
		c.row, c.keys = c.mem[0].row, c.mem[0].keys
		c.mem = c.mem[1:]
		return true, nil
	}
	row, err := readSortRow(c.r)
	if err == io.EOF {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sort: %w", err)
	}
	c.row = row
	s.order.keysOf(row, c.keys)
	return true, nil
}

type sortMerger struct {
	s    *sortedScan
	heap []*runCursor
}

// newMerger merges runs, and the rows in memory after them with withMem.
func (s *sortedScan) newMerger(runs []sortRun, withMem bool) (*sortMerger, error) {
	m := &sortMerger{s: s}
	add := func(c *runCursor) error {
		ok, err := c.advance(s)
		if err != nil {
			return err
		}
		if ok {
			m.heap = append(m.heap, c)
		}
		return nil
	}
	for i, r := range runs {
		c := &runCursor{src: i, r: bufio.NewReaderSize(io.NewSectionReader(s.file, r.off, r.n), 64<<10), keys: make([]orderKey, s.nkeys)}
		if err := add(c); err != nil {
			return nil, err
		}
	}
	if withMem {
		if err := add(&runCursor{src: len(runs), mem: s.mem}); err != nil {
			return nil, err
		}
	}
	heap.Init(m)
	return m, nil
}

func (m *sortMerger) Len() int { return len(m.heap) }

func (m *sortMerger) Less(i, j int) bool {
	a, b := m.heap[i], m.heap[j]
	if c := m.s.order.compare(a.keys, b.keys); c != 0 {
		return c < 0
	}
	if m.s.backward {
		return a.src > b.src
	}
	return a.src < b.src
}

func (m *sortMerger) Swap(i, j int) { m.heap[i], m.heap[j] = m.heap[j], m.heap[i] }

func (m *sortMerger) Push(x any) { m.heap = append(m.heap, x.(*runCursor)) }

func (m *sortMerger) Pop() any {
	n := len(m.heap)
	c := m.heap[n-1]
	m.heap = m.heap[:n-1]
	return c
}

// next returns the next row in order.
func (m *sortMerger) next() ([]interface{}, bool, error) {
	if len(m.heap) == 0 {
		return nil, false, nil
	}
	c := m.heap[0]
	row := c.row // a run cursor reads each row into a new slice
	ok, err := c.advance(m.s)
	if err != nil {
		return nil, false, err
	}
	if ok {
		heap.Fix(m, 0)
	} else {
		heap.Pop(m)
	}
	return row, true, nil
}

// Row codec: a column count, then per value a tag and its bytes.
const (
	sortNil byte = iota
	sortFalse
	sortTrue
	sortInt64
	sortInt
	sortUint64
	sortFloat64
	sortFloat32
	sortString
	sortStringBox
	sortStringBoxNil
	sortBytes
	sortBytesNil
	sortDecimal
	sortJSONText
)

func appendSortRow(b []byte, row []interface{}) ([]byte, error) {
	b = binary.AppendUvarint(b, uint64(len(row)))
	for _, v := range row {
		switch x := v.(type) {
		case nil:
			b = append(b, sortNil)
		case bool:
			if x {
				b = append(b, sortTrue)
			} else {
				b = append(b, sortFalse)
			}
		case int64:
			b = binary.AppendVarint(append(b, sortInt64), x)
		case int:
			b = binary.AppendVarint(append(b, sortInt), int64(x))
		case uint64:
			b = binary.AppendUvarint(append(b, sortUint64), x)
		case float64:
			b = binary.BigEndian.AppendUint64(append(b, sortFloat64), math.Float64bits(x))
		case float32:
			b = binary.BigEndian.AppendUint32(append(b, sortFloat32), math.Float32bits(x))
		case string:
			b = appendSortString(append(b, sortString), x)
		case StringBox:
			if x.ptr == nil {
				b = append(b, sortStringBoxNil)
			} else {
				b = appendSortString(append(b, sortStringBox), *x.ptr)
			}
		case []byte:
			if x == nil {
				b = append(b, sortBytesNil)
			} else {
				b = appendSortString(append(b, sortBytes), string(x))
			}
		case query.Decimal:
			b = appendSortString(append(b, sortDecimal), string(x))
		case query.JSONText:
			b = appendSortString(append(b, sortJSONText), string(x))
		default:
			return b, errSortValueType
		}
	}
	return b, nil
}

func appendSortString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

var errCorruptSortRun = errors.New("corrupt sort run")

func readSortRow(r *bufio.Reader) ([]interface{}, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err // io.EOF at the end of the run
	}
	if n > 1<<20 {
		return nil, errCorruptSortRun
	}
	row := make([]interface{}, n)
	str := func() (string, error) {
		l, err := binary.ReadUvarint(r)
		if err != nil {
			return "", errCorruptSortRun
		}
		if l > 1<<31 {
			return "", errCorruptSortRun
		}
		buf := make([]byte, l)
		if _, err := io.ReadFull(r, buf); err != nil {
			return "", errCorruptSortRun
		}
		return string(buf), nil
	}
	for i := range row {
		tag, err := r.ReadByte()
		if err != nil {
			return nil, errCorruptSortRun
		}
		switch tag {
		case sortNil:
		case sortFalse:
			row[i] = false
		case sortTrue:
			row[i] = true
		case sortInt64, sortInt:
			v, err := binary.ReadVarint(r)
			if err != nil {
				return nil, errCorruptSortRun
			}
			if tag == sortInt {
				row[i] = int(v)
			} else {
				row[i] = v
			}
		case sortUint64:
			v, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, errCorruptSortRun
			}
			row[i] = v
		case sortFloat64:
			var buf [8]byte
			if _, err := io.ReadFull(r, buf[:]); err != nil {
				return nil, errCorruptSortRun
			}
			row[i] = math.Float64frombits(binary.BigEndian.Uint64(buf[:]))
		case sortFloat32:
			var buf [4]byte
			if _, err := io.ReadFull(r, buf[:]); err != nil {
				return nil, errCorruptSortRun
			}
			row[i] = math.Float32frombits(binary.BigEndian.Uint32(buf[:]))
		case sortStringBoxNil:
			row[i] = StringBox{}
		case sortBytesNil:
			row[i] = []byte(nil)
		case sortString, sortStringBox, sortBytes, sortDecimal, sortJSONText:
			s, err := str()
			if err != nil {
				return nil, err
			}
			switch tag {
			case sortString:
				row[i] = s
			case sortStringBox:
				row[i] = StringBox{ptr: &s}
			case sortBytes:
				row[i] = []byte(s)
			case sortDecimal:
				row[i] = query.Decimal(s)
			default:
				row[i] = query.JSONText(s)
			}
		default:
			return nil, errCorruptSortRun
		}
	}
	return row, nil
}
