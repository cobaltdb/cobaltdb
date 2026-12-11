package catalog

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Streamed join results. A join's result was held whole before the engine
// sent it: SELECT * FROM t LEFT JOIN t t2 ON t2.id = t.k + 1 over 1M rows
// peaked at 1.56 GB, though the main table is read and joined a batch at a
// time (eachJoinedBatch). When the statement's rows go to a bound sink
// (catalog_row_stream.go) and need nothing after the join but projection,
// OFFSET and LIMIT (no ORDER BY, DISTINCT, windows or RLS), streamJoin
// projects each batch of joined rows as it comes. Joins run under the
// catalog's read lock, and a sink may wait for a slow client, which would
// hold the lock (and with it any DDL, and every reader behind the DDL): so
// the rows go to a scratch file first (rowSpool, written with the sort
// codec, appendSortRow), which Select passes to the sink once the lock is
// released (replayRowSpool); only client sinks (BindClientRowSink) are
// spooled. A probe read (BindRowSinkProbe), whose sink only collects rows,
// and a nested statement the catalog binds a sink for itself take the
// rows directly; a top-level statement with another sink (INSERT ...
// SELECT's, which writes) joins as before.

var joinStreamOff atomic.Bool

// SetJoinStreaming turns streamed join results on (the default) or off,
// for tests comparing them with held results; it returns a function
// restoring the previous setting.
func SetJoinStreaming(on bool) func() {
	prev := !joinStreamOff.Swap(!on)
	return func() { joinStreamOff.Store(!prev) }
}

// rowSpool holds a result's rows in a scratch file until the catalog lock
// is released; rows the codec cannot write are kept in memory after the
// ones written. The first spoolMemRows rows are held in memory, and the
// file is made only for a result past them (open), so a small result
// makes no file.
type rowSpool struct {
	columns []string
	open    func() (*storage.ScratchFile, error)
	file    *storage.ScratchFile
	w       *bufio.Writer
	size    int64
	mem     [][]interface{} // before the file is made, or after its rows
	held    bool            // a row the codec does not take: the rest are held
	enc     []byte
}

// spoolMemRows is how many rows a rowSpool holds before it makes its file.
const spoolMemRows = 4096

func (s *rowSpool) Write(p []byte) (int, error) {
	n, err := storage.WriteFullAt(s.file, p, s.size)
	s.size += int64(n)
	if err != nil {
		return n, fmt.Errorf("join spool: %w", err)
	}
	return n, nil
}

// add takes a batch of result rows.
func (s *rowSpool) add(cols []string, rows [][]interface{}) error {
	if s.columns == nil {
		s.columns = cols
	}
	for _, row := range rows {
		if s.file != nil && !s.held {
			if err := s.write(row); err != nil {
				return err
			}
			continue
		}
		s.mem = append(s.mem, detachRow(row, nil))
		if s.file == nil && len(s.mem) >= spoolMemRows {
			if err := s.toFile(); err != nil {
				return err
			}
		}
	}
	return nil
}

// write writes row to the file, or holds it (and the rows after it) when
// the codec does not take one of its values.
func (s *rowSpool) write(row []interface{}) error {
	var err error
	if s.enc, err = appendSortRow(s.enc[:0], row); err == nil {
		_, err = s.w.Write(s.enc)
		return err
	}
	if !errors.Is(err, errSortValueType) {
		return err
	}
	s.held = true
	s.mem = append(s.mem, detachRow(row, nil))
	return nil
}

// toFile makes the spool's file and moves the rows held so far into it.
func (s *rowSpool) toFile() error {
	f, err := s.open()
	if err != nil {
		return fmt.Errorf("row spool: %w", err)
	}
	s.file = f
	s.w = bufio.NewWriterSize(s, 1<<20)
	held := s.mem
	s.mem = nil
	for i, row := range held {
		if err := s.write(row); err != nil {
			return err
		}
		if s.held {
			s.mem = append(s.mem, held[i+1:]...)
			break
		}
	}
	return nil
}

func (s *rowSpool) close() {
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
}

// replay passes the spooled rows to sink, rowStreamBatch at a time.
func (s *rowSpool) replay(sink RowSink) error {
	if s.file != nil {
		if err := s.replayFile(sink); err != nil {
			return err
		}
	}
	for len(s.mem) > 0 {
		n := min(len(s.mem), rowStreamBatch)
		if err := sink(s.columns, s.mem[:n]); err != nil {
			return err
		}
		s.mem = s.mem[n:]
	}
	return nil
}

// replayFile passes the rows written to the file to sink.
func (s *rowSpool) replayFile(sink RowSink) error {
	if err := s.w.Flush(); err != nil {
		return err
	}
	r := bufio.NewReaderSize(io.NewSectionReader(s.file, 0, s.size), 64<<10)
	batch := make([][]interface{}, 0, rowStreamBatch)
	for {
		row, err := readSortRow(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		batch = append(batch, row)
		if len(batch) == rowStreamBatch {
			if err := sink(s.columns, batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		return sink(s.columns, batch)
	}
	return nil
}

// replayRowSpool passes the rows a join spooled for stmt to its sink;
// Select calls it after releasing the catalog lock.
func (cat *Catalog) replayRowSpool(stmt *query.SelectStmt, err error) error {
	b := cat.boundRowSink(stmt)
	if b == nil || b.spool == nil {
		return err
	}
	sp := b.spool
	b.spool = nil
	if err == nil && b.keep != nil {
		b.keep(&KeptRows{spool: sp})
		return nil
	}
	defer sp.close()
	if err != nil {
		return err
	}
	return sp.replay(b.sink)
}

// sinkTarget returns where a statement's streamed rows go for the bound
// sink b: to the sink itself when it may be called with the catalog lock
// held (direct, a nested statement's; or a probe), or to a scratch-file
// spool for a client sink, replayed by Select. ok is false for any other
// sink (INSERT ... SELECT's, which writes) or when there are no scratch
// files.
func (c *Catalog) sinkTarget(b *rowSinkBinding, direct bool, cols []string) (RowSink, *rowSpool, bool, error) {
	if direct || b.probeRows > 0 {
		return b.sink, nil, true, nil
	}
	if !b.client {
		return nil, nil, false, nil
	}
	spool := c.newResultSpool(cols)
	if spool == nil {
		return nil, nil, false, nil // no scratch files: the rows are held
	}
	return spool.add, spool, true, nil
}

// newResultSpool returns a spool for result rows, making its scratch
// file once it holds spoolMemRows rows, or nil when the database has no
// scratch files.
func (c *Catalog) newResultSpool(cols []string) *rowSpool {
	p := c.scratchPrefix.Load()
	if p == nil || *p == "" {
		return nil
	}
	prefix := *p
	return &rowSpool{columns: cols, open: func() (*storage.ScratchFile, error) {
		return storage.CreateScratchFile(fmt.Sprintf("%s%d-j%d", prefix, os.Getpid(), spillFiles.Add(1)))
	}}
}

// streamJoin passes the result rows of a join statement to the bound sink
// b as the join makes them, when the statement allows; handled is false
// when it does not (the caller joins as before). direct: the sink may
// be called with the catalog lock held.
func (c *Catalog) streamJoin(stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, b *rowSinkBinding, direct bool) (cols []string, handled bool, err error) {
	if joinStreamOff.Load() || len(stmt.OrderBy) > 0 || stmt.Distinct || stmt.AsOf != nil || (c.enableRLS && c.rlsManager != nil) {
		return nil, false, nil
	}
	for _, ci := range selectCols {
		if ci.isWindow || len(ci.embeddedWindows) > 0 || ci.isAggregate || ci.hasEmbeddedAgg {
			return nil, false, nil
		}
	}
	cols = make([]string, len(selectCols))
	for i, ci := range selectCols {
		cols[i] = ci.name
	}
	sink, spool, ok, err := c.sinkTarget(b, direct, cols)
	if !ok || err != nil {
		return nil, ok, err
	}
	defer func() {
		if spool == nil {
			return
		}
		if err != nil {
			spool.close()
			return
		}
		b.spool = spool // replayed by Select once the lock is released
	}()

	pushed := c.joinTableFilters(stmt)
	chain := func(mainCols []ColumnDef, rows [][]interface{}, cache *joinRightCache) ([][]interface{}, []ColumnDef, []tableOffset, error) {
		return c.joinChainRows(stmt, pushed, mainCols, rows, args, cache)
	}
	stream := c.newRowStream(sink, cols, stmt, args)
	_, err = c.eachJoinedBatch(stmt, pushed, args, chain, func(jb joinedBatch) error {
		projected, err := c.projectJoinSelectCols(stmt, jb.rows, selectCols, jb.cols, jb.offsets, args)
		if err != nil {
			return err
		}
		for _, row := range projected {
			stop, err := stream.add(row)
			if err != nil {
				return err
			}
			if stop {
				return errJoinRowsEnough
			}
		}
		return nil
	})
	if err != nil {
		return nil, true, err
	}
	if err := stream.flush(); err != nil {
		return nil, true, err
	}
	return cols, true, nil
}
