package engine

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/fdw"
)

// endlessWrapper streams rows forever, counting how many were read.
type endlessWrapper struct {
	read   *atomic.Int64
	cancel context.CancelFunc
}

func (w *endlessWrapper) Name() string                 { return "endless" }
func (w *endlessWrapper) Open(map[string]string) error { return nil }
func (w *endlessWrapper) Close() error                 { return nil }
func (w *endlessWrapper) Scan(string, []string) ([][]interface{}, error) {
	return nil, errors.New("streaming only")
}
func (w *endlessWrapper) OpenScan(string, fdw.ScanOptions) (fdw.RowCursor, error) {
	return &endlessCursor{w: w}, nil
}

type endlessCursor struct{ w *endlessWrapper }

func (c *endlessCursor) Next() ([]interface{}, error) {
	n := c.w.read.Add(1)
	if n == 1000 {
		c.w.cancel() // the client gives up while the scan is running
	}
	if n > 10_000_000 {
		return nil, io.EOF
	}
	return []interface{}{n}, nil
}
func (c *endlessCursor) Close() error { return nil }

// A foreign scan kept materializing rows after its query was canceled and the
// query then returned the rows as success (F14). Materialization now stops at
// cancellation and the query reports it.
func TestCanceledForeignScanStops(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var read atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db.RegisterFDW("endless", func() fdw.ForeignDataWrapper { return &endlessWrapper{read: &read, cancel: cancel} })
	if _, err := db.Exec(context.Background(), "CREATE FOREIGN TABLE ext (v INTEGER) WRAPPER 'endless'"); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM ext")
	if err == nil {
		rows.Close()
		t.Fatalf("canceled foreign scan returned success after reading %d rows", read.Load())
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if n := read.Load(); n > 100_000 {
		t.Errorf("scan read %d rows after cancellation at row 1000 (took %v); it did not stop", n, time.Since(start))
	}
}
