package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// A query's context used to be checked only before dispatch: once the catalog
// started scanning, a timed-out cartesian join ran to completion (seconds,
// hundreds of MB) and returned success. Scan and join loops now poll the
// bound context, and the engine never returns a canceled query's partial
// result as success.
func TestQueryTimeoutStopsRunningJoin(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	const n = 1200
	for i := 0; i < n; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, i%7); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Control: the same join without a deadline completes.
	start := time.Now()
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM t a JOIN t b ON a.v < b.v")
	if err != nil {
		t.Fatalf("control join: %v", err)
	}
	rows.Close()
	full := time.Since(start)

	qctx, cancel := context.WithTimeout(ctx, full/20+time.Millisecond)
	defer cancel()
	start = time.Now()
	rows, err = db.Query(qctx, "SELECT COUNT(*) FROM t a JOIN t b ON a.v < b.v")
	elapsed := time.Since(start)
	if err == nil {
		rows.Close()
		t.Fatalf("timed-out join returned success after %v (full run %v)", elapsed, full)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out join error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > full/2 {
		t.Errorf("canceled join took %v of a %v full run; cancellation is not stopping work", elapsed, full)
	}
}

// A window aggregate with an explicit frame scans the whole frame for every
// row (O(rows x frame)) and never polled the query context, so a framed SUM
// over 20,000 rows ran several times past its deadline before failing.
func TestQueryTimeoutStopsWindowFrameAggregate(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE w (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	const n = 20000
	for i := 0; i < n; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO w VALUES ")
		for j := 0; j < 500; j++ {
			if j > 0 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,%d)", i+j, (i+j)%97)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	// A frame not starting at UNBOUNDED PRECEDING: running totals extend
	// one accumulator now (evalWindowAggPrefixFrame) and finish too fast
	// for a deadline to land inside them.
	const q = "SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM w"

	start := time.Now()
	rows, err := db.Query(ctx, q)
	if err != nil {
		t.Fatalf("control query: %v", err)
	}
	rows.Close()
	full := time.Since(start)

	deadline := full / 8
	qctx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	start = time.Now()
	rows, err = db.Query(qctx, q)
	elapsed := time.Since(start)
	if err == nil {
		rows.Close()
		t.Fatal("a timed-out window query returned success")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > full/2 {
		t.Fatalf("canceled query ran %v of the %v the full query takes (deadline %v): the window loop ignored cancellation", elapsed, full, deadline)
	}
}
