package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// groupStreamDB is a disk database whose table g has 7,000 groups of a
// (past streamFirstRows), NULLs among them.
func groupStreamDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "gs.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	if _, err := db.Exec(ctx, "CREATE TABLE g (id INT PRIMARY KEY, a INT, b VARCHAR(10), d DECIMAL(8,2), j JSON)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO g VALUES ")
		for k := i; k < i+1000; k++ {
			if k > i {
				sb.WriteString(",")
			}
			a := fmt.Sprint((k * 7919) % 7000)
			if k%97 == 0 {
				a = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %s, 'b%d', %d.%02d, '{\"k\": %d}')", k, a, k%13, k%500, k%100, k%7)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	return db, ctx
}

// TestGroupedResultsStream compares top-level grouped statements whose
// groups go to the client as they are made (through a spool the catalog
// passes on once its lock is released, catalog_group_emit.go; read once
// on a snapshot, groupExport) with their returned rows: held and spilled
// groups, held GROUP_CONCATs, HAVING, grouped joins, and shapes still
// returned whole.
func TestGroupedResultsStream(t *testing.T) {
	db, ctx := groupStreamDB(t)
	cases := []struct {
		q      string
		stream bool
	}{
		{"SELECT a, COUNT(*), SUM(id), MIN(b), MAX(d) FROM g GROUP BY a", true},
		{"SELECT a, GROUP_CONCAT(DISTINCT b ORDER BY b DESC), AVG(d) FROM g GROUP BY a", true},
		{"SELECT a % 5000 AS m, COUNT(*), MAX(j) FROM g GROUP BY m HAVING m > 10", true},
		{"SELECT a, b, COUNT(*) FROM g GROUP BY a, b", true},
		{"SELECT g.a, COUNT(*), MAX(h.b) FROM g JOIN g h ON h.id = g.id GROUP BY g.a", true},
		// A probe keeps its groups and sends them from its spool.
		{"SELECT a, COUNT(*) FROM g WHERE id > 10 GROUP BY a", true},
		{"SELECT a, COUNT(*), MAX(b) FROM g WHERE b <> 'b3' GROUP BY a HAVING COUNT(*) > 0", true},
		{"SELECT g.a, COUNT(*) FROM g JOIN g h ON h.id = g.id WHERE g.id > 10 GROUP BY g.a", true},
		{"SELECT a, COUNT(*) FROM g WHERE a IN (SELECT id FROM g h) GROUP BY a", true},
		{"SELECT a, COUNT(*) FROM g WHERE id < 3000 GROUP BY a", false},
		{"SELECT b, COUNT(*) FROM g WHERE id > 10 GROUP BY b", false},
		{"SELECT a, COUNT(*) FROM g WHERE id < 0 GROUP BY a", false},
		{"SELECT a, COUNT(*) FROM g GROUP BY a ORDER BY a DESC", false},
		{"SELECT a, COUNT(*) FROM g GROUP BY a LIMIT 5000", false},
		{"SELECT b, COUNT(*) FROM g GROUP BY b", false}, // 13 groups
		{"SELECT a, COUNT(*) FROM g GROUP BY a WITH ROLLUP", false},
	}
	run := func(spill bool) {
		for _, c := range cases {
			var want []string
			func() {
				defer catalog.SetGroupResultStreaming(false)()
				want = materialized(t, db, ctx, c.q)
			}()
			f := &fakeStreamer{}
			kept := keptProbeResults.Load()
			rows, got := streamed(t, db, ctx, c.q, f)
			if c.stream != rows.Streamed() {
				t.Errorf("%s (spill %v): streamed %v, want %v", c.q, spill, rows.Streamed(), c.stream)
			}
			// A probe (WHERE) sends the groups it kept: no second read.
			if probe := strings.Contains(c.q, "WHERE"); probe != (keptProbeResults.Load() > kept) {
				t.Errorf("%s: sent from a probe's kept rows %v, want %v", c.q, !probe, probe)
			}
			if rows.Streamed() && (f.started != 1 || f.count != int64(len(want))) {
				t.Errorf("%s: started %d, count %d, want %d", c.q, f.started, f.count, len(want))
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("%s (spill %v): %d rows differ from the returned %d", c.q, spill, len(got), len(want))
				for i := range got {
					if i >= len(want) || got[i] != want[i] {
						t.Logf("row %d: got %s", i, got[i])
						if i < len(want) {
							t.Logf("row %d: want %s", i, want[i])
						}
						break
					}
				}
			}
		}
	}
	run(false)
	defer catalog.SetGroupSpillBytes(1)()
	before := catalog.GroupSpillRunCount()
	run(true)
	if catalog.GroupSpillRunCount() == before {
		t.Fatal("no group spilled")
	}
}

// TestGroupStreamSendsWithoutCatalogLock: streamed groups reach the client
// after the catalog lock is released, so DDL can run while it reads them.
func TestGroupStreamSendsWithoutCatalogLock(t *testing.T) {
	db, ctx := groupStreamDB(t)
	f := &fakeStreamer{at: 5000}
	f.during = func() {
		done := make(chan error, 1)
		go func() {
			_, err := db.Exec(WithSession(context.Background(), NewSession()), "CREATE TABLE ddl_during_groups (a INT)")
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("DDL during the stream: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("DDL waited for the streamed groups: the catalog lock is held while rows are sent")
		}
	}
	rows, err := db.Query(WithRowStreamer(ctx, f), "SELECT a, COUNT(*) FROM g GROUP BY a")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Streamed() || len(f.rows) != 7001 {
		t.Fatalf("streamed %v, %d rows", rows.Streamed(), len(f.rows))
	}
}

// TestGroupProbeKeptRows: a probe that keeps its grouped rows
// (BindRowSinkProbeKeeping) and is disturbed by a commit drops them and
// reads again (on a snapshot), so the client gets the groups after the
// commit, and no scratch file is left behind.
func TestGroupProbeKeptRows(t *testing.T) {
	db, ctx := groupStreamDB(t)
	var tries atomic.Int32
	consistentReadTryHook = func() {
		if tries.Add(1) != 1 {
			return
		}
		done := make(chan error, 1)
		go func() {
			_, err := db.Exec(WithSession(context.Background(), NewSession()),
				"INSERT INTO g VALUES (90001, 90001, 'x', 1, '{}'), (90002, 90002, 'x', 1, '{}')")
			done <- err
		}()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	// A join: a single-table read copies its table atomically and is
	// never read again.
	q := "SELECT g.a, COUNT(*) FROM g JOIN g h ON h.id = g.id WHERE g.id >= 0 GROUP BY g.a"
	f := &fakeStreamer{}
	rows, got := streamed(t, db, ctx, q, f)
	consistentReadTryHook = nil
	// The commit came after the probe's read: its two groups are there
	// only when the kept rows were dropped and the statement read again.
	if tries.Load() != 1 || !rows.Streamed() || len(got) != 7003 {
		t.Fatalf("%d tries, streamed %v, %d rows, want 7003", tries.Load(), rows.Streamed(), len(got))
	}
	if want := materialized(t, db, ctx, q); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("streamed rows differ from the returned %d", len(want))
	}
	if left, _ := filepath.Glob(db.path + ".spill-*"); len(left) > 0 {
		t.Fatalf("scratch files left: %v", left)
	}
}

// TestGroupedUnionBranchProbes: a UNION's branch probes get grouped rows
// returned, not kept (only a top-level statement's probe sends kept rows).
func TestGroupedUnionBranchProbes(t *testing.T) {
	db, ctx := groupStreamDB(t)
	for _, q := range []string{
		"SELECT a, COUNT(*) FROM g WHERE id > 10 GROUP BY a UNION ALL SELECT id, a FROM g WHERE id < 5",
		"SELECT id, a FROM g WHERE id < 5000 UNION ALL SELECT a, COUNT(*) FROM g WHERE id > 10 GROUP BY a",
	} {
		want := materialized(t, db, ctx, q)
		_, got := streamed(t, db, ctx, q, &fakeStreamer{})
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows differ from the returned %d", q, len(got), len(want))
		}
	}
}
