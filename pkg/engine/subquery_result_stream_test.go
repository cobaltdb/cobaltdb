package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestSubqueryResultsStream compares top-level single-table statements
// with subqueries, whose rows go to the client through a spool the
// catalog passes on once its lock is released
// (catalog_subquery_stream.go), with their returned rows: semi-joined
// EXISTS, IN and scalar subqueries, ORDER BY, LIMIT/OFFSET and windows,
// and shapes still returned whole.
func TestSubqueryResultsStream(t *testing.T) {
	db, ctx := groupStreamDB(t)
	cases := []struct {
		q      string
		stream bool
	}{
		{"SELECT id, a FROM g WHERE EXISTS (SELECT 1 FROM g h WHERE h.id = g.a)", true},
		{"SELECT id FROM g WHERE NOT EXISTS (SELECT 1 FROM g h WHERE h.id = g.a AND h.b = 'b3')", true},
		{"SELECT id, (SELECT MAX(d) FROM g h) AS m FROM g WHERE a IN (SELECT id FROM g h WHERE h.id < 6000)", true},
		{"SELECT id, b FROM g WHERE a IN (SELECT a FROM g h WHERE h.b <> 'b3') ORDER BY b DESC, id", true},
		{"SELECT id FROM g WHERE id IN (SELECT a FROM g h) LIMIT 5000 OFFSET 10", true},
		{"SELECT id, ROW_NUMBER() OVER (PARTITION BY b ORDER BY id DESC) FROM g WHERE a IN (SELECT id FROM g h)", true},
		{"SELECT id FROM g WHERE a IN (SELECT id FROM g h WHERE h.id < 10)", false}, // small
		{"SELECT a, COUNT(*) FROM g WHERE a IN (SELECT id FROM g h) GROUP BY a ORDER BY a DESC", false},
	}
	for _, c := range cases {
		var want []string
		func() {
			defer catalog.SetSubqueryStreaming(false)()
			want = materialized(t, db, ctx, c.q)
		}()
		f := &fakeStreamer{}
		rows, got := streamed(t, db, ctx, c.q, f)
		if c.stream != rows.Streamed() {
			t.Errorf("%s: streamed %v, want %v", c.q, rows.Streamed(), c.stream)
		}
		if rows.Streamed() && (f.started != 1 || f.count != int64(len(want))) {
			t.Errorf("%s: started %d, count %d, want %d", c.q, f.started, f.count, len(want))
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows differ from the returned %d", c.q, len(got), len(want))
		}
	}
	// Without the spool such a statement holds its rows.
	defer catalog.SetSubqueryStreaming(false)()
	if rows, _ := streamed(t, db, ctx, cases[0].q, &fakeStreamer{}); rows.Streamed() {
		t.Error("streamed with subquery streaming off")
	}
}

// TestSubqueryStreamSendsWithoutCatalogLock: a statement with a subquery
// scans holding the catalog lock, so its rows reach the client only after
// the lock is released, and DDL can run while the client reads them.
func TestSubqueryStreamSendsWithoutCatalogLock(t *testing.T) {
	db, ctx := groupStreamDB(t)
	f := &fakeStreamer{at: 5000}
	f.during = func() {
		done := make(chan error, 1)
		go func() {
			_, err := db.Exec(WithSession(context.Background(), NewSession()), "CREATE TABLE ddl_during_subquery (a INT)")
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("DDL during the stream: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("DDL waited for the streamed rows: the catalog lock is held while rows are sent")
		}
	}
	rows, err := db.Query(WithRowStreamer(ctx, f), "SELECT id FROM g WHERE id IN (SELECT a FROM g h)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Streamed() || len(f.rows) != 7000 {
		t.Fatalf("streamed %v, %d rows", rows.Streamed(), len(f.rows))
	}
}

// TestExistsSemiJoinKeepsValues: a semi-joined EXISTS reads its inner
// result as an IN subquery's values (through a row sink), not as rows,
// and finds what IN finds, a DECIMAL outer column against integers too.
func TestExistsSemiJoinKeepsValues(t *testing.T) {
	db, ctx := groupStreamDB(t)
	for _, p := range []struct{ exists, in string }{
		{"SELECT id FROM g WHERE EXISTS (SELECT 1 FROM g h WHERE h.id = g.a AND h.id % 3 = 0)",
			"SELECT id FROM g WHERE a IN (SELECT id FROM g h WHERE h.id % 3 = 0)"},
		{"SELECT id FROM g WHERE EXISTS (SELECT 1 FROM g h WHERE h.id = g.d)",
			"SELECT id FROM g WHERE d IN (SELECT id FROM g h)"},
		{"SELECT id FROM g WHERE NOT EXISTS (SELECT 1 FROM g h WHERE h.a = g.id)",
			"SELECT id FROM g WHERE id NOT IN (SELECT a FROM g h WHERE a IS NOT NULL)"},
	} {
		before := catalog.InSubqueryStreamedBatches()
		got := materialized(t, db, ctx, p.exists)
		if catalog.InSubqueryStreamedBatches() == before {
			t.Errorf("%s: no inner batch read through a row sink", p.exists)
		}
		want := materialized(t, db, ctx, p.in)
		if len(want) < 100 || strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows, IN gives %d", p.exists, len(got), len(want))
		}
	}
}
