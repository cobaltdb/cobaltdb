package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// fakeStreamer records what a streamed result sends; during can run once
// after the given number of rows (writes while the statement runs).
type fakeStreamer struct {
	started int
	first   int
	rows    []string
	at      int
	during  func()
	count   int64 // the Rows' row count
}

func (f *fakeStreamer) StartRows(first *Rows) error {
	f.started++
	f.first = len(first.rows)
	return nil
}

func (f *fakeStreamer) SendRow(row []interface{}) error {
	f.rows = append(f.rows, fmt.Sprintf("%v", row))
	if f.during != nil && len(f.rows) == f.at {
		f.during()
	}
	return nil
}

func streamTestDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "s.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	if _, err := db.Exec(ctx, "CREATE TABLE big (id INT PRIMARY KEY, v INT, s VARCHAR(20))"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO big VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, 1, 's%d')", j, j)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	return db, ctx
}

// materialized runs q without a streamer.
func materialized(t *testing.T, db *DB, ctx context.Context, q string) []string {
	t.Helper()
	rows, err := db.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for _, r := range rows.rows {
		out = append(out, fmt.Sprintf("%v", r))
	}
	return out
}

func streamed(t *testing.T, db *DB, ctx context.Context, q string, f *fakeStreamer) (*Rows, []string) {
	t.Helper()
	rows, err := db.Query(WithRowStreamer(ctx, f), q)
	if err != nil {
		t.Fatal(err)
	}
	f.count = rows.rowCount()
	defer rows.Close()
	if !rows.Streamed() {
		var out []string
		for _, r := range rows.rows {
			out = append(out, fmt.Sprintf("%v", r))
		}
		return rows, out
	}
	return rows, f.rows
}

// A large single-table result goes to the streamer as it is read, after
// metadata from its first rows; a small one, and statements the catalog
// cannot stream, return their rows as before. Each gives the rows the
// materialized query gives.
func TestQueryStreamsLargeResults(t *testing.T) {
	db, ctx := streamTestDB(t)
	cases := []struct {
		q      string
		stream bool
	}{
		{"SELECT * FROM big", true},
		{"SELECT id, v + 1, UPPER(s) FROM big WHERE id % 2 = 0", true},
		{"SELECT id FROM big LIMIT 6000 OFFSET 7", true},
		{"SELECT id FROM big LIMIT 4096", false},
		{"SELECT id FROM big WHERE id < 100", false},
		{"SELECT id FROM big ORDER BY v, id DESC", true},  // sorted on the way (catalog_order_spill.go)
		{"SELECT id FROM big ORDER BY s LIMIT 10", false}, // top-N
		{"SELECT id FROM big WHERE id < 5000 ORDER BY s", true},
		{"SELECT DISTINCT id FROM big", true}, // DISTINCT in the scan
		{"SELECT DISTINCT v FROM big", false}, // few values: a small result
		{"SELECT DISTINCT id FROM big ORDER BY id DESC", false},
		{"SELECT id FROM big WHERE id IN (SELECT id FROM big WHERE v = 1)", true}, // through a spool (catalog_subquery_stream.go)
		{"SELECT * FROM (SELECT id, s FROM big) d", true},                         // read a batch at a time (catalog_derived_stream.go)
		{"SELECT * FROM (SELECT id, s FROM big ORDER BY s DESC) d", true},
		{"SELECT * FROM (SELECT id, s FROM big) d ORDER BY s", false},
		{"SELECT b.id FROM big b JOIN big c ON c.id = b.id", true}, // through a spool (catalog_join_stream.go)
	}
	for _, tc := range cases {
		want := materialized(t, db, ctx, tc.q)
		f := &fakeStreamer{}
		rows, got := streamed(t, db, ctx, tc.q, f)
		if rows.Streamed() != tc.stream {
			t.Errorf("%s: streamed %v, want %v", tc.q, rows.Streamed(), tc.stream)
		}
		if tc.stream && (f.started != 1 || f.first != streamFirstRows) {
			t.Errorf("%s: StartRows called %d times with %d rows", tc.q, f.started, f.first)
		}
		if strings.Join(got, ";") != strings.Join(want, ";") {
			t.Errorf("%s: %d rows differ from the materialized %d", tc.q, len(got), len(want))
		}
		if f.count != int64(len(want)) {
			t.Errorf("%s: row count %d, want %d", tc.q, f.count, len(want))
		}
	}
	// FOUND_ROWS() counts the streamed rows.
	if _, err := db.Query(WithRowStreamer(ctx, &fakeStreamer{}), "SELECT id FROM big"); err != nil {
		t.Fatal(err)
	}
	if got := materialized(t, db, ctx, "SELECT FOUND_ROWS()"); fmt.Sprint(got) != "[[10000]]" {
		t.Errorf("FOUND_ROWS() after a streamed SELECT = %v", got)
	}
}

// A streamed statement reads one snapshot: writes committed while its rows
// are being sent (after the probe and the first rows) are not seen.
func TestStreamedResultIsOneSnapshot(t *testing.T) {
	db, ctx := streamTestDB(t)
	want := materialized(t, db, ctx, "SELECT id, v, s FROM big")
	f := &fakeStreamer{at: 5000}
	f.during = func() {
		done := make(chan error, 1)
		go func() { // another connection
			wctx := WithSession(context.Background(), NewSession())
			for _, q := range []string{
				"UPDATE big SET v = 2",
				"DELETE FROM big WHERE id % 3 = 0",
				"INSERT INTO big VALUES (20000, 9, 'late'), (-1, 9, 'early')",
			} {
				if _, err := db.Exec(wctx, q); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	rows, got := streamed(t, db, ctx, "SELECT id, v, s FROM big", f)
	if !rows.Streamed() {
		t.Fatal("the result was not streamed")
	}
	if strings.Join(got, ";") != strings.Join(want, ";") {
		for i := range got {
			if i < len(want) && got[i] != want[i] {
				t.Logf("first difference at %d: %q want %q", i, got[i], want[i])
				break
			}
		}
		t.Fatalf("the streamed result saw writes made while it was sent (%d rows, want %d)", len(got), len(want))
	}
	if after := materialized(t, db, ctx, "SELECT COUNT(*), MIN(v) FROM big"); fmt.Sprint(after) != "[[6668 2]]" {
		t.Fatalf("after the writes: %v", after)
	}
}

// Inside a transaction a streamed result includes the transaction's own
// writes, and one started WITH CONSISTENT SNAPSHOT streams from its
// snapshot.
func TestStreamedResultInTransactions(t *testing.T) {
	db, ctx := streamTestDB(t)
	run := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	run("BEGIN")
	run("UPDATE big SET v = 5 WHERE id < 10")
	run("INSERT INTO big VALUES (50000, 7, 'mine')")
	want := materialized(t, db, ctx, "SELECT * FROM big")
	_, got := streamed(t, db, ctx, "SELECT * FROM big", &fakeStreamer{})
	if strings.Join(got, ";") != strings.Join(want, ";") || len(got) != 10001 {
		t.Fatalf("own writes: %d rows, want %d", len(got), len(want))
	}
	run("ROLLBACK")

	run("START TRANSACTION WITH CONSISTENT SNAPSHOT")
	want = materialized(t, db, ctx, "SELECT * FROM big")
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(WithSession(context.Background(), NewSession()), "UPDATE big SET v = 3")
		done <- err
	}()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	rows, got := streamed(t, db, ctx, "SELECT * FROM big", &fakeStreamer{})
	if !rows.Streamed() || strings.Join(got, ";") != strings.Join(want, ";") {
		t.Fatalf("consistent snapshot: streamed %v, %d rows", rows.Streamed(), len(got))
	}
	run("COMMIT")
}
