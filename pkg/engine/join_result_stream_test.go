package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A large join result goes to the streamer as the join makes it (through
// a scratch file, since the join holds the catalog lock), after metadata
// from its first rows; small results, and joins with ORDER BY, DISTINCT,
// grouping or windows, return their rows as before. Each gives the rows
// catalog.SetJoinStreaming(false) gives, LIMIT/OFFSET, LEFT joins,
// unmatched rows, a WHERE, expressions and a select-list subquery
// included.
func TestJoinResultsStream(t *testing.T) {
	db, ctx := streamTestDB(t)
	if _, err := db.Exec(ctx, "CREATE TABLE side (id INT PRIMARY KEY, big_id INT, note VARCHAR(20), b VARBINARY(4))"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO side VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d, 'note%d', x'00ff%04x')", j, (j*7)%12000, j, j)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		q      string
		stream bool
	}{
		{"SELECT * FROM big b JOIN side s ON s.big_id = b.id", true},
		{"SELECT b.id, s.note, b.v + s.id FROM big b LEFT JOIN side s ON s.big_id = b.id", true},
		{"SELECT b.id, s.b FROM big b LEFT JOIN side s ON s.id = b.id WHERE b.id % 3 <> 1", true},
		{"SELECT b.id, s.note FROM big b JOIN side s ON s.note = CONCAT('note', b.id) LIMIT 6000 OFFSET 500", true},
		{"SELECT b.s, (SELECT COUNT(*) FROM side x WHERE x.big_id = b.id) FROM big b LEFT JOIN side s ON s.id = b.id", true},
		{"SELECT b.id FROM big b JOIN side s ON s.big_id = b.id LIMIT 10", false},
		{"SELECT b.id FROM big b JOIN side s ON s.big_id = b.id WHERE b.id < 50", false},
		{"SELECT b.id, s.note FROM big b JOIN side s ON s.id = b.id AND s.id < 10", false}, // read once on a snapshot (joinExport), small
		{"SELECT b.id, s.id FROM big b JOIN side s ON s.big_id = b.id ORDER BY s.id DESC", false},
		{"SELECT DISTINCT b.v FROM big b JOIN side s ON s.big_id = b.id", false},
		{"SELECT b.v, COUNT(*) FROM big b JOIN side s ON s.big_id = b.id GROUP BY b.v", false},
	}
	for _, c := range cases {
		var want []string
		func() {
			defer catalog.SetJoinStreaming(false)() // restored when materialized fails too
			want = materialized(t, db, ctx, c.q)
		}()
		f := &fakeStreamer{}
		rows, err := db.Query(WithRowStreamer(ctx, f), c.q)
		if err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		got := f.rows
		streamedRows := rows.Streamed()
		if !streamedRows {
			got = nil
			for _, r := range rows.rows {
				got = append(got, fmt.Sprintf("%v", r))
			}
		}
		rows.Close()
		if c.stream && !streamedRows {
			t.Errorf("%s: not streamed", c.q)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows differ from the held %d", c.q, len(got), len(want))
			for i := range got {
				if i >= len(want) || got[i] != want[i] {
					w := "(none)"
					if i < len(want) {
						w = want[i]
					}
					t.Errorf("first difference at %d: %s, want %s", i, got[i], w)
					break
				}
			}
		}
	}
}

// A streamed join's rows reach the client after the catalog lock is
// released: DDL from another connection runs while the client is still
// taking them (a slow client used to be able to hold every DDL, and every
// reader behind it).
func TestJoinStreamSendsWithoutCatalogLock(t *testing.T) {
	db, ctx := streamTestDB(t)
	f := &fakeStreamer{at: 5000}
	f.during = func() {
		done := make(chan error, 1)
		go func() {
			_, err := db.Exec(WithSession(context.Background(), NewSession()), "CREATE TABLE ddl_during_stream (a INT)")
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("DDL during the stream: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("DDL waited for the streamed join: the catalog lock is held while rows are sent")
		}
	}
	rows, err := db.Query(WithRowStreamer(ctx, f), "SELECT b.id, c.s FROM big b JOIN big c ON c.id = b.id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Streamed() || len(f.rows) != 10000 {
		t.Fatalf("streamed %v, %d rows", rows.Streamed(), len(f.rows))
	}
}
