package engine

import (
	"strings"
	"testing"
)

// Nested subqueries reading the outer row unqualified, two levels up, give
// the same rows when the result is sent to a client streamer as when it is
// collected, whether or not the statement's shape streams.
func TestDeepCorrelationStreamsAsMaterialized(t *testing.T) {
	db, ctx := streamTestDB(t)
	for _, q := range []string{
		"SELECT id, (SELECT (SELECT v + id)) FROM big",
		"SELECT * FROM (SELECT id, (SELECT (SELECT id * 2)) AS d FROM big) t",
		"SELECT b.id, (SELECT (SELECT s)) FROM big b JOIN (SELECT id AS cid FROM big) c ON c.cid = b.id",
	} {
		want := materialized(t, db, ctx, q)
		if len(want) != 10000 {
			t.Fatalf("%s: %d rows", q, len(want))
		}
		var wantFirst string
		switch {
		case strings.HasPrefix(q, "SELECT id,"):
			wantFirst = "[0 1]"
		case strings.HasPrefix(q, "SELECT *"):
			wantFirst = "[0 0]"
		default:
			wantFirst = "[0 s0]"
		}
		if want[0] != wantFirst {
			t.Fatalf("%s: first row %s, want %s", q, want[0], wantFirst)
		}
		f := &fakeStreamer{}
		rows, got := streamed(t, db, ctx, q, f)
		if strings.Join(got, ";") != strings.Join(want, ";") {
			t.Errorf("%s: streamed=%v rows differ from the materialized ones", q, rows.Streamed())
		}
		t.Logf("%s: streamed=%v", q, rows.Streamed())
		for i, r := range got {
			if r != want[i] {
				t.Fatalf("%s: row %d %s, want %s", q, i, r, want[i])
			}
		}
	}
}

// An ambiguous outer name fails a streamed query before metadata reaches
// the client, with or without rows to produce.
func TestDeepCorrelationAmbiguityStreamed(t *testing.T) {
	db, ctx := streamTestDB(t)
	for _, q := range []string{
		"SELECT (SELECT (SELECT id)) FROM big a, big b WHERE 1=0",
		"SELECT (SELECT id) FROM big a, big b WHERE a.id < 0",
		"SELECT (SELECT (SELECT s)) FROM big a JOIN big b ON a.id = b.id",
	} {
		f := &fakeStreamer{}
		rows, err := db.Query(WithRowStreamer(ctx, f), q)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error", q)
			continue
		}
		if !strings.Contains(err.Error(), "ambiguous column name") || f.started != 0 || len(f.rows) != 0 {
			t.Errorf("%s: %v, started %d, rows %d", q, err, f.started, len(f.rows))
		}
	}
	q := "SELECT a.id, (SELECT (SELECT a.s)) FROM big a, big b WHERE b.id = 0"
	want := materialized(t, db, ctx, q)
	f := &fakeStreamer{}
	if _, got := streamed(t, db, ctx, q, f); len(want) != 10000 || strings.Join(got, ";") != strings.Join(want, ";") {
		t.Errorf("%s: streamed rows differ from the materialized ones (%d)", q, len(want))
	}
}
