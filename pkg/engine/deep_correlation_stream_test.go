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
