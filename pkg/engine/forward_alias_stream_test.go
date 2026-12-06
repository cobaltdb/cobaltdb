package engine

import (
	"strings"
	"testing"
)

// A forward SELECT alias reference in a subquery (MySQL's 1247) fails a
// streamed query before metadata reaches the client, with or without rows
// to produce; a nearer column of the same name still streams.
func TestForwardAliasReferenceStreamed(t *testing.T) {
	db, ctx := streamTestDB(t)
	for _, q := range []string{
		"SELECT (SELECT w) AS x, 1 AS w FROM big",
		"SELECT (SELECT w) AS x, 1 AS w FROM big WHERE id < 0",
		"SELECT id, (SELECT (SELECT w)) AS x, v AS w FROM big",
	} {
		f := &fakeStreamer{}
		rows, err := db.Query(WithRowStreamer(ctx, f), q)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error", q)
			continue
		}
		if err.Error() != "Reference 'w' not supported (forward reference in item list)" || f.started != 0 || len(f.rows) != 0 {
			t.Errorf("%s: %v, started %d, rows %d", q, err, f.started, len(f.rows))
		}
	}
	q := "SELECT id, (SELECT s) AS v, 1 AS s FROM big"
	want := materialized(t, db, ctx, q)
	f := &fakeStreamer{}
	if _, got := streamed(t, db, ctx, q, f); len(want) != 10000 || strings.Join(got, ";") != strings.Join(want, ";") {
		t.Errorf("%s: streamed rows differ from the materialized ones (%d)", q, len(want))
	}
}
