package engine

import (
	"strings"
	"testing"
)

// A USING-merged name that a source outside the merge also has is MySQL's
// 1052 (catalog_using_ambiguity.go): a streamed query fails before metadata
// reaches the client, with or without rows to produce, while a merge
// without a third holder of the name still streams.
func TestUsingMergedNameAgainstThirdSourceStreamed(t *testing.T) {
	db, ctx := streamTestDB(t)
	for q, want := range map[string]string{
		"SELECT id FROM big a JOIN big b USING (id) JOIN big c ON c.id = a.id":               "ambiguous column name: id in field list",
		"SELECT id FROM big a JOIN big b USING (id) JOIN big c ON c.id = a.id WHERE a.v < 0": "ambiguous column name: id in field list",
		"SELECT a.s FROM big a JOIN big b USING (id), big c WHERE id < 0":                    "ambiguous column name: id in where clause",
		"SELECT a.s FROM big a NATURAL JOIN big b JOIN big c ON c.id = a.id ORDER BY id + 1": "ambiguous column name: id in order clause",
	} {
		f := &fakeStreamer{}
		rows, err := db.Query(WithRowStreamer(ctx, f), q)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error", q)
			continue
		}
		if err.Error() != want || f.started != 0 || len(f.rows) != 0 {
			t.Errorf("%s: %v (want %q), started %d, rows %d", q, err, want, f.started, len(f.rows))
		}
	}
	q := "SELECT id, c.s FROM big a JOIN big b USING (id) JOIN big c USING (id)"
	want := materialized(t, db, ctx, q)
	f := &fakeStreamer{}
	if _, got := streamed(t, db, ctx, q, f); len(want) != 10000 || strings.Join(got, ";") != strings.Join(want, ";") {
		t.Errorf("%s: streamed rows differ from the materialized ones (%d)", q, len(want))
	}
}
