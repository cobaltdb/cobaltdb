package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A large top-level UNION ALL goes to the streamer branch by branch, each
// row converted as the combined result converts it (a number side of a
// text column becomes text, DATE values of a DATETIME column are
// widened), with LIMIT/OFFSET across branches; a UNION (distinct) in the
// chain drops repeats of the rows below it through a key set, also once
// its keys are in a scratch file; small unions, unions whose types depend
// on values and other set operations return their rows as before. Each
// gives the rows and column types SetUnionAllStreaming(false) gives.
func TestUnionAllStreamsLargeResults(t *testing.T) {
	db, ctx := streamTestDB(t)
	must := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	must("CREATE TABLE other (id INT PRIMARY KEY, d DATE, dt DATETIME, m DECIMAL(6,2), name VARCHAR(10), c VARCHAR(10) COLLATE utf8mb4_general_ci)")
	for i := 0; i < 6000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO other VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, '2024-01-%02d', '2024-02-01 10:%02d:00', %d.5, 'n%d', 'N%d')", j, j%28+1, j%60, j%1000, j, j%7000)
		}
		must(sb.String())
	}
	cases := []struct {
		q      string
		stream bool
	}{
		{"SELECT * FROM big UNION ALL SELECT * FROM big", true},
		{"SELECT id, s FROM big UNION ALL SELECT id, s FROM big WHERE id < 5000 UNION ALL SELECT v, s FROM big WHERE id < 10", true},
		{"SELECT id, s FROM big UNION ALL SELECT id, name FROM other UNION ALL SELECT v, s FROM big WHERE id < 10", false}, // VARCHAR(20) with (10): typed by values above
		{"SELECT id, s FROM big UNION ALL SELECT id, name FROM other LIMIT 3000 OFFSET 9000", true},
		{"SELECT id FROM big UNION ALL SELECT id FROM other LIMIT 5", true},
		{"SELECT s FROM big UNION ALL SELECT m FROM other", true},     // DECIMAL side as text
		{"SELECT id FROM big UNION ALL SELECT name FROM other", true}, // INT side as text
		{"SELECT d FROM other UNION ALL SELECT dt FROM other UNION ALL SELECT d FROM other WHERE id < 7000", true},
		{"SELECT id, NULL FROM big UNION ALL SELECT id, dt FROM other", true},
		{"SELECT v, COUNT(*) FROM big GROUP BY v UNION ALL SELECT id, 1 FROM big", true}, // a branch the catalog does not stream
		{"SELECT id FROM big WHERE id < 100 UNION ALL SELECT id FROM other WHERE id < 100", false},
		{"SELECT IF(v > 1, s, 1e0) FROM big UNION ALL SELECT m FROM other", false}, // an untyped side: typed by its values
		{"SELECT COALESCE(s, id) FROM big UNION ALL SELECT m FROM other", true},    // VARCHAR(20), as MySQL types it
		{"SELECT id FROM big UNION SELECT id FROM other", true},
		{"SELECT v, s FROM big UNION SELECT v, s FROM big", true},
		{"SELECT id FROM big UNION ALL SELECT id FROM other UNION SELECT id FROM big WHERE id < 50", true},
		{"SELECT id FROM big UNION SELECT id FROM other UNION ALL SELECT id FROM other WHERE id < 20", true},
		{"SELECT v FROM big UNION SELECT v FROM big LIMIT 3", true},
		{"SELECT s FROM big UNION SELECT m FROM other LIMIT 100 OFFSET 9990", true},
		// DATE and DATETIME values are told apart before the widening.
		{"SELECT d FROM other UNION SELECT CAST(d AS DATETIME) FROM other", true},
		// Case-insensitive columns compare folded.
		{"SELECT c FROM other UNION SELECT name FROM other", true},
		{"SELECT name FROM other UNION SELECT c FROM other", true},
		{"SELECT id FROM big INTERSECT SELECT id FROM other", true},
		{"SELECT id FROM big UNION ALL SELECT id FROM other ORDER BY id DESC", false},
		{"SELECT id FROM big UNION ALL SELECT id FROM other ORDER BY id DESC LIMIT 70000", false}, // a page past maxUnionTopNRows
		{"SELECT id FROM big UNION ALL SELECT id FROM other ORDER BY id LIMIT 5 OFFSET 65535", false},
		// ORDER BY ... LIMIT keeps the page's rows only, ties in arrival order.
		{"SELECT v, s FROM big UNION ALL SELECT id, name FROM other ORDER BY v LIMIT 40 OFFSET 3", true},
		{"SELECT s FROM big UNION SELECT name FROM other ORDER BY 1 DESC LIMIT 50", true},
		{"SELECT v FROM big UNION SELECT id FROM other ORDER BY 1 LIMIT 7", true},
		{"SELECT id, NULL FROM big UNION ALL SELECT id, dt FROM other ORDER BY 2 DESC, 1 LIMIT 10 OFFSET 9995", true},
		{"SELECT id, NULL FROM big UNION ALL SELECT id, dt FROM other ORDER BY 2 NULLS LAST, id DESC LIMIT 10", true},
		{"SELECT c FROM other UNION SELECT name FROM other ORDER BY c DESC LIMIT 5", true},
		{"SELECT id FROM big INTERSECT SELECT id FROM other ORDER BY id DESC LIMIT 4", true},
		{"SELECT id, s FROM big UNION ALL SELECT id, name FROM other ORDER BY 1.0 LIMIT 5 OFFSET 2", true},
		{"SELECT id FROM big UNION ALL SELECT id FROM other ORDER BY id LIMIT 0", true},
	}
	spills := catalog.UnionSpillCount()
	for n, c := range cases {
		if n == len(cases)/2 { // the second half's keys go to scratch files
			defer catalog.SetUnionSpillBytes(64)()
		}
		restore := SetUnionAllStreaming(false)
		want := materialized(t, db, ctx, c.q)
		wantRows, err := db.Query(ctx, c.q)
		if err != nil {
			t.Fatal(err)
		}
		wantTypes := fmt.Sprint(wantRows.columns, wantRows.declTypes)
		wantRows.Close()
		restore()

		f := &fakeStreamer{}
		rows, err := db.Query(WithRowStreamer(ctx, f), c.q)
		if err != nil {
			t.Fatal(err)
		}
		f.count = rows.rowCount()
		gotTypes := fmt.Sprint(rows.columns, rows.declTypes)
		got := f.rows
		if !rows.Streamed() {
			got = nil
			for _, r := range rows.rows {
				got = append(got, fmt.Sprintf("%v", r))
			}
		}
		rows.Close()
		if rows.Streamed() != c.stream {
			t.Errorf("%s: streamed %v, want %v", c.q, rows.Streamed(), c.stream)
		}
		if gotTypes != wantTypes {
			t.Errorf("%s: columns and types %s, want %s", c.q, gotTypes, wantTypes)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows differ from the combined %d", c.q, len(got), len(want))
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
		if c.stream && (f.started != 1 || f.count != int64(len(want))) {
			t.Errorf("%s: StartRows %d times, count %d of %d", c.q, f.started, f.count, len(want))
		}
	}
	if catalog.UnionSpillCount() == spills {
		t.Error("no UNION keys went to a scratch file")
	}
	// An ORDER BY naming no result column fails as the combined result's.
	for _, q := range []string{
		"SELECT id FROM big UNION ALL SELECT id FROM other ORDER BY nosuch LIMIT 3",
		"SELECT id FROM big UNION SELECT id FROM other ORDER BY 2 LIMIT 3",
	} {
		restore := SetUnionAllStreaming(false)
		_, want := db.Query(ctx, q)
		restore()
		_, got := db.Query(WithRowStreamer(ctx, &fakeStreamer{}), q)
		if want == nil || got == nil || got.Error() != want.Error() {
			t.Errorf("%s: error %v, want %v", q, got, want)
		}
	}
}
