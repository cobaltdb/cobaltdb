package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestTopLevelSetOpsStream compares streamed top-level INTERSECT and
// EXCEPT [ALL] results (the right side kept as keys, the left side sent
// as read, union_stream.go) with the combined ones: rows in order,
// columns and types, with the keys in memory and in scratch files.
func TestTopLevelSetOpsStream(t *testing.T) {
	db, ctx := streamTestDB(t)
	must := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	must("CREATE TABLE dup (id INT PRIMARY KEY, v INT, s VARCHAR(10) COLLATE utf8mb4_general_ci, d DATE, dt DATETIME)")
	for i := 0; i < 8000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO dup VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			s := fmt.Sprintf("'%s%d'", []string{"x", "X"}[j%2], j%900)
			if j%97 == 0 {
				s = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %d, %s, '2024-01-%02d', '2024-01-%02d %02d:00:00')", j, (j*7)%1500, s, j%28+1, j%31+1, j%2*10)
		}
		must(sb.String())
	}
	cases := []struct {
		q      string
		stream bool
	}{
		{"SELECT v FROM dup INTERSECT SELECT v FROM dup WHERE id % 3 = 0", true},
		{"SELECT v FROM dup INTERSECT ALL SELECT v FROM dup WHERE id % 3 = 0", true},
		{"SELECT v FROM dup WHERE id < 3000 INTERSECT ALL SELECT v FROM dup", true},
		{"SELECT v FROM dup EXCEPT SELECT v FROM dup WHERE id < 1000", true},
		{"SELECT v FROM dup EXCEPT ALL SELECT v FROM dup WHERE id < 1000", true},
		{"SELECT id, v FROM dup EXCEPT SELECT id, v FROM big", true},
		{"SELECT id, s FROM big INTERSECT ALL SELECT id, s FROM big WHERE v = 1", true},
		// Case-insensitive columns compare folded, spelled as the first row.
		{"SELECT s FROM dup INTERSECT ALL SELECT s FROM dup WHERE id % 5 = 0", true},
		{"SELECT s FROM dup EXCEPT ALL SELECT s FROM dup WHERE id % 2 = 0", true},
		{"SELECT s FROM dup INTERSECT SELECT s FROM dup WHERE id < 50", true},
		// Text and number sides; DATE and DATETIME.
		{"SELECT CAST(id AS CHAR) FROM big INTERSECT SELECT v FROM dup", true},
		{"SELECT v FROM dup EXCEPT ALL SELECT s FROM big", true},
		{"SELECT d FROM dup INTERSECT ALL SELECT d FROM dup WHERE id % 3 = 0", true},
		{"SELECT dt FROM dup EXCEPT SELECT d FROM dup", true},
		{"SELECT d FROM dup EXCEPT SELECT dt FROM dup WHERE id < 10", true},
		{"SELECT d FROM dup EXCEPT ALL SELECT dt FROM dup WHERE id < 10", true},
		// UNION chains below (EXCEPT associates left).
		{"SELECT id FROM big WHERE id < 5000 UNION ALL SELECT v FROM dup EXCEPT ALL SELECT v FROM dup WHERE id % 4 = 0", true},
		{"SELECT v FROM dup WHERE id < 3000 UNION SELECT v FROM big EXCEPT SELECT v FROM dup WHERE id % 4 = 0", true},
		{"SELECT v FROM dup UNION ALL SELECT id FROM big EXCEPT ALL SELECT v FROM dup WHERE id > 7000", true},
		// LIMIT and OFFSET at the top.
		{"SELECT v FROM dup INTERSECT ALL SELECT v FROM dup WHERE id % 3 = 0 LIMIT 100 OFFSET 50", true},
		{"SELECT v FROM dup EXCEPT SELECT v FROM dup WHERE id < 1000 LIMIT 5", true},
		{"SELECT v FROM dup INTERSECT SELECT v FROM dup LIMIT 0", true},
		// Held: an INTERSECT below, ORDER BY, small results.
		{"SELECT v FROM dup INTERSECT SELECT v FROM dup WHERE id > 10 INTERSECT SELECT v FROM dup WHERE id < 7000", false},
		{"SELECT v FROM dup INTERSECT SELECT v FROM dup ORDER BY v", false},
		{"SELECT id FROM big WHERE id < 100 INTERSECT SELECT id FROM dup WHERE id < 100", false},
	}
	spills := catalog.UnionSpillCount()
	for n, c := range cases {
		if n == len(cases)/2 { // the second half's keys and rows go to scratch files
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
		if c.stream && len(want) == 0 && !strings.Contains(c.q, "LIMIT 0") {
			t.Errorf("%s: no rows: the case tests nothing", c.q)
		}
	}
	if catalog.UnionSpillCount() == spills {
		t.Error("nothing went to a scratch file")
	}
}
