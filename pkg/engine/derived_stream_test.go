package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestDerivedResultsStream compares outer queries over derived tables and
// views, which read the derived rows a batch at a time
// (catalog_derived_stream.go), with the held derived result, through
// Query and through a row streamer (rows forwarded, a client's through a
// scratch-file spool).
func TestDerivedResultsStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		"CREATE TABLE d (id INT PRIMARY KEY, a INT, b VARCHAR(10) COLLATE utf8mb4_general_ci, x DECIMAL(8,2), n INT)",
		"CREATE VIEW vw AS SELECT id, a + 1 AS a1, b FROM d",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 6000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO d VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			n := "NULL"
			if j%4 != 0 {
				n = fmt.Sprint(j % 13)
			}
			b := fmt.Sprintf("b%d", j%40)
			if j%3 == 0 {
				b = strings.ToUpper(b)
			}
			fmt.Fprintf(&sb, "(%d, %d, '%s', %d.%02d, %s)", j, j%17, b, j%500, j%100, n)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	// min and max: the derived batches the outer query reads from a row
	// sink (0: held; max -1: no bound).
	queries := []struct {
		q        string
		min, max int64
	}{
		// COUNT only
		{"SELECT COUNT(*) FROM (SELECT * FROM d) x", 6, 6},
		{"SELECT COUNT(*) AS aggregate FROM (SELECT a, b FROM d WHERE a > 3) AS aggregate_table WHERE b <> 'B7'", 2, -1},
		{"SELECT COUNT(n), COUNT(*), COUNT(1), COUNT(n + a) AS c4 FROM (SELECT * FROM d ORDER BY b DESC, id) x", 2, -1},
		{"SELECT COUNT(*) FROM (SELECT DISTINCT a FROM d) x", 1, 1},
		{"SELECT COUNT(*) FROM (SELECT DISTINCT b FROM d) x WHERE b LIKE 'b1%'", 1, 1},
		{"SELECT COUNT(*) FROM (SELECT a FROM d GROUP BY a) x", 1, 1},              // catalog_group_emit.go
		{"SELECT COUNT(*) FROM (SELECT a FROM d UNION SELECT id FROM d) x", 2, -1}, // catalog_union_spill.go
		{"SELECT COUNT(*) FROM (SELECT * FROM d LIMIT 3000 OFFSET 100) x", 2, -1},
		{"SELECT COUNT(*) FROM (SELECT d.id FROM d JOIN d e ON e.id = d.a + 1) x", 2, -1},
		{"SELECT COUNT(*) FROM (SELECT * FROM d WHERE id < 0) x", 0, 0},
		{"SELECT COUNT(*) FROM vw WHERE a1 > 5", 2, -1},
		{"SELECT COUNT(*) FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY b) AS r FROM d) x WHERE r % 7 = 0", 2, -1},
		// projection
		{"SELECT * FROM (SELECT * FROM d) x", 2, -1},
		{"SELECT id, b, x * 2 FROM (SELECT * FROM d WHERE a % 3 = 0) t WHERE n IS NULL", 2, -1},
		{"SELECT id FROM (SELECT id, b FROM d ORDER BY b, id) t LIMIT 50 OFFSET 2000", 2, 3},
		{"SELECT id, b FROM (SELECT id, b FROM d ORDER BY b DESC, id) t LIMIT 5000", 2, 5},
		{"SELECT t.id, UPPER(t.b) FROM (SELECT id, b FROM d) t LIMIT 0", 1, 1},
		{"SELECT * FROM (SELECT id FROM d WHERE id > 100000) t", 0, 0},
		{"SELECT * FROM (SELECT id + 1, 'lit', b FROM d) t WHERE b = 'B9'", 2, -1},
		{"SELECT * FROM vw WHERE a1 > 3", 2, -1},
		{"SELECT b, a1 * 2 FROM vw LIMIT 4500 OFFSET 7", 2, 5},
		// aggregates folded row by row (catalog_derived_aggregate.go):
		// sums of DECIMAL, integer, text and DOUBLE values, MIN/MAX of a
		// case-insensitive column (the first of equal values), groups in
		// first-appearance order with their first rows, no rows, LIMIT
		{"SELECT a, COUNT(*) FROM (SELECT * FROM d) t GROUP BY a", 2, -1},
		{"SELECT SUM(x), COUNT(*) FROM (SELECT * FROM d) t", 2, -1},
		{"SELECT COUNT(*) FROM (SELECT * FROM d) t LIMIT 1", 2, -1},
		{"SELECT SUM(x), AVG(x), MIN(b), MAX(b), MIN(n), MAX(id), AVG(n), SUM(n), COUNT(n) FROM (SELECT * FROM d) t", 2, -1},
		{"SELECT SUM(b), AVG(b), MAX(x) FROM (SELECT * FROM d WHERE a < 9) t WHERE n IS NOT NULL", 2, -1},
		{"SELECT SUM(z), AVG(z), MIN(z) AS lo FROM (SELECT x * 1.5e0 + 0.1e0 AS z FROM d) t", 2, -1},
		{"SELECT b, COUNT(*), SUM(x), MAX(n), MIN(id) FROM (SELECT * FROM d) t GROUP BY b", 2, -1},
		{"SELECT LOWER(b) AS l, b, 'k', id, AVG(x) FROM (SELECT * FROM d) t GROUP BY LOWER(b), n", 2, -1},
		{"SELECT a1 % 5, COUNT(*), MIN(b) FROM vw WHERE id > 10 GROUP BY a1 % 5 LIMIT 3 OFFSET 1", 2, -1},
		{"SELECT a % 4 FROM (SELECT * FROM d) t GROUP BY a % 4", 2, -1},
		{"SELECT SUM(x), COUNT(*), MAX(b), 'c', id FROM (SELECT * FROM d WHERE id < 0) t", 0, 0},
		{"SELECT a, SUM(x) FROM (SELECT * FROM d WHERE id < 0) t GROUP BY a", 0, 0},
		{"SELECT SUM(c), MAX(a), AVG(c), COUNT(*) FROM (SELECT a, COUNT(*) AS c FROM d GROUP BY a) t", 1, 1},
		{"SELECT SUM(n) FROM (SELECT n FROM d UNION ALL SELECT a FROM d) t", 2, -1},
		// held
		{"SELECT a, SUM(x) FROM (SELECT * FROM d) t GROUP BY a HAVING SUM(x) > 3", 0, 0},
		{"SELECT a, COUNT(*) FROM (SELECT * FROM d) t GROUP BY a ORDER BY 2, 1", 0, 0},
		{"SELECT COALESCE(SUM(n), 0), MAX(x) * 2 FROM (SELECT * FROM d) t", 0, 0},
		{"SELECT GROUP_CONCAT(b), COUNT(*) FROM (SELECT * FROM d WHERE id < 50) t", 0, 0},
		{"SELECT DISTINCT b FROM (SELECT * FROM d) t", 0, 0},
		{"SELECT COUNT(*) FROM (SELECT * FROM d) t HAVING COUNT(*) > 10000", 0, 0},
		{"SELECT COUNT(DISTINCT a), COUNT(*) FROM (SELECT * FROM d) t", 0, 0},
		{"SELECT COUNT(*) FILTER (WHERE a > 3), COUNT(*) FROM (SELECT * FROM d) t", 0, 0},
	}
	show := func(cols []string, rows [][]interface{}) []string {
		out := []string{strings.Join(cols, ",")}
		for _, r := range rows {
			out = append(out, fmt.Sprintf("%T:%v", r, r))
			for _, v := range r {
				// Scanned text is a StringBox or a string, by path.
				out[len(out)-1] += strings.Replace(fmt.Sprintf("|%T", v), "catalog.StringBox", "string", 1)
			}
		}
		return out
	}
	run := func(q string) ([]string, error) {
		rows, err := db.Query(ctx, q)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return show(rows.Columns(), rows.rows), nil
	}
	for _, c := range queries {
		q := c.q
		restore := catalog.SetDerivedStreaming(false)
		want, werr := run(q)
		restore()
		before := catalog.DerivedStreamedBatches()
		got, gerr := run(q)
		if n := catalog.DerivedStreamedBatches() - before; n < c.min || (c.max >= 0 && n > c.max) {
			t.Errorf("%s: read %d derived batches, want %d to %d", q, n, c.min, c.max)
		}
		if fmt.Sprint(werr) != fmt.Sprint(gerr) {
			t.Errorf("%s: error %v, want %v", q, gerr, werr)
			continue
		}
		if werr != nil {
			t.Fatalf("%s: %v", q, werr)
		}
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("%s: %d rows differ from the held %d", q, len(got), len(want))
			for i := range got {
				if i >= len(want) || got[i] != want[i] {
					t.Errorf("first difference at %d: %s, want %s", i, got[i], want[min(i, len(want)-1)])
					break
				}
			}
		}
		// Through a row streamer: the rows the client gets.
		restore = catalog.SetDerivedStreaming(false)
		held := materialized(t, db, ctx, q)
		restore()
		f := &fakeStreamer{}
		rs, sent := streamed(t, db, ctx, q, f)
		if strings.Join(sent, "\n") != strings.Join(held, "\n") {
			t.Errorf("%s: streamer got %d rows, want %d", q, len(sent), len(held))
		}
		if q == "SELECT * FROM (SELECT * FROM d) x" && !rs.Streamed() {
			t.Errorf("%s: not streamed", q)
		}
	}
	// Errors keep their place: the derived statement's wrapped, the
	// outer query's as they are.
	for _, q := range []string{
		"SELECT COUNT(*) FROM (SELECT CAST(CONCAT('x', id) AS JSON) AS j FROM d) t",
		"SELECT id FROM (SELECT * FROM d) t WHERE nosuch = 1",
		"SELECT COUNT(nosuch) FROM (SELECT * FROM d) t",
		"SELECT id FROM (SELECT * FROM d) t WHERE CAST(CONCAT('x', id) AS JSON) IS NULL",
	} {
		restore := catalog.SetDerivedStreaming(false)
		_, werr := run(q)
		restore()
		_, gerr := run(q)
		if fmt.Sprint(werr) != fmt.Sprint(gerr) {
			t.Errorf("%s: error %v, want %v", q, gerr, werr)
		}
	}
	if left, _ := filepath.Glob(path + ".spill-*"); len(left) > 0 {
		t.Errorf("scratch files left: %v", left)
	}
}
