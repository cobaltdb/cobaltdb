package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// ROW_NUMBER, RANK and DENSE_RANK over one window of plain columns are
// counted while the rows, sorted by their window keys through the
// external sort, go to the client (catalog_window_stream.go). Whatever
// the sort's budget, they give the rows and values the in-memory
// evaluation gives, in its order: partitions with NULLs, several
// partition columns, case-insensitive and DATETIME partitions, ENUM,
// DECIMAL and DOUBLE keys, DESC, ties in scan order, OVER (), named
// windows, WHERE, LIMIT and OFFSET; shapes it does not take (other
// functions, two windows, expression keys, ORDER BY) are evaluated in
// memory as before. The scratch file goes with the statement.
func TestRankingWindowsStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(`CREATE TABLE w (id INT PRIMARY KEY, p INT, v INT, s VARCHAR(20) COLLATE utf8mb4_general_ci,
		e ENUM('b', 'a', 'c'), d DECIMAL(30, 2), f DOUBLE, dt DATETIME)`)
	const n = 6000
	for i := 0; i < n; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO w VALUES ")
		for k := i; k < i+500; k++ {
			if k > i {
				sb.WriteString(",")
			}
			p := fmt.Sprint(k % 7)
			if k%13 == 0 {
				p = "NULL"
			}
			v := fmt.Sprint(k % 37)
			if k%11 == 0 {
				v = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %s, %s, '%s', '%s', %d123456789012345.%02d, %d.5e0, '2024-01-%02d 10:00:00')",
				k, p, v, []string{"abc", "ABC", "Abd", "x", "é"}[k%5], []string{"a", "b", "c"}[k%3],
				k%13, k%100, k%7-3, k%9+1)
		}
		exec(sb.String())
	}
	streamable := []string{
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM w",
		"SELECT id, v, RANK() OVER (ORDER BY v DESC), DENSE_RANK() OVER (ORDER BY v DESC) AS dr FROM w",
		"SELECT id, p, ROW_NUMBER() OVER (PARTITION BY p ORDER BY v, id DESC) AS rn FROM w",
		"SELECT *, RANK() OVER (PARTITION BY s ORDER BY e) FROM w",
		"SELECT id, DENSE_RANK() OVER (PARTITION BY p, s ORDER BY d DESC) FROM w",
		"SELECT id, RANK() OVER (PARTITION BY dt ORDER BY f) FROM w",
		"SELECT id, ROW_NUMBER() OVER () FROM w",
		"SELECT id, RANK() OVER (PARTITION BY w.p) FROM w",
		"SELECT id, ROW_NUMBER() OVER x, RANK() OVER x FROM w WINDOW x AS (PARTITION BY p ORDER BY v)",
		"SELECT id, s, ROW_NUMBER() OVER (ORDER BY s) FROM w WHERE id % 3 = 0",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM w LIMIT 100000 OFFSET 7",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM w LIMIT 100 OFFSET 4000",
	}
	inMemory := []string{
		"SELECT id, LAG(v) OVER (ORDER BY v) FROM w",
		"SELECT id, SUM(v) OVER (PARTITION BY p ORDER BY id) FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v), RANK() OVER (ORDER BY s) FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v + 1) FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM w ORDER BY id DESC",
		"SELECT v AS q, id, RANK() OVER (ORDER BY q) FROM w",
	}
	want := map[string]string{}
	large := map[string]bool{}
	for _, q := range append(append([]string(nil), streamable...), inMemory...) {
		rows := materialized(t, db, ctx, q)
		want[q] = strings.Join(rows, ";")
		large[q] = len(rows) > streamFirstRows
	}
	for _, q := range inMemory {
		large[q] = false
	}
	for _, budget := range []int64{32 << 20, 64 << 10, 1} {
		restore := catalog.SetSortSpillBytes(budget)
		before := catalog.SortRunCount()
		for _, q := range append(append([]string(nil), streamable...), inMemory...) {
			rows, got := streamed(t, db, ctx, q, &fakeStreamer{})
			if rows.Streamed() != large[q] {
				t.Errorf("budget %d: %s: streamed %v", budget, q, rows.Streamed())
			}
			if g := strings.Join(got, ";"); g != want[q] {
				t.Errorf("budget %d: %s: %d rows differ from the in-memory ones (streamed %v)", budget, q, len(got), rows.Streamed())
			}
		}
		runs := catalog.SortRunCount() - before
		if budget == 32<<20 && runs != 0 {
			t.Errorf("budget %d: %d runs written", budget, runs)
		}
		if budget < 32<<20 && runs == 0 {
			t.Errorf("budget %d: no run written", budget)
		}
		restore()
		if m, _ := filepath.Glob(path + ".spill-*"); len(m) != 0 {
			t.Fatalf("budget %d: scratch files left: %v", budget, m)
		}
	}
	// With streaming off the large ones are held, and still the same.
	defer catalog.SetWindowStreaming(false)()
	for _, q := range streamable {
		rows, got := streamed(t, db, ctx, q, &fakeStreamer{})
		if rows.Streamed() {
			t.Errorf("streaming off: %s streamed", q)
		}
		if g := strings.Join(got, ";"); g != want[q] {
			t.Errorf("streaming off: %s: rows differ", q)
		}
	}
}
