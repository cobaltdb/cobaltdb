package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// ROW_NUMBER, RANK and DENSE_RANK over one window of plain columns are
// counted while the rows, sorted by their window keys through the
// external sort, go to the client (catalog_window_stream.go). Whatever
// the sort's budget, they give the rows and values the in-memory
// evaluation gives, in its order: partitions with NULLs, several
// partition columns, case-insensitive and DATETIME partitions, ENUM,
// DECIMAL and DOUBLE keys, DESC, ties in scan order, OVER (), named
// windows, WHERE, LIMIT and OFFSET; aggregates, LAG, LEAD, FIRST_VALUE,
// LAST_VALUE, NTH_VALUE, NTILE, PERCENT_RANK and CUME_DIST too; shapes it
// does not take (frames of value functions, offsets past
// maxWindowStreamShift) are evaluated in memory as before. The scratch file goes with the statement.
func TestRankingWindowsStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	// A deadline of its own: the embedded 60 s default stopped a spilling
	// query under the race detector on a two-core CI runner.
	base, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	ctx := WithSession(base, NewSession())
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
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v + 1) FROM w",
		// Aggregates: running up to the last peer, or over the partition.
		"SELECT id, SUM(v) OVER (PARTITION BY p ORDER BY id) FROM w",
		"SELECT id, SUM(d) OVER x, AVG(d) OVER x, COUNT(v) OVER x, MIN(f) OVER x FROM w WINDOW x AS (PARTITION BY p % 3 ORDER BY v)",
		"SELECT id, MIN(s) OVER x, MAX(s) OVER x, COUNT(*) OVER x, AVG(f) OVER x, SUM(f) OVER x FROM w WINDOW x AS (PARTITION BY e)",
		"SELECT id, SUM(v) OVER (), COUNT(*) OVER (), MAX(dt) OVER () FROM w",
		"SELECT id, RANK() OVER (ORDER BY v DESC), SUM(v * 2) OVER (ORDER BY v DESC) AS s2 FROM w LIMIT 50 OFFSET 3000",
		"SELECT id, SUM(d) OVER (PARTITION BY LEFT(s, 2) ORDER BY dt, id) FROM w WHERE id % 5 <> 0",
		"SELECT id, AVG(s) OVER (PARTITION BY p), MAX(dt) OVER (PARTITION BY p) FROM w",
		"SELECT id, COUNT(*) OVER (PARTITION BY p ORDER BY v), DENSE_RANK() OVER (PARTITION BY p ORDER BY v) FROM w",
		// A statement ORDER BY sorts the windowed rows again, ties in the
		// window's order; hidden ORDER BY columns are dropped.
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM w ORDER BY id DESC",
		"SELECT id, RANK() OVER (PARTITION BY p ORDER BY v) AS r FROM w ORDER BY r, p",
		"SELECT id, SUM(v) OVER (PARTITION BY p ORDER BY id) AS t FROM w ORDER BY s",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v DESC, id) FROM w ORDER BY v % 5 DESC, LEFT(s, 1)",
		"SELECT id, DENSE_RANK() OVER (PARTITION BY s ORDER BY e) AS dr FROM w ORDER BY dr DESC LIMIT 100 OFFSET 20",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM w ORDER BY 2 DESC LIMIT 4500",
		"SELECT id, p FROM w ORDER BY ROW_NUMBER() OVER (PARTITION BY p ORDER BY id DESC), id",
		"SELECT id, COUNT(*) OVER (PARTITION BY e) AS c FROM w WHERE id % 3 <> 1 ORDER BY dt DESC, c",
		// LAG and LEAD (defaults evaluated on the row itself, offsets up
		// to maxWindowStreamShift, frames ignored), FIRST_VALUE,
		// LAST_VALUE and NTH_VALUE, alone and with aggregates.
		"SELECT id, LAG(v) OVER (ORDER BY v) FROM w",
		"SELECT id, p, LAG(v, 3, -1) OVER (PARTITION BY p ORDER BY id), LEAD(v, 2, id * 10) OVER (PARTITION BY p ORDER BY id) FROM w",
		"SELECT id, LEAD(s) OVER x, LEAD(v, 0) OVER x, LAG(e, 0) OVER x FROM w WINDOW x AS (PARTITION BY e ORDER BY dt DESC, id)",
		"SELECT id, LEAD(d, 7) OVER x, LAG(d, 5) OVER x, SUM(v) OVER x, RANK() OVER x FROM w WINDOW x AS (PARTITION BY p % 3 ORDER BY v)",
		"SELECT id, FIRST_VALUE(s) OVER x, LAST_VALUE(s) OVER x, NTH_VALUE(id, 3) OVER x FROM w WINDOW x AS (PARTITION BY p ORDER BY v)",
		"SELECT id, LAST_VALUE(id) OVER (PARTITION BY e), NTH_VALUE(dt, 1500) OVER (PARTITION BY e), FIRST_VALUE(f) OVER (PARTITION BY e) FROM w",
		"SELECT id, LEAD(id, 4096) OVER (ORDER BY id), LAG(id, 4096, 0) OVER (ORDER BY id) FROM w",
		"SELECT id, LAG(v) OVER (ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM w",
		"SELECT id, SUM(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) FROM w",
		"SELECT id, SUM(v) OVER x, COUNT(f) OVER (PARTITION BY p, e ORDER BY v, id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), AVG(d) OVER (PARTITION BY p, e ORDER BY v, id ROWS BETWEEN 2 FOLLOWING AND UNBOUNDED FOLLOWING), COUNT(*) OVER x FROM w WINDOW x AS (PARTITION BY p, e ORDER BY v, id ROWS BETWEEN 3 PRECEDING AND UNBOUNDED FOLLOWING)",
		"SELECT id, MIN(s) OVER x, MAX(s) OVER x, FIRST_VALUE(s) OVER (PARTITION BY id DIV 7 ORDER BY id ROWS BETWEEN 3 FOLLOWING AND UNBOUNDED FOLLOWING), LAST_VALUE(dt) OVER x, NTH_VALUE(id, 4) OVER x, MIN(dt) OVER x FROM w WINDOW x AS (PARTITION BY id DIV 7 ORDER BY id ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING)",
		"SELECT id, MIN(s) OVER (PARTITION BY p ORDER BY v ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), MAX(e) OVER (PARTITION BY p ORDER BY v ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING), SUM(d) OVER (PARTITION BY p ORDER BY v ROWS BETWEEN 4096 PRECEDING AND UNBOUNDED FOLLOWING) FROM w",
		"SELECT id, SUM(v) OVER x, LEAD(v) OVER x, NTILE(3) OVER x, SUM(v) OVER (PARTITION BY p ORDER BY id ROWS UNBOUNDED PRECEDING) FROM w WINDOW x AS (PARTITION BY p ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) LIMIT 7 OFFSET 5990",
		"SELECT id, SUM(v) OVER (PARTITION BY e ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), COUNT(*) OVER (PARTITION BY e ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), RANK() OVER (PARTITION BY e ORDER BY v) FROM w",
		"SELECT id, FIRST_VALUE(s) OVER x, LAST_VALUE(s) OVER x, NTH_VALUE(id, 2) OVER x, MIN(f) OVER x, MAX(s) OVER x, AVG(d) OVER x FROM w WINDOW x AS (PARTITION BY id DIV 7 ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
		"SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), LEAD(v) OVER (ORDER BY id), NTILE(4) OVER (ORDER BY id), SUM(v) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM w LIMIT 5 OFFSET 3",
		"SELECT id, SUM(v) OVER (PARTITION BY e ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), FIRST_VALUE(s) OVER (PARTITION BY e ORDER BY v RANGE UNBOUNDED PRECEDING), LAST_VALUE(s) OVER (PARTITION BY e ORDER BY v RANGE UNBOUNDED PRECEDING), COUNT(*) OVER (ORDER BY v RANGE UNBOUNDED PRECEDING) FROM w",
		"SELECT id, SUM(v) OVER (ORDER BY v ROWS UNBOUNDED PRECEDING), COUNT(*) OVER (ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w",
		"SELECT id, SUM(d) OVER (PARTITION BY p ORDER BY dt ROWS UNBOUNDED PRECEDING), AVG(f) OVER (PARTITION BY p ORDER BY dt ROWS UNBOUNDED PRECEDING) FROM w",
		"SELECT id, MIN(s) OVER (PARTITION BY e ORDER BY v ROWS UNBOUNDED PRECEDING), MAX(s) OVER (PARTITION BY e ORDER BY v ROWS UNBOUNDED PRECEDING), SUM(v) OVER (PARTITION BY e ORDER BY v), RANK() OVER (PARTITION BY e ORDER BY v) FROM w",
		"SELECT id, SUM(v) OVER (ORDER BY v ROWS 3 PRECEDING), COUNT(*) OVER (ORDER BY v ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM w",
		"SELECT id, AVG(f) OVER (PARTITION BY p ORDER BY dt ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING), SUM(d) OVER (PARTITION BY p ORDER BY dt ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM w",
		"SELECT id, MIN(s) OVER (PARTITION BY e ORDER BY v ROWS 4 PRECEDING), MAX(s) OVER (PARTITION BY e ORDER BY v ROWS BETWEEN 3 PRECEDING AND 2 PRECEDING), RANK() OVER (PARTITION BY e ORDER BY v) FROM w",
		"SELECT id, FIRST_VALUE(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), LAST_VALUE(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING), NTH_VALUE(v, 2) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM w",
		"SELECT id, FIRST_VALUE(s) OVER (PARTITION BY id DIV 3 ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING), LAST_VALUE(s) OVER (PARTITION BY id DIV 3 ORDER BY id ROWS UNBOUNDED PRECEDING), NTH_VALUE(id, 3) OVER (PARTITION BY id DIV 3 ORDER BY id ROWS UNBOUNDED PRECEDING) FROM w",
		"SELECT id, LAST_VALUE(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN CURRENT ROW AND 4 FOLLOWING), SUM(v) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN 1 PRECEDING AND 4 FOLLOWING), LEAD(v, 2) OVER (PARTITION BY p ORDER BY id) FROM w LIMIT 500 OFFSET 30",
		"SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), COUNT(*) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING) FROM w",
		"SELECT id, AVG(f) OVER (PARTITION BY p ORDER BY dt ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING), MAX(d) OVER (PARTITION BY p ORDER BY dt ROWS BETWEEN 2 FOLLOWING AND 5 FOLLOWING), SUM(d) OVER (PARTITION BY p ORDER BY dt ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) FROM w",
		"SELECT id, MIN(s) OVER (PARTITION BY e ORDER BY v ROWS BETWEEN 1 PRECEDING AND 4 FOLLOWING), LEAD(v, 2) OVER (PARTITION BY e ORDER BY v), LAG(v) OVER (PARTITION BY e ORDER BY v), RANK() OVER (PARTITION BY e ORDER BY v) FROM w",
		"SELECT id, SUM(v) OVER (PARTITION BY id DIV 3 ORDER BY id ROWS BETWEEN 1 PRECEDING AND 5 FOLLOWING), COUNT(v) OVER (PARTITION BY id DIV 3 ORDER BY id ROWS BETWEEN 4 FOLLOWING AND 6 FOLLOWING) FROM w",
		"SELECT id, SUM(v) OVER (PARTITION BY p % 7 ORDER BY id ROWS BETWEEN 6 FOLLOWING AND 9 FOLLOWING) FROM w LIMIT 50 OFFSET 100",
		"SELECT id, LEAD(v, 3) OVER (ORDER BY v DESC) FROM w LIMIT 50 OFFSET 2000",
		"SELECT id, LAG(id) OVER (PARTITION BY p ORDER BY v) AS l FROM w ORDER BY l DESC, id",
		"SELECT id, LAST_VALUE(v) OVER (PARTITION BY p ORDER BY v DESC), NTH_VALUE(v, 40) OVER (PARTITION BY p ORDER BY v DESC) FROM w",
		"SELECT id, LEAD(v + 1, 1, NULL) OVER (PARTITION BY s), LAST_VALUE(v) OVER (PARTITION BY s) FROM w WHERE id % 4 = 1",
		// NTILE, PERCENT_RANK and CUME_DIST: the partition is held.
		"SELECT id, NTILE(4) OVER (ORDER BY id) FROM w",
		"SELECT id, p, NTILE(7) OVER x, PERCENT_RANK() OVER x, CUME_DIST() OVER x FROM w WINDOW x AS (PARTITION BY p ORDER BY v)",
		"SELECT id, NTILE(5000) OVER (PARTITION BY e ORDER BY dt), CUME_DIST() OVER (PARTITION BY e ORDER BY dt) FROM w",
		"SELECT id, PERCENT_RANK() OVER (), CUME_DIST() OVER (), NTILE(3) OVER () FROM w",
		"SELECT id, SUM(v) OVER x, CUME_DIST() OVER x, LEAD(v, 2) OVER x, NTILE(10) OVER x FROM w WINDOW x AS (PARTITION BY p % 3 ORDER BY v DESC)",
		"SELECT id, PERCENT_RANK() OVER (PARTITION BY s ORDER BY d) FROM w LIMIT 20 OFFSET 3000",
		"SELECT id, CUME_DIST() OVER (PARTITION BY p ORDER BY v) AS c FROM w ORDER BY c DESC, id",
		// Several windows: one sort per run of functions over the same
		// window, each stably over the previous order.
		"SELECT id, NTILE(4) OVER (ORDER BY id), RANK() OVER (ORDER BY v) FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v), RANK() OVER (ORDER BY s) FROM w",
		"SELECT id, SUM(v) OVER (PARTITION BY p), SUM(v) OVER (PARTITION BY s) FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY p), ROW_NUMBER() OVER (ORDER BY e), ROW_NUMBER() OVER (ORDER BY p) FROM w",
		"SELECT id, RANK() OVER (PARTITION BY p ORDER BY v), LAG(v) OVER (PARTITION BY e ORDER BY dt, id), LEAD(id, 2, 0) OVER (PARTITION BY e ORDER BY dt, id) FROM w",
		"SELECT id, SUM(d) OVER (PARTITION BY p), CUME_DIST() OVER (PARTITION BY s ORDER BY v), LAST_VALUE(v) OVER (PARTITION BY s ORDER BY v) FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY v DESC), ROW_NUMBER() OVER () FROM w",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY s), SUM(v) OVER (ORDER BY id) AS t FROM w ORDER BY t DESC, id LIMIT 300 OFFSET 40",
		"SELECT id, RANK() OVER (ORDER BY v), DENSE_RANK() OVER (ORDER BY e) FROM w WHERE id % 3 = 1 LIMIT 100 OFFSET 2500",
	}
	inMemory := []string{
		"SELECT id, LEAD(v, 5000) OVER (ORDER BY id) FROM w",
		"SELECT id, SUM(f) OVER (PARTITION BY p ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM w",
		"SELECT id, SUM(v) OVER (ORDER BY id ROWS 5000 PRECEDING) FROM w",
		"SELECT id, SUM(v) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM w",
		"SELECT id, SUM(v) OVER (PARTITION BY RAND() > 2) FROM w",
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
		groupsBefore := catalog.WindowGroupSpillCount()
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
		// Peer groups past the budget go to a scratch file.
		groups := catalog.WindowGroupSpillCount() - groupsBefore
		if budget == 32<<20 && groups != 0 {
			t.Errorf("budget %d: %d peer groups spilled", budget, groups)
		}
		if budget == 1 && groups == 0 {
			t.Errorf("budget %d: no peer group spilled", budget)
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
