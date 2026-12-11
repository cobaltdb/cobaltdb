package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A streamed GROUP BY writes the groups it holds past its budget as runs
// to a scratch file and merges them at the end (catalog_group_spill.go).
// Whatever the budget and merge fan, it returns the rows, value types and
// order of the full pass: groups across runs (COUNT, SUM/AVG of
// integers, BIGINTs past BIGINT and DECIMALs past a float64's digits,
// MIN/MAX of case-insensitive text with ties, GROUP_CONCAT cut at
// group_concat_max_len), first rows of case-insensitive groups, groups in
// first-appearance order or sorted by an index's key, HAVING, ORDER
// BY/LIMIT/OFFSET with ties (ENUM and case-insensitive keys; pages kept
// as the top rows, or too large for that), ROLLUP, an aggregate
// without GROUP BY and DISTINCT aggregates (their values spilled and
// counted once across runs), grouped joins and ORDER BY expressions.
// Aggregates whose state does not merge exactly (DOUBLE sums,
// expressions) keep their groups in memory, as do
// shapes that do not stream (window items) or have no groups. The scratch file
// goes with the statement.
func TestGroupBySpillsToScratch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "g.db")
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
	exec(`CREATE TABLE g (id INT PRIMARY KEY, a INT, b VARCHAR(12) COLLATE utf8mb4_general_ci,
		d DECIMAL(14, 2), big BIGINT, f DOUBLE, e ENUM('z', 'y', 'x'), dd DECIMAL(20, 2), KEY ka (a))`)
	const n = 20000 // three scan batches
	for i := 0; i < n; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO g VALUES ")
		for k := i; k < i+1000; k++ {
			if k > i {
				sb.WriteString(",")
			}
			a := fmt.Sprint(k % 997)
			if k%101 == 0 {
				a = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %s, '%s%d', %d.%02d, %d, %d.1e0, '%s', 4%012d.%02d)",
				k, a, []string{"Ab", "aB", "ab"}[k%3], k%700, k%500, k%100,
				4000000000000000000+int64(k), k%50, []string{"z", "y", "x"}[k%3], k%1000, k%100)
		}
		exec(sb.String())
	}
	exec("SET SESSION group_concat_max_len = 60")
	spillable := []string{
		"SELECT a, COUNT(*), SUM(d), AVG(d), MIN(b), MAX(b), SUM(big) FROM g GROUP BY a",
		"SELECT b, COUNT(a), MIN(d), MAX(id), GROUP_CONCAT(id), AVG(a) FROM g GROUP BY b",
		"SELECT id DIV 3 AS q, COUNT(*), SUM(id) FROM g GROUP BY q HAVING COUNT(*) > 2 OR SUM(id) % 5 = 0",
		"SELECT b, e, COUNT(*) FROM g WHERE id % 4 <> 1 GROUP BY b, e ORDER BY 3 DESC, 1 LIMIT 50",
		"SELECT COUNT(*), SUM(d), MIN(e), MAX(b) FROM g",
		"SELECT a % 50 AS m, GROUP_CONCAT(b SEPARATOR '|'), COUNT(*) FROM g GROUP BY m",
		"SELECT e, MIN(DISTINCT b), SUM(big), COUNT(*), AVG(big) FROM g GROUP BY e",
		"SELECT a % 3, COUNT(*), SUM(d) FROM g GROUP BY a % 3 WITH ROLLUP",
		"SELECT a % 50, MIN(b), MAX(b), b FROM g GROUP BY a % 50",
		"SELECT a, COUNT(*), SUM(d) FROM g GROUP BY a ORDER BY 2 DESC LIMIT 7 OFFSET 3",
		"SELECT e, b, COUNT(*) FROM g GROUP BY e, b ORDER BY e, b DESC LIMIT 25",
		"SELECT id DIV 3 AS q, MAX(a) AS m FROM g GROUP BY q ORDER BY m, q DESC LIMIT 3000",
		"SELECT id DIV 3 AS q, COUNT(*) FROM g GROUP BY q ORDER BY 2 LIMIT 70000",
		"SELECT b, COUNT(*) FROM g GROUP BY b LIMIT 5 OFFSET 2",
		"SELECT a, MIN(b) FROM g GROUP BY a LIMIT 10",
		// One row per group and scan batch: the sums pass BIGINT and a
		// float64's digits only once the runs are merged.
		"SELECT id % 9000, SUM(big), SUM(dd), AVG(dd), COUNT(*) FROM g GROUP BY id % 9000",
		// Aggregates inside expressions get accumulators of their own.
		"SELECT a, SUM(d) / COUNT(*), MAX(id) - MIN(id), CONCAT(MIN(b), '-', COUNT(*)) FROM g GROUP BY a",
		"SELECT a % 50 AS m, LENGTH(GROUP_CONCAT(b)), SUM(big) - SUM(big) FROM g GROUP BY m",
		"SELECT b, ROUND(AVG(d), 1) AS r FROM g GROUP BY b ORDER BY r DESC, b LIMIT 9",
		// DISTINCT values go to runs of their own
		// (catalog_group_distinct_spill.go): groups and values met in
		// several runs, one group of them all, values of several
		// columns, case-insensitive text, DECIMAL and BIGINT sums.
		"SELECT a, COUNT(DISTINCT b) FROM g GROUP BY a",
		"SELECT b, AVG(DISTINCT a) FROM g GROUP BY b",
		"SELECT a % 7 AS m, COUNT(DISTINCT b), SUM(DISTINCT d), AVG(DISTINCT dd), COUNT(DISTINCT a, e), SUM(DISTINCT big), COUNT(*) FROM g GROUP BY m",
		"SELECT COUNT(DISTINCT b), COUNT(DISTINCT id), SUM(DISTINCT a), AVG(DISTINCT d) FROM g",
		"SELECT e, COUNT(DISTINCT id % 5000) + COUNT(*), MIN(DISTINCT b) FROM g WHERE a IS NOT NULL GROUP BY e HAVING COUNT(DISTINCT b) > 2 ORDER BY 2 DESC LIMIT 2",
		"SELECT id DIV 4 AS q, COUNT(DISTINCT a), SUM(DISTINCT d) FROM g GROUP BY q ORDER BY 2 DESC, 3 LIMIT 11",
		// Grouped joins (catalog_join_group_stream.go): first rows keep
		// the joined columns read, HAVING of columns left out, pages,
		// windows over the groups, groups sorted by key (sort-based
		// aggregates), no rows at all.
		"SELECT x.a, COUNT(*), SUM(y.d), AVG(y.big), MIN(y.b), MAX(x.b) FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.a",
		"SELECT y.b, x.e, COUNT(*) FROM g x JOIN g y ON y.id = x.id + 7 GROUP BY y.b, x.e HAVING COUNT(*) > 3 ORDER BY 3 DESC, 1, 2 LIMIT 40",
		"SELECT x.id DIV 3 AS q, COUNT(*), SUM(y.id), MIN(y.b), y.e FROM g x LEFT JOIN g y ON y.id = x.a GROUP BY q ORDER BY q DESC LIMIT 20 OFFSET 5",
		"SELECT x.a % 40, COUNT(DISTINCT y.b), GROUP_CONCAT(y.id) FROM g x JOIN g y ON y.id = x.id + 2 GROUP BY x.a % 40",
		"SELECT x.a, SUM(y.big) FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.a HAVING MAX(y.b) > 'aB5' AND x.a % 2 = 0",
		"SELECT x.a, COUNT(*), x.a * 0 + ROW_NUMBER() OVER (ORDER BY x.a DESC) AS r FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.a ORDER BY r LIMIT 15",
		"SELECT x.id % 9000, y.b, SUM(y.dd), COUNT(*) FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.id % 9000 ORDER BY 3 DESC, 1 LIMIT 30",
		"SELECT COUNT(*), SUM(y.d), MAX(x.b) FROM g x JOIN g y ON y.id = x.id + 1 WHERE x.id < 0",
		// Grouped ORDER BY expressions (hidden items) read first rows.
		"SELECT x.id % 9000, SUM(y.dd) FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.id % 9000 ORDER BY 2 DESC, 1 LIMIT 3",
		"SELECT id % 9000, SUM(dd), COUNT(*) FROM g GROUP BY id % 9000 ORDER BY 1 DESC LIMIT 40",
		"SELECT a, COUNT(*) FROM g GROUP BY a ORDER BY CONCAT(MIN(b), a) DESC, a % 7, LENGTH(MAX(b)) LIMIT 30",
		// Groups MySQL reads backward through the index on a
		// (groupsReadBackward), folded forward: the first row is each
		// group's last, a later case-insensitive MIN/MAX tie wins, in
		// memory and across runs (groupFolder.backward).
		"SELECT a, COUNT(*), MIN(b), MAX(b), b, id, SUM(d), MAX(id), AVG(dd) FROM g GROUP BY a ORDER BY a DESC",
		"SELECT a AS x, MIN(b), COUNT(DISTINCT b), e FROM g WHERE e <> 'x' GROUP BY a ORDER BY x DESC LIMIT 40",
		"SELECT a, MAX(DISTINCT b), SUM(big) FROM g WHERE a > 100 GROUP BY a HAVING b > 'aB2' ORDER BY 1 DESC LIMIT 25 OFFSET 3",
		// Three rows per group, the third alone in the second scan batch;
		// LEFT(b, 2) is 'Ab', 'aB' or 'ab', all equal.
		"SELECT a, b, id, MIN(LEFT(b, 2)), MAX(LEFT(b, 2)), COUNT(*) FROM g WHERE big % 7000 < 997 GROUP BY a ORDER BY a DESC LIMIT 50",
		// GROUP_CONCAT with ORDER BY or DISTINCT spills its held
		// columns: ties kept in row order across runs, values cut at
		// group_concat_max_len, other DISTINCT aggregates beside it,
		// groups read backward (held rows reversed), groups met once.
		"SELECT a, GROUP_CONCAT(DISTINCT b) FROM g GROUP BY a",
		"SELECT a % 40 AS m, GROUP_CONCAT(b ORDER BY e SEPARATOR ''), COUNT(DISTINCT b), SUM(DISTINCT d), GROUP_CONCAT(id) FROM g GROUP BY m",
		"SELECT e, GROUP_CONCAT(DISTINCT b ORDER BY b DESC), GROUP_CONCAT(DISTINCT a % 9 ORDER BY id DESC) FROM g GROUP BY e",
		"SELECT a, GROUP_CONCAT(b ORDER BY e), GROUP_CONCAT(DISTINCT b), b, MIN(b) FROM g GROUP BY a ORDER BY a DESC LIMIT 30",
		"SELECT id, GROUP_CONCAT(DISTINCT b ORDER BY d), COUNT(*) FROM g GROUP BY id ORDER BY 2 DESC, 1 LIMIT 20",
		// Held inside expressions, cut before they are measured.
		"SELECT a % 50 AS m, MD5(GROUP_CONCAT(DISTINCT b ORDER BY b)), LENGTH(GROUP_CONCAT(id ORDER BY e DESC, id)), CHAR_LENGTH(GROUP_CONCAT(DISTINCT e)) FROM g GROUP BY m",
		"SELECT a, CONCAT(MIN(b), '/', GROUP_CONCAT(DISTINCT LEFT(b, 1) ORDER BY id)) FROM g GROUP BY a ORDER BY a DESC LIMIT 30",
	}
	inMemory := []string{
		"SELECT a, SUM(f) FROM g GROUP BY a",
		"SELECT b, SUM(d + 1) FROM g GROUP BY b",
		"SELECT a, SUM(DISTINCT f), COUNT(DISTINCT b) FROM g GROUP BY a",
		"SELECT x.a, SUM(y.f) FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.a",
		// Window items do not stream; no groups at all.
		"SELECT x.a, COUNT(*), RANK() OVER (ORDER BY COUNT(*) DESC, x.a) AS r FROM g x JOIN g y ON y.id = x.id + 1 GROUP BY x.a ORDER BY r LIMIT 15",
		"SELECT x.a, COUNT(*) FROM g x JOIN g y ON y.id = x.id + 1 WHERE x.id < 0 GROUP BY x.a",
		// Read backward: an order-dependent aggregate keeps the full pass.
		"SELECT a, GROUP_CONCAT(id) FROM g GROUP BY a ORDER BY a DESC LIMIT 30",
		"SELECT a, SUM(f) FROM g GROUP BY a ORDER BY a DESC LIMIT 30",
	}
	typed := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var sb strings.Builder
		for _, r := range rows.rows {
			for _, v := range r {
				fmt.Fprintf(&sb, "%T:%v,", v, v)
			}
			sb.WriteString(";")
		}
		return sb.String()
	}
	held := catalog.HeldGroupValues()
	typed("SELECT a, GROUP_CONCAT(b ORDER BY e), GROUP_CONCAT(DISTINCT b), b, MIN(b) FROM g GROUP BY a ORDER BY a DESC LIMIT 30")
	if catalog.HeldGroupValues() == held {
		t.Error("groups read backward with a held GROUP_CONCAT did not stream")
	}
	held = catalog.HeldGroupValues()
	typed("SELECT a % 50 AS m, MD5(GROUP_CONCAT(DISTINCT b ORDER BY b)) FROM g GROUP BY m")
	if catalog.HeldGroupValues() == held {
		t.Error("a held GROUP_CONCAT inside an expression did not stream")
	}
	all := append(append([]string(nil), spillable...), inMemory...)
	want := map[string]string{}
	restoreStreaming := catalog.SetGroupStreaming(false)
	for _, q := range all {
		want[q] = typed(q)
	}
	restoreStreaming()
	for _, c := range []struct {
		budget int64
		fan    int
	}{{32 << 20, 64}, {400 << 10, 64}, {1, 64}, {1, 2}} {
		restoreBudget := catalog.SetGroupSpillBytes(c.budget)
		restoreFan := catalog.SetGroupMergeFan(c.fan)
		for _, q := range all {
			before := catalog.GroupSpillRunCount()
			if got := typed(q); got != want[q] {
				t.Errorf("budget %d fan %d: %s: rows differ from the full pass\n got %.300s\nwant %.300s", c.budget, c.fan, q, got, want[q])
			}
			runs := catalog.GroupSpillRunCount() - before
			switch {
			case c.budget == 32<<20 && runs != 0:
				t.Errorf("budget %d: %s: %d runs written", c.budget, q, runs)
			case c.budget == 1 && runs == 0 && !listHas(inMemory, q) && (strings.Contains(q, "GROUP BY") || strings.Contains(q, "DISTINCT")):
				t.Errorf("budget %d: %s: no run written", c.budget, q)
			case listHas(inMemory, q) && runs != 0:
				t.Errorf("%s: %d runs written for groups that do not merge", q, runs)
			}
		}
		restoreFan()
		restoreBudget()
		if m, _ := filepath.Glob(path + ".spill-*"); len(m) != 0 {
			t.Fatalf("budget %d: scratch files left: %v", c.budget, m)
		}
	}
}

func listHas(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
