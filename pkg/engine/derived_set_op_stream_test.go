package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestDerivedSetOpsStream compares derived INTERSECT and EXCEPT [ALL]
// computed from the right side's keys (catalog_set_op_stream.go: left
// rows and keys in memory, or in scratch files past the budget) with the
// held pass over both sides' rows.
func TestDerivedSetOpsStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	if _, err := db.Exec(ctx, "CREATE TABLE d (id INT PRIMARY KEY, a INT, b VARCHAR(10) COLLATE utf8mb4_general_ci, x DECIMAL(8,2), n INT)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4000; i += 1000 {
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
	queries := []string{
		"SELECT COUNT(*) FROM (SELECT a FROM d INTERSECT SELECT id FROM d) u",
		"SELECT * FROM (SELECT a FROM d INTERSECT SELECT n FROM d) u",
		"SELECT * FROM (SELECT a FROM d INTERSECT ALL SELECT n FROM d) u",
		"SELECT * FROM (SELECT n FROM d EXCEPT SELECT a FROM d WHERE a > 5) u",
		"SELECT * FROM (SELECT n FROM d EXCEPT ALL SELECT a FROM d WHERE a > 5) u",
		"SELECT * FROM (SELECT a, n FROM d EXCEPT ALL SELECT n, a FROM d) u",
		"SELECT * FROM (SELECT b FROM d INTERSECT SELECT LOWER(b) FROM d WHERE id % 2 = 0) u",
		"SELECT * FROM (SELECT b FROM d EXCEPT SELECT LOWER(b) FROM d WHERE id % 40 < 20) u",
		"SELECT * FROM (SELECT b FROM d INTERSECT ALL SELECT UPPER(b) FROM d WHERE id < 300) u",
		"SELECT * FROM (SELECT x FROM d INTERSECT SELECT CONCAT(a, '.00') FROM d) u",
		"SELECT * FROM (SELECT b FROM d WHERE id < 50 EXCEPT SELECT x FROM d) u",
		"SELECT * FROM (SELECT CONCAT(a) FROM d INTERSECT SELECT n FROM d) u",
		"SELECT * FROM (SELECT a FROM d INTERSECT SELECT CONCAT(n) FROM d) u",
		"SELECT * FROM (SELECT a FROM d UNION SELECT id FROM d WHERE id < 30 INTERSECT SELECT n FROM d) u",
		"SELECT * FROM (SELECT a FROM d EXCEPT SELECT n FROM d UNION ALL SELECT id FROM d WHERE id < 5) u",
		"SELECT * FROM (SELECT a FROM d INTERSECT SELECT n FROM d EXCEPT SELECT 3) u",
		"SELECT * FROM (SELECT a FROM d INTERSECT (SELECT n FROM d EXCEPT SELECT 3)) u",
		"SELECT * FROM (SELECT a FROM d INTERSECT SELECT n FROM d ORDER BY 1 DESC LIMIT 4) u",
		"SELECT * FROM (SELECT a FROM d EXCEPT ALL SELECT n FROM d LIMIT 7 OFFSET 2) u",
		"SELECT DISTINCT * FROM (SELECT a, b FROM d INTERSECT ALL SELECT n, b FROM d) u",
		"SELECT a, COUNT(*) FROM (SELECT a FROM d INTERSECT ALL SELECT n FROM d) u GROUP BY a",
		"SELECT * FROM (SELECT a FROM d INTERSECT SELECT n FROM d) u ORDER BY a DESC",
		"SELECT * FROM (SELECT n, b FROM d INTERSECT SELECT NULL, b FROM d) u",
		"SELECT * FROM (SELECT NULL AS z FROM d EXCEPT SELECT a FROM d) u",
		"SELECT COUNT(*) FROM (SELECT id FROM d WHERE id < 0 INTERSECT SELECT a FROM d) u",
		"SELECT COUNT(*) FROM (SELECT id FROM d EXCEPT SELECT a FROM d WHERE id < 0) u",
		"SELECT * FROM (SELECT a FROM d WHERE id < 0 EXCEPT SELECT a FROM d WHERE id < 0) u",
		"WITH c AS (SELECT a FROM d INTERSECT ALL SELECT n FROM d) SELECT COUNT(*), SUM(a) FROM c",
		"SELECT id FROM d WHERE a IN (SELECT * FROM (SELECT a FROM d EXCEPT SELECT n FROM d) u) LIMIT 5",
	}
	show := func(cols []string, rows [][]interface{}) string {
		var sb strings.Builder
		sb.WriteString(strings.Join(cols, ","))
		for _, r := range rows {
			sb.WriteString("\n")
			for _, v := range r {
				fmt.Fprintf(&sb, "%s:%v|", strings.Replace(fmt.Sprintf("%T", v), "catalog.StringBox", "string", 1), v)
			}
		}
		return sb.String()
	}
	run := func(q string) (string, int, error) {
		rows, err := db.Query(ctx, q)
		if err != nil {
			return "", 0, err
		}
		defer rows.Close()
		return show(rows.Columns(), rows.rows), len(rows.rows), nil
	}
	for _, budget := range []int64{32 << 20, 1, 3000} {
		restoreBudget := catalog.SetUnionSpillBytes(budget)
		for _, q := range queries {
			restore := catalog.SetUnionStreaming(false)
			want, wn, werr := run(q)
			restore()
			spills := catalog.UnionSpillCount()
			got, _, gerr := run(q)
			if fmt.Sprint(gerr) != fmt.Sprint(werr) {
				t.Errorf("budget %d: %s: error %v, want %v", budget, q, gerr, werr)
				continue
			}
			if budget > 1<<20 && wn == 0 && !strings.Contains(q, "< 0") {
				t.Errorf("%s: no rows; the case tests nothing", q)
			}
			if got != want {
				gl, wl := strings.Split(got, "\n"), strings.Split(want, "\n")
				t.Errorf("budget %d: %s: %d lines differ from the held %d", budget, q, len(gl), len(wl))
				for i := range gl {
					if i >= len(wl) || gl[i] != wl[i] {
						t.Errorf("first difference at %d: %s, want %s", i, gl[i], wl[min(i, len(wl)-1)])
						break
					}
				}
			}
			n := catalog.UnionSpillCount() - spills
			switch {
			case budget > 1<<20 && n != 0:
				t.Errorf("%s: %d scratch files under the default budget", q, n)
			case budget == 1 && !strings.Contains(q, "< 0") && n == 0:
				t.Errorf("%s: no scratch file with a 1 byte budget", q)
			}
		}
		restoreBudget()
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM (SELECT id, a FROM d INTERSECT SELECT id FROM d) u",
		"SELECT COUNT(*) FROM (SELECT id FROM d EXCEPT ALL SELECT id, a FROM d) u",
		"SELECT COUNT(*) FROM (SELECT CAST(CONCAT('x', id) AS JSON) FROM d INTERSECT SELECT b FROM d) u",
		"SELECT COUNT(*) FROM (SELECT b FROM d EXCEPT SELECT CAST(CONCAT('x', id) AS JSON) FROM d) u",
	} {
		restore := catalog.SetUnionStreaming(false)
		_, _, werr := run(q)
		restore()
		_, _, gerr := run(q)
		if werr == nil || fmt.Sprint(gerr) != fmt.Sprint(werr) {
			t.Errorf("%s: error %v, want %v", q, gerr, werr)
		}
	}
	if left, _ := filepath.Glob(path + ".spill-*"); len(left) > 0 {
		t.Errorf("scratch files left: %v", left)
	}
}
