package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestDerivedUnionStreams compares derived UNIONs read a batch at a time
// (catalog_union_spill.go: left rows and row keys held in memory, or in
// scratch files past the budget) with the held result.
func TestDerivedUnionStreams(t *testing.T) {
	path := filepath.Join(t.TempDir(), "u.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	if _, err := db.Exec(ctx, "CREATE TABLE d (id INT PRIMARY KEY, a INT, b VARCHAR(10) COLLATE utf8mb4_general_ci, x DECIMAL(8,2), n INT, f FLOAT)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5000; i += 1000 {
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
			fmt.Fprintf(&sb, "(%d, %d, '%s', %d.%02d, %s, %d.25)", j, j%17, b, j%500, j%100, n, j%9)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	// streams: the query reads the UNION a batch at a time.
	queries := []struct {
		q       string
		streams bool
	}{
		{"SELECT COUNT(*) FROM (SELECT * FROM d UNION SELECT * FROM d) u", true},
		{"SELECT * FROM (SELECT a, b FROM d UNION SELECT a, b FROM d WHERE id % 2 = 0) u", true},
		{"SELECT * FROM (SELECT b FROM d UNION SELECT LOWER(b) FROM d) u", true},
		{"SELECT COUNT(*), COUNT(a) FROM (SELECT id, a FROM d UNION ALL SELECT a, id FROM d) u", true},
		{"SELECT * FROM (SELECT id, b FROM d UNION SELECT b, id FROM d WHERE id < 300) u", true},
		{"SELECT * FROM (SELECT id, b FROM d WHERE id > 4900 UNION ALL SELECT b, x FROM d WHERE id < 50) u", true},
		{"SELECT * FROM (SELECT x FROM d UNION SELECT b FROM d) u", true},
		{"SELECT * FROM ((SELECT b FROM d WHERE id < 10 UNION ALL SELECT TRUE FROM d) UNION SELECT id FROM d) u", true},
		{"SELECT COUNT(*) FROM (SELECT a FROM d UNION ALL SELECT a FROM d UNION SELECT id FROM d) u", true},
		{"SELECT * FROM (SELECT a FROM d UNION SELECT id FROM d UNION ALL SELECT n FROM d) u", true},
		{"SELECT * FROM (SELECT id FROM d UNION SELECT id + 3000 FROM d) u LIMIT 10 OFFSET 5990", true},
		{"SELECT * FROM (SELECT n, b FROM d UNION SELECT NULL, b FROM d) u", true},
		{"SELECT * FROM (SELECT NULL AS z, b FROM d UNION SELECT id, b FROM d) u", true},
		{"SELECT COUNT(*) FROM (SELECT id FROM d WHERE id < 0 UNION SELECT a FROM d) u", true},
		{"SELECT COUNT(*) FROM (SELECT id FROM d UNION SELECT a FROM d WHERE id < 0) u", true},
		{"SELECT u.b FROM (SELECT b FROM d UNION SELECT 'zz' FROM d) u WHERE u.b > 'b3'", true},
		{"SELECT * FROM (SELECT id FROM d WHERE id < 0 UNION SELECT a FROM d WHERE a < 0) u", true},
		{"SELECT * FROM (SELECT id FROM d UNION SELECT a FROM d ORDER BY 1 DESC LIMIT 5) u", false},
		{"SELECT * FROM (SELECT id FROM d UNION SELECT a FROM d LIMIT 7) u", false},
		{"SELECT DISTINCT * FROM (SELECT id, b FROM d UNION SELECT b, id FROM d WHERE id < 300) u", false},
		{"SELECT DISTINCT * FROM (SELECT b, x FROM d UNION SELECT id, b FROM d WHERE id < 300) u", false},
		{"SELECT * FROM (SELECT a FROM d INTERSECT SELECT n FROM d) u", false},
		{"SELECT a, COUNT(*) FROM (SELECT a FROM d UNION ALL SELECT n FROM d) u GROUP BY a", true},
		{"SELECT a, COUNT(*) FROM (SELECT a FROM d UNION ALL SELECT n FROM d) u GROUP BY a HAVING COUNT(*) > 1", false},
	}
	show := func(cols []string, rows [][]interface{}) string {
		var sb strings.Builder
		sb.WriteString(strings.Join(cols, ","))
		for _, r := range rows {
			sb.WriteString("\n")
			for _, v := range r {
				// Scanned text is a StringBox or a string, by path.
				fmt.Fprintf(&sb, "%s:%v|", strings.Replace(fmt.Sprintf("%T", v), "catalog.StringBox", "string", 1), v)
			}
		}
		return sb.String()
	}
	run := func(q string) (string, error) {
		rows, err := db.Query(ctx, q)
		if err != nil {
			return "", err
		}
		defer rows.Close()
		return show(rows.Columns(), rows.rows), nil
	}
	for _, budget := range []int64{32 << 20, 1, 3000} {
		restoreBudget := catalog.SetUnionSpillBytes(budget)
		for _, c := range queries {
			restore := catalog.SetUnionStreaming(false)
			want, werr := run(c.q)
			restore()
			spills := catalog.UnionSpillCount()
			got, gerr := run(c.q)
			if fmt.Sprint(gerr) != fmt.Sprint(werr) {
				t.Errorf("budget %d: %s: error %v, want %v", budget, c.q, gerr, werr)
				continue
			}
			if got != want {
				gl, wl := strings.Split(got, "\n"), strings.Split(want, "\n")
				t.Errorf("budget %d: %s: %d lines differ from the held %d", budget, c.q, len(gl), len(wl))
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
				t.Errorf("%s: %d scratch files under the default budget", c.q, n)
			case budget == 1 && c.streams && !strings.Contains(c.q, "< 0") && n == 0:
				t.Errorf("%s: no scratch file with a 1 byte budget", c.q)
			case !c.streams && n != 0:
				t.Errorf("%s: held, yet %d scratch files", c.q, n)
			}
		}
		restoreBudget()
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM (SELECT id, a FROM d UNION SELECT id FROM d) u",
		"SELECT COUNT(*) FROM (SELECT id FROM d UNION ALL SELECT id, a FROM d) u",
		"SELECT COUNT(*) FROM (SELECT CAST(CONCAT('x', id) AS JSON) FROM d UNION SELECT b FROM d) u",
		"SELECT COUNT(*) FROM (SELECT b FROM d UNION SELECT CAST(CONCAT('x', id) AS JSON) FROM d) u",
	} {
		restore := catalog.SetUnionStreaming(false)
		_, werr := run(q)
		restore()
		_, gerr := run(q)
		if werr == nil || fmt.Sprint(gerr) != fmt.Sprint(werr) {
			t.Errorf("%s: error %v, want %v", q, gerr, werr)
		}
	}
	if left, _ := filepath.Glob(path + ".spill-*"); len(left) > 0 {
		t.Errorf("scratch files left: %v", left)
	}
}
