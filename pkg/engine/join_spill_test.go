package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestJoinSpillMatchesHeldJoin compares joins whose joined table went to a
// scratch file (catalog_join_spill.go: joined in parts, merged in left row
// order) with the same joins holding the table in memory.
func TestJoinSpillMatchesHeldJoin(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "j.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, q := range []string{
		"CREATE TABLE m (id INT PRIMARY KEY, k INT, g INT, s VARCHAR(10) COLLATE utf8mb4_general_ci)",
		"CREATE TABLE r (id INT PRIMARY KEY, k INT, v DECIMAL(8,2), s VARCHAR(10) COLLATE utf8mb4_general_ci, n INT)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	insert := func(table string, rows int, row func(i int) string) {
		for i := 0; i < rows; i += 500 {
			var sb strings.Builder
			fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", table)
			for j := i; j < min(i+500, rows); j++ {
				if j > i {
					sb.WriteString(",")
				}
				sb.WriteString(row(j))
			}
			if _, err := db.Exec(ctx, sb.String()); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert("m", 2000, func(i int) string {
		s := fmt.Sprintf("s%d", i%70)
		if i%3 == 0 {
			s = strings.ToUpper(s)
		}
		return fmt.Sprintf("(%d, %d, %d, '%s')", i, i%400, i%7, s)
	})
	// Over joinSpillMinPart rows: the spilled table is joined in parts.
	insert("r", 10000, func(i int) string {
		n := "NULL"
		if i%5 != 0 {
			n = fmt.Sprint(i % 11)
		}
		// k covers 0..299 only: m rows with k >= 300 join nothing.
		return fmt.Sprintf("(%d, %d, %d.%02d, 's%d', %s)", i, i%300, i%900, i%100, i%90, n)
	})

	queries := []string{
		"SELECT m.id, r.id, r.v FROM m JOIN r ON r.k = m.k",
		"SELECT m.id, r.id FROM m LEFT JOIN r ON r.k = m.k",
		"SELECT m.id, r.id FROM m LEFT JOIN r ON r.k = m.k WHERE r.id IS NULL",
		"SELECT m.id, r.id FROM m LEFT JOIN r ON r.k = m.k AND r.n = 3",
		"SELECT m.id, r.id FROM m, r WHERE r.k = m.k AND m.id < 300",
		"SELECT m.id, r.id FROM m JOIN r ON r.k = m.k + 1 WHERE m.g = 2",
		"SELECT m.id, r.id FROM m JOIN r ON r.k * 2 = m.k * 2 WHERE m.g = 3",
		"SELECT m.id, r.id FROM m JOIN r ON r.k < m.k AND r.n = 7 WHERE m.id < 40",
		"SELECT m.id, r.id FROM m CROSS JOIN r WHERE m.id < 3",
		"SELECT m.id, r.id FROM m JOIN r ON r.s = m.s WHERE m.id < 500",
		"SELECT m.id, r.id FROM m LEFT JOIN r USING (k) WHERE m.g = 1",
		"SELECT m.g, COUNT(*), SUM(r.v), MIN(r.id) FROM m JOIN r ON r.k = m.k GROUP BY m.g",
		"SELECT m.g, COUNT(r.id) FROM m LEFT JOIN r ON r.k = m.k GROUP BY m.g",
		"SELECT COUNT(*) FROM m JOIN r ON r.k = m.k",
		"SELECT m.id, r.id, r.v FROM m JOIN r ON r.k = m.k ORDER BY r.v DESC, m.id, r.id LIMIT 7",
		"SELECT m.id, r.id FROM m JOIN r ON r.k = m.k LIMIT 15 OFFSET 3",
		"SELECT m.id, r.id, r2.id FROM m JOIN r ON r.k = m.k LEFT JOIN r r2 ON r2.id = r.id + 1 WHERE m.g = 4",
		"SELECT m.id, r.id, r2.id FROM m JOIN r ON r.k = m.k JOIN r r2 ON r2.n = r.n AND r2.id < 30 WHERE m.id < 60",
		"SELECT DISTINCT r.n FROM m JOIN r ON r.k = m.k",
		"SELECT m.id, r.id FROM m RIGHT JOIN r ON r.k = m.k WHERE m.id < 100 OR m.id IS NULL",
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
	for _, budget := range []int64{8 << 10, 200 << 10} {
		for _, q := range queries {
			restore := catalog.SetJoinSpillBytes(0)
			want, n, werr := run(q)
			restore()
			restore = catalog.SetJoinSpillBytes(budget)
			spills := catalog.JoinSpillCount()
			got, _, gerr := run(q)
			spilled := catalog.JoinSpillCount() - spills
			restore()
			if fmt.Sprint(gerr) != fmt.Sprint(werr) {
				t.Errorf("budget %d: %s: error %v, want %v", budget, q, gerr, werr)
				continue
			}
			if got != want {
				gl, wl := strings.Split(got, "\n"), strings.Split(want, "\n")
				t.Errorf("budget %d: %s: %d lines, the held join gives %d", budget, q, len(gl), len(wl))
				for i := range gl {
					if i >= len(wl) || gl[i] != wl[i] {
						t.Errorf("first difference at line %d: %s, want %s", i, gl[i], wl[min(i, len(wl)-1)])
						break
					}
				}
			}
			if n == 0 {
				t.Errorf("%s: no rows", q)
			}
			if budget == 8<<10 && !strings.Contains(q, "RIGHT") && spilled == 0 {
				t.Errorf("%s: the joined table was not spilled with an 8 KiB budget", q)
			}
			if strings.Contains(q, "RIGHT") && spilled != 0 {
				t.Errorf("%s: a RIGHT join spilled", q)
			}
		}
	}
}
