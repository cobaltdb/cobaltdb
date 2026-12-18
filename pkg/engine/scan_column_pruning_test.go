package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// Single-table scans decode only the columns the statement names
// (catalog_scan_columns.go): the full scan, index candidates, the LIMIT
// walk and the COUNT fast path. Whatever the shape - JSON and escaped
// text skipped or read, subqueries reading the table's columns qualified
// and unqualified, windows, DISTINCT, top-N on an unselected column,
// generated and invisible columns, views and derived tables, pending
// writes of a transaction - the rows are those of decoding every column.
func TestScanColumnPruningMatchesFullDecode(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "p.db"), DefaultOptions())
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
	exec(`CREATE TABLE w (id INT PRIMARY KEY, a INT, b DOUBLE, j JSON, s VARCHAR(40) COLLATE utf8mb4_general_ci,
		t TEXT, d DECIMAL(12, 2), e ENUM('x', 'y', 'z'), g INT AS (a * 2) STORED, hid INT INVISIBLE)`)
	exec(`CREATE TABLE w2 (k INT PRIMARY KEY, v VARCHAR(5))`)
	exec(`INSERT INTO w2 VALUES (1, 'x'), (3, 'y'), (5, 'z'), (7, 'x'), (9, 'q')`)
	const n = 3000
	for i := 0; i < n; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO w (id, a, b, j, s, t, d, e, hid) VALUES ")
		for k := i; k < i+500; k++ {
			if k > i {
				sb.WriteString(",")
			}
			j := fmt.Sprintf(`'{"k": %d, "arr": [1, [2, "]"], {"q": "a,b"}], "s": "x\\"y%d"}'`, k, k%3)
			if k%17 == 0 {
				j = "NULL"
			}
			fmt.Fprintf(&sb, `(%d, %d, %d.25e0, %s, '%s', 'some \"q,u]o{t\\\\ed\" %d', %d.%02d, '%s', %d)`,
				k, k%10, k%400, j, []string{"abc", "ABC", "é", "x y"}[k%4], k, k%500, k%100,
				[]string{"x", "y", "z"}[k%3], k%13)
		}
		exec(sb.String())
	}
	exec(`CREATE VIEW v AS SELECT id, a, t FROM w`)
	queries := []string{
		"SELECT id FROM w WHERE a = 7",
		"SELECT id, j->'$.k', j->>'$.s' FROM w WHERE a < 3",
		"SELECT COUNT(*) FROM w WHERE j->>'$.k' > 500",
		"SELECT COUNT(*) FROM w WHERE t LIKE '%q,u]o%' AND a = 1",
		"SELECT COUNT(*) FROM w AS x WHERE x.b > 100 AND x.e = 'y'",
		"SELECT id FROM w WHERE a = 7 LIMIT 5",
		"SELECT * FROM w WHERE a = 7 LIMIT 3",
		"SELECT * FROM w LIMIT 4 OFFSET 10",
		"SELECT id, s FROM w WHERE a = 2 ORDER BY t DESC LIMIT 10",
		"SELECT id FROM w WHERE a = 1 ORDER BY JSON_EXTRACT(j, '$.k') DESC LIMIT 4",
		"SELECT DISTINCT a FROM w WHERE b > 100",
		"SELECT DISTINCT s FROM w WHERE id < 100",
		"SELECT id, (SELECT COUNT(*) FROM w2 WHERE w2.k = w.a) FROM w WHERE id < 50",
		"SELECT id FROM w WHERE EXISTS (SELECT 1 FROM w2 WHERE w2.k = w.a AND w2.v = w.e) AND id < 300",
		"SELECT id FROM w WHERE a IN (SELECT k FROM w2 WHERE w2.v = e) LIMIT 20",
		"SELECT id, (SELECT v FROM w2 WHERE k = a) FROM w WHERE id < 30",
		"SELECT id, ROW_NUMBER() OVER (PARTITION BY a ORDER BY d, id) FROM w WHERE id < 2000",
		"SELECT id, SUM(b) OVER (PARTITION BY e) FROM w WHERE id % 7 = 0",
		"SELECT id, g FROM w WHERE g > 10 LIMIT 10",
		"SELECT id, hid FROM w WHERE hid = 3 LIMIT 5",
		"SELECT id, UPPER(s), JSON_EXTRACT(j, '$.arr[1]') FROM w WHERE id BETWEEN 10 AND 20",
		"SELECT id, j FROM w WHERE id = 77",
		"SELECT id FROM w AS x WHERE x.a = 3 AND x.t LIKE '%7%'",
		"SELECT * FROM (SELECT id, a FROM w WHERE a = 4) AS q WHERE id > 100",
		"SELECT id FROM v WHERE t LIKE '%ed\" 5%' AND a = 5",
		"SELECT a, COUNT(*) FROM w WHERE j->>'$.s' = 'x\"y1' GROUP BY a",
		"SELECT id, a AS z FROM w HAVING z = 3 LIMIT 5",
		"SELECT id, e FROM w WHERE e = 'y' ORDER BY e, id LIMIT 5",
		"SELECT id, d * 2, CONCAT(s, t) FROM w WHERE d > 400 AND b < 50",
		"SELECT id FROM w WHERE id > 2900 AND j IS NULL",
		"SELECT id, a FROM w WHERE a = 7",
		"SELECT COUNT(*) FROM w WHERE a = 7 AND t LIKE '%9%'",
		"SELECT id, t FROM w WHERE a = 5 AND id < 400",
	}
	run := func(label string) []string {
		t.Helper()
		var out []string
		for _, q := range queries {
			rows, err := db.Query(ctx, q)
			if err != nil {
				t.Fatalf("%s: %s: %v", label, q, err)
			}
			var sb strings.Builder
			cols := rows.Columns()
			for rows.Next() {
				vals := make([]interface{}, len(cols))
				ptrs := make([]interface{}, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					t.Fatalf("%s: %s: %v", label, q, err)
				}
				fmt.Fprintf(&sb, "%v\n", vals)
			}
			rows.Close()
			out = append(out, sb.String())
		}
		return out
	}
	compare := func(stage string) {
		t.Helper()
		pruned := run(stage + " pruned")
		restore := catalog.SetScanColumnPruning(false)
		full := run(stage + " full")
		restore()
		for i, q := range queries {
			if pruned[i] != full[i] {
				t.Errorf("%s: %s:\npruned:\n%.600s\nfull:\n%.600s", stage, q, pruned[i], full[i])
			}
			if full[i] == "" && !strings.Contains(q, "j IS NULL") {
				t.Errorf("%s: %s: no rows", stage, q)
			}
		}
	}
	compare("committed")
	exec("CREATE INDEX wa ON w (a)")
	compare("indexed")
	// Pending writes: the scan merges them (filterAndProjectRow).
	exec("BEGIN")
	exec(`UPDATE w SET t = 'pending "7" text', j = '{"k": 900, "s": "x\\"y1"}' WHERE id % 50 = 3`)
	exec(`INSERT INTO w (id, a, b, j, s, t, d, e, hid) VALUES (5000, 7, 1.5e0, '{"k": 1}', 'n', 'new 5"', 1.00, 'y', 3)`)
	exec("DELETE FROM w WHERE id % 97 = 1")
	compare("pending")
	exec("ROLLBACK")
}
