package integration

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCountByIndexEquality pins COUNT(*) WHERE col = value answered from a
// single-column index: the count matches the rows the WHERE selects after
// deletes and updates, with case-insensitive columns, NULLs, a
// transaction's own writes, integer columns and placeholders, and the
// shapes that must keep the row scan (string vs INT, DATETIME) count
// right too.
func TestCountByIndexEquality(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = filepath.Join(t.TempDir(), "x.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			for _, s := range []string{
				"CREATE TABLE p (id INT PRIMARY KEY, status VARCHAR(10), tag VARCHAR(10) COLLATE utf8mb4_general_ci, n INT, d DATETIME, KEY (status), KEY (tag), KEY (n), KEY (d))",
				"INSERT INTO p VALUES (1, 'pub', 'A', 1, '2024-01-01 00:00:00'), (2, 'pub', 'a', 2, '2024-01-01 00:00:00'), (3, 'draft', 'b', 1, NULL), (4, 'pub', NULL, NULL, '2024-01-02 00:00:00'), (5, 'Pub', 'A', 1, NULL)",
				"DELETE FROM p WHERE id = 2",
				"UPDATE p SET status = 'draft' WHERE id = 4",
			} {
				mustExec(t, db, ctx, s)
			}
			check := func(sql, want string, args ...interface{}) {
				t.Helper()
				rows, err := db.Query(ctx, sql, args...)
				if err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
				var got interface{}
				if rows.Next() {
					_ = rows.Scan(&got)
				}
				_ = rows.Close()
				if s := fmtVal(got); s != want {
					t.Errorf("%s = %s, want %s", sql, s, want)
				}
			}
			check("SELECT COUNT(*) FROM p WHERE status = 'pub'", "1")
			check("SELECT COUNT(*) FROM p WHERE status = 'draft'", "2")
			check("SELECT COUNT(*) FROM p WHERE tag = 'a'", "2")
			check("SELECT COUNT(*) FROM p x WHERE x.tag = ?", "1", "B")
			check("SELECT COUNT(*) FROM p WHERE n = 1", "3")
			check("SELECT COUNT(*) FROM p WHERE n = ?", "3", 1)
			check("SELECT COUNT(*) FROM p WHERE n = '1'", "3")
			check("SELECT COUNT(*) FROM p WHERE d = '2024-01-01'", "1")
			check("SELECT COUNT(*) FROM p WHERE status = NULL", "0")
			check("SELECT COUNT(*) FROM p WHERE n BETWEEN 1 AND 1", "3")
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO p VALUES (6, 'pub', 'c', 9, NULL)"); err != nil {
				t.Fatal(err)
			}
			rows, err := tx.Query(ctx, "SELECT COUNT(*) FROM p WHERE status = 'pub'")
			if err != nil {
				t.Fatal(err)
			}
			var inTx interface{}
			if rows.Next() {
				_ = rows.Scan(&inTx)
			}
			_ = rows.Close()
			if fmtVal(inTx) != "2" {
				t.Errorf("in transaction count = %v, want 2", inTx)
			}
			_ = tx.Rollback()
			check("SELECT COUNT(*) FROM p WHERE status = 'pub'", "1")
		})
	}
}

func fmtVal(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatInt(int64(x), 10)
	}
	return "?"
}
