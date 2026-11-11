package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpdateOrderByEvaluatesSetInOrder pins MySQL's renumbering idiom
// `UPDATE t SET pos = (@n := @n + 1) ORDER BY ...`: SET is evaluated row by
// row in ORDER BY order, so the numbers follow it. The values used to be
// computed while scanning in table order and only the writes were ordered.
func TestUpdateOrderByEvaluatesSetInOrder(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = filepath.Join(t.TempDir(), "x.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := engine.WithSession(context.Background(), engine.NewSession())
			for _, s := range []string{
				"CREATE TABLE t1 (a INT NOT NULL, b INT NOT NULL, KEY (a))",
				"INSERT INTO t1 VALUES (1,1),(1,2),(1,3),(3,1),(3,2),(3,3),(3,1),(3,2),(3,3),(2,1),(2,2),(2,3)",
				"SET @tmp = 0",
				"UPDATE t1 SET b = (@tmp := @tmp + 1) ORDER BY a",
				"CREATE TABLE p (id INT PRIMARY KEY, pos INT)",
				"INSERT INTO p VALUES (1, 30), (2, 10), (3, 20), (4, 40)",
				"SET @n = 0",
				"UPDATE p SET pos = (@n := @n + 10) WHERE id < 4 ORDER BY pos DESC",
			} {
				mustExec(t, db, ctx, s)
			}
			if got, want := rowsToStr(t, db, ctx, "SELECT a, b FROM t1 ORDER BY a, b"),
				"1|1;1|2;1|3;2|4;2|5;2|6;3|7;3|8;3|9;3|10;3|11;3|12"; got != want {
				t.Fatalf("t1 = %s, want %s", got, want)
			}
			if got, want := rowsToStr(t, db, ctx, "SELECT id, pos FROM p ORDER BY id"),
				"1|10;2|30;3|20;4|40"; got != want {
				t.Fatalf("p = %s, want %s", got, want)
			}
			if got := rowsToStr(t, db, ctx, "SELECT @tmp, @n"); got != "12|30" {
				t.Fatalf("variables = %s, want 12|30", got)
			}
		})
	}
}
