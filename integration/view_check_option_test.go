package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestViewCheckOption pins WITH CHECK OPTION: a row written through the view
// (INSERT, INSERT ... SELECT, UPDATE) must be one the view shows, counting
// the WHERE of every view under it (CASCADED), or the write fails with 1369
// and nothing is written. The option used to be accepted and ignored.
func TestViewCheckOption(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (id INT AUTO_INCREMENT PRIMARY KEY, a INT, b INT DEFAULT 7)",
		"CREATE VIEW v1 AS SELECT id, a, b FROM t1 WHERE a < 10 WITH CHECK OPTION",
		"CREATE VIEW v2 AS SELECT id, a FROM t1 WHERE b > 5 WITH LOCAL CHECK OPTION",
		"CREATE VIEW v3 AS SELECT * FROM v1 WHERE a > 0 WITH CASCADED CHECK OPTION",
		"CREATE VIEW vn AS SELECT id, a FROM t1 WHERE a < 10",
		"INSERT INTO v1 (a) VALUES (5)",
		"INSERT INTO v2 (a) VALUES (100)",
		"INSERT INTO v3 (a) VALUES (3)",
		"INSERT INTO vn (a) VALUES (500)",
		"INSERT INTO v1 (a) SELECT 4",
		"UPDATE v1 SET a = a + 1 WHERE a = 5",
		"UPDATE v1 SET b = 99 WHERE a = 3",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, sql := range []string{
		"INSERT INTO v1 (a) VALUES (50)",
		"INSERT INTO v1 (a, b) VALUES (1, 1), (20, 2)",
		"INSERT INTO v3 (a) VALUES (0)",
		"INSERT INTO v3 (a) VALUES (11)",
		"INSERT INTO v1 (a) SELECT 40",
		"UPDATE v1 SET a = a + 10 WHERE a = 6",
		"UPDATE v3 SET a = 0",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "CHECK OPTION failed") {
			t.Errorf("%s: err = %v, want CHECK OPTION failed", sql, err)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows", "SELECT a, b FROM t1 ORDER BY id", "6|7;100|7;3|99;500|7;4|7"},
	})
}
