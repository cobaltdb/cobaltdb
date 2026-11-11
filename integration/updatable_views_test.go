package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpdatableViews pins MySQL's writes through views: INSERT, UPDATE and
// DELETE naming a view over one base table (or such a view) run against
// the base table with the view's columns mapped and its WHERE added, so
// only rows the view shows change. Views that compute a column take no
// INSERT (1471) and refuse writes to that column (1348), which reads as its
// expression elsewhere; ALGORITHM=TEMPTABLE, grouped and joined views are
// not updatable (1288). Such writes used to fail with "Table doesn't
// exist". Expected values are MySQL 8.4's.
func TestUpdatableViews(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (id INT AUTO_INCREMENT PRIMARY KEY, a INT, b VARCHAR(10))",
		"CREATE VIEW v1 AS SELECT id, a, b FROM t1",
		"CREATE VIEW v2 (x, y) AS SELECT a, b FROM t1 WHERE a > 10",
		"CREATE VIEW v3 AS SELECT * FROM v1 WHERE a < 100",
		"CREATE VIEW vs AS SELECT a, a * 2 AS dbl FROM t1",
		"CREATE ALGORITHM=TEMPTABLE VIEW vt AS SELECT id, a FROM t1",
		"CREATE VIEW vg AS SELECT a, COUNT(*) AS n FROM t1 GROUP BY a",
		"INSERT INTO v1 (a, b) VALUES (5, 'five'), (50, 'fifty')",
		"INSERT INTO v2 VALUES (20, 'twenty')",
		"INSERT INTO v3 (a, b) VALUES (500, 'big')",
		"UPDATE v2 SET y = 'upd' WHERE x = 50",
		"UPDATE v2 SET y = 'none' WHERE x = 5",
		"UPDATE v3 SET b = CONCAT(b, '!')",
		"DELETE FROM v2 WHERE y = 'upd!'",
		"UPDATE v1 AS q SET q.a = q.a + 1 WHERE q.id = 3",
		"UPDATE vs SET a = a + 1 WHERE dbl = 10",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows", "SELECT id, a, b FROM t1 ORDER BY id", "1|6|five!;3|21|twenty!;4|500|big"},
		{"updatable", "SELECT TABLE_NAME, IS_UPDATABLE FROM information_schema.VIEWS ORDER BY TABLE_NAME", "v1|YES;v2|YES;v3|YES;vg|NO;vs|YES;vt|NO"},
	})
	for _, tc := range []struct{ sql, want string }{
		{"UPDATE vs SET dbl = 5", "Column 'dbl' is not updatable"},
		{"INSERT INTO vs (a, dbl) VALUES (1, 2)", "Column 'dbl' is not updatable"},
		{"INSERT INTO vs (a) VALUES (7)", "is not insertable-into"},
		{"UPDATE vt SET a = 1", "is not updatable"},
		{"DELETE FROM vg", "is not updatable"},
		{"CREATE VIEW vd (a, a) AS SELECT 1, 2", "Duplicate column name 'a'"},
		{"CREATE VIEW vu AS SELECT nosuch FROM t1", "nosuch"},
	} {
		if _, err := db.Exec(ctx, tc.sql); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.sql, err, tc.want)
		}
	}
	mustExec(t, db, ctx, "CREATE VIEW otherdb.vq AS SELECT a FROM t1")
	mustExec(t, db, ctx, "DROP VIEW vq RESTRICT")
}
