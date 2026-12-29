package engine

import (
	"strings"
	"testing"
)

// WITH CHECK OPTION needs an updatable view (1368), a BEFORE/AFTER
// trigger a base table (1347) and a view column list the query's width
// (1353); a view reading no column is not updatable. As in MySQL 8.4.
func TestViewCheckOptionTarget(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t1 (a INT, b INT)",
		"CREATE VIEW ok1 AS SELECT a FROM t1 WITH CHECK OPTION",
		"CREATE VIEW ok2 AS SELECT a, (SELECT 1) s FROM t1 WITH CHECK OPTION",
		"CREATE VIEW ok3 AS SELECT x.a FROM t1 x JOIN t1 y ON x.a = y.b WITH LOCAL CHECK OPTION",
		"CREATE VIEW calc AS SELECT a + 1 AS c FROM t1")
	if got := queryRowsText(t, db, ctx, "SELECT TABLE_NAME, IS_UPDATABLE FROM information_schema.VIEWS ORDER BY TABLE_NAME"); got != "calc,NO ok1,YES ok2,NO ok3,YES" {
		t.Errorf("IS_UPDATABLE: %s", got)
	}
	for stmt, want := range map[string]string{
		"CREATE VIEW v AS SELECT 1 AS c FROM t1 WITH CHECK OPTION":                            "CHECK OPTION on non-updatable view 'cobaltdb.v'",
		"CREATE VIEW v AS SELECT a FROM t1 UNION SELECT b FROM t1 WITH CHECK OPTION":          "CHECK OPTION on non-updatable view",
		"CREATE VIEW v AS SELECT DISTINCT a FROM t1 WITH CHECK OPTION":                        "CHECK OPTION on non-updatable view",
		"CREATE VIEW v AS SELECT x.a FROM t1 x LEFT JOIN t1 y ON x.a = y.b WITH CHECK OPTION": "CHECK OPTION on non-updatable view",
		"CREATE ALGORITHM=TEMPTABLE VIEW v AS SELECT a FROM t1 WITH CHECK OPTION":             "CHECK OPTION on non-updatable view",
		"CREATE VIEW v AS SELECT a FROM t1 WHERE a IN (SELECT b FROM t1) WITH CHECK OPTION":   "CHECK OPTION on non-updatable view",
		"CREATE TRIGGER tr BEFORE INSERT ON ok1 FOR EACH ROW SET @x = 1":                      "'cobaltdb.ok1' is not BASE TABLE",
		"CREATE VIEW v (x) AS SELECT a, b FROM t1":                                            "SELECT list and column names list have different column counts",
	} {
		if _, err := db.Exec(ctx, stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", stmt, err, want)
		}
	}
}
