package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDistinctOverGroupsAndDistinctRow pins SELECT DISTINCT over grouped
// results: on joins it was not applied at all, and on one table it
// compared the hidden HAVING/ORDER BY columns too, so equal result rows
// came back repeated. DISTINCTROW is MySQL's synonym of DISTINCT; it was
// read as a column name. Expected values are MySQL 8.4's.
func TestDistinctOverGroupsAndDistinctRow(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (id INT PRIMARY KEY, link_id INT, email VARCHAR(20))")
	mustExec(t, db, ctx, "CREATE TABLE t2 (id INT PRIMARY KEY, name VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, NULL, 'a@x'), (2, NULL, 'a@x'), (3, NULL, 'b@x')")
	mustExec(t, db, ctx, "CREATE TABLE g (a INT, b INT)")
	mustExec(t, db, ctx, "INSERT INTO g VALUES (1, 1), (2, 1), (3, 2), (4, 1)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"join group distinct", "SELECT DISTINCT t2.id AS k, t2.name AS link FROM t1 LEFT JOIN t2 ON t1.link_id = t2.id GROUP BY t1.id ORDER BY link", "NULL|NULL"},
		{"join group count", "SELECT DISTINCT COUNT(*) FROM t1 JOIN t1 b ON t1.id = b.id GROUP BY t1.id", "1"},
		{"hidden having column", "SELECT DISTINCT COUNT(*) c FROM g GROUP BY a HAVING MAX(b) > 0 ORDER BY c", "1"},
		{"hidden group column", "SELECT DISTINCT b FROM g GROUP BY a, b HAVING SUM(a) > 1 ORDER BY b", "1;2"},
		{"distinctrow", "SELECT DISTINCTROW email FROM t1 ORDER BY 1", "a@x;b@x"},
		{"distinctrow join", "SELECT DISTINCTROW t1.email, t1.id FROM t1, t1 b WHERE t1.id = b.id ORDER BY 2", "a@x|1;a@x|2;b@x|3"},
	})
}

// TestNotNullFromNullAndDefaultNull pins MySQL's ALTER ... NOT NULL over a
// column holding NULLs (1138 in strict mode; outside it the NULLs become
// the type's implicit default; the ALTER failed in both) and that DEFAULT
// NULL is refused for a NOT NULL column (1067), in CREATE TABLE and ALTER
// COLUMN ... SET DEFAULT.
func TestNotNullFromNullAndDefaultNull(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (i INT, s VARCHAR(5), d DATE)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 'a', '2024-01-01'), (NULL, NULL, NULL), (2, 'b', NULL)")
	if _, err := db.Exec(ctx, "ALTER TABLE t1 CHANGE i i INT NOT NULL"); err == nil || !strings.Contains(err.Error(), "Invalid use of NULL value") {
		t.Errorf("strict NOT NULL over NULLs: err = %v", err)
	}
	mustExec(t, db, ctx, "SET sql_mode = 'NO_ENGINE_SUBSTITUTION'")
	mustExec(t, db, ctx, "ALTER TABLE t1 CHANGE i i INT NOT NULL")
	mustExec(t, db, ctx, "ALTER TABLE t1 MODIFY s VARCHAR(5) NOT NULL")
	mustExec(t, db, ctx, "ALTER TABLE t1 MODIFY d DATE NOT NULL")
	mustExec(t, db, ctx, "SET sql_mode = DEFAULT")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"implicit defaults", "SELECT i, s, d FROM t1 ORDER BY i", "0||0000-00-00;1|a|2024-01-01;2|b|0000-00-00"},
	})
	mustExec(t, db, ctx, "CREATE TABLE b1 (e ENUM('a','b','c') NOT NULL DEFAULT 'b')")
	for _, sql := range []string{
		"ALTER TABLE b1 ALTER COLUMN e SET DEFAULT NULL",
		"CREATE TABLE b2 (a INT NOT NULL DEFAULT NULL)",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "Invalid default value") {
			t.Errorf("%s: err = %v", sql, err)
		}
	}
}
