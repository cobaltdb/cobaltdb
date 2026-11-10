package integration

import (
	"strings"
	"testing"
)

// Statement shapes from MySQL's mysql-test/t files (union, null, group_by,
// type_datetime, type_varchar) that did not parse or failed here;
// expected values are MySQL 8.4's.
func TestMySQLTestSuiteStatementShapes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b VARCHAR(5), dt DATETIME)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 'a', '2024-01-31 10:00:00'), (2, 'b', '2023-05-01 00:00:00'), (2, 'b', NULL)")
	mustExec(t, db, ctx, "CREATE TABLE t2 ENGINE=InnoDB SELECT a FROM t1")
	mustExec(t, db, ctx, "CREATE TABLE t4 ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 SELECT a, b FROM t1 WHERE a = 1")
	mustExec(t, db, ctx, "ALTER TABLE t2 ADD COLUMN (c INT, d VARCHAR(3) DEFAULT 'x'), ADD e INT")
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE t2")
	for _, want := range []string{"`c` int", "`d` varchar(3) DEFAULT 'x'", "`e` int"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE t2 lacks %q: %s", want, show)
		}
	}
	mustExec(t, db, ctx, "DROP TABLES t4")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"union distinct", "SELECT a, b FROM t1 UNION DISTINCT SELECT a, b FROM t1 ORDER BY a", "1|a;2|b"},
		{"intersect distinct", "SELECT a FROM t1 INTERSECT DISTINCT SELECT a FROM t2 ORDER BY a", "1;2"},
		{"interval function", "SELECT INTERVAL(NULL, 1), INTERVAL(5, NULL, 3), INTERVAL(23, 1, 15, 17, 30, 44, 200), INTERVAL(22, 23, 30)", "-1|2|3|0"},
		{"div", "SELECT '2024-01-31' DIV 1, 'abc' DIV 1, '12x' DIV 5", "2024|0|2"},
		{"temporal casts", "SELECT CAST('2006-12-05 22:10:10' AS DATETIME) + 0, CAST('2006-12-05' AS DATE) + 0, CAST('10:11:12' AS TIME) + 0", "20061205221010|20061205|101112"},
		{"temporal div", "SELECT a, dt DIV 1 FROM t1 WHERE dt IS NOT NULL ORDER BY a", "1|20240131100000;2|20230501000000"},
	})
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_NAME = 't4'"); got != "0" {
		t.Errorf("DROP TABLES left t4: %s", got)
	}
}
