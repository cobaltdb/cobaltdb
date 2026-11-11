package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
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

// More shapes from mysql-test/t/union, group_by and type_blob.
func TestMySQLTestSuiteCreateShapes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 'a'), (2, 'b')")
	mustExec(t, db, ctx, "CREATE TABLE t2 (a INT, b VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (3, 'c'), (4, 'd')")
	mustExec(t, db, ctx, "CREATE TABLE t4 (SELECT a, b FROM t1) UNION (SELECT a, b FROM t2) LIMIT 3")
	mustExec(t, db, ctx, "CREATE TABLE k1 (f1 VARCHAR(5) KEY)")
	mustExec(t, db, ctx, "CREATE TABLE l1 (a LONG, b LONG BYTE, c LONG VARCHAR, d LONG VARBINARY)")
	mustExec(t, db, ctx, "CREATE TABLE bt (c BLOB(250), d TEXT(70000), f TEXT(50), g BLOB(70000))")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"ctas parenthesized union", "SELECT a FROM t4 ORDER BY a", "1;2;3"},
		{"bare key", "SELECT COLUMN_KEY FROM information_schema.COLUMNS WHERE TABLE_NAME = 'k1'", "PRI"},
		{"long types", "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'l1' ORDER BY ORDINAL_POSITION", "mediumtext;mediumblob;mediumtext;mediumblob"},
		{"sized text and blob", "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'bt' ORDER BY ORDINAL_POSITION", "tinyblob;mediumtext;tinytext;mediumblob"},
	})
}

// CREATE VIEW ... WITH CHECK OPTION, CHAR(... USING cs) and table value
// constructors in ANY/ALL failed to parse (mysql-test/t/update, func_str,
// type_decimal).
func TestMySQLTestSuiteParseShapes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t2 (f2 INT)")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (100), (500)")
	mustExec(t, db, ctx, "CREATE VIEW v2 AS SELECT * FROM t2 WHERE f2 < 400 WITH CHECK OPTION")
	mustExec(t, db, ctx, "CREATE VIEW v3 AS SELECT * FROM t2 WITH CASCADED CHECK OPTION")
	mustExec(t, db, ctx, "CREATE VIEW v4 AS SELECT * FROM t2 WITH LOCAL CHECK OPTION")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"check option view", "SELECT f2 FROM v2", "100"},
		{"char using", "SELECT HEX(CHAR(77, 78 USING utf8mb4)), CHAR(65 USING ascii)", "4D4E|A"},
		{"char lowercase", "SELECT char(ascii('h')), hex(char(256)), Char(65, 66), length(quote(concat(char(0), 'test')))", "h|0100|AB|8"},
		{"char bytes", "SELECT HEX(CHAR(200)), HEX(CHAR(0)), HEX(CHAR(-1)), HEX(CHAR(65, NULL, 66)), CHAR(0xC3A9 USING utf8mb4), HEX(CHAR(4294967296 + 65))", "C8|00|FFFFFFFF|4142|é|41"},
		{"values in all", "SELECT 1 < ALL (VALUES ROW(2), ROW(3)), 5 = ANY (VALUES ROW(5)), 100 = ANY (TABLE t2), 3 > SOME (VALUES ROW(1), ROW(9))", "true|true|true|true"},
	})
}

// TestUnquotedIdentifierCharacters pins MySQL's unquoted identifier
// characters: '$' and non-ASCII letters (U+0080 and above) anywhere in a
// name, user variables included.
func TestUnquotedIdentifierCharacters(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t$1 (c$x INT, $y INT, KEY k$x (c$x))")
	mustExec(t, db, ctx, "INSERT INTO t$1 VALUES (1, 2), (3, 4)")
	mustExec(t, db, ctx, "CREATE TABLE tü (cü CHAR(5), größe INT)")
	mustExec(t, db, ctx, "INSERT INTO tü VALUES ('ä', 7)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"dollar names", "SELECT c$x, $y, c$x + $y AS s$um FROM t$1 WHERE c$x > 1", "3|4|7"},
		{"dollar qualified", "SELECT t$1.c$x FROM t$1 WHERE t$1.$y = 2", "1"},
		{"non-ascii names", "SELECT cü, größe FROM tü WHERE größe = 7", "ä|7"},
		{"non-ascii alias", "SELECT ä.größe FROM tü AS ä WHERE ä.größe > 1", "7"},
	})
}

// TestAlterViewAndWindowShapes pins ALTER VIEW (CREATE VIEW's syntax,
// replacing an existing view, persisted as a CREATE statement), named
// windows that extend other named windows, and ALTER TABLE ... ORDER BY.
func TestAlterViewAndWindowShapes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "alter_view.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g1 (a INT PRIMARY KEY, b INT)")
	mustExec(t, db, ctx, "INSERT INTO g1 VALUES (1, 10), (2, 20), (3, 30)")
	mustExec(t, db, ctx, "CREATE VIEW gv AS SELECT a FROM g1")
	mustExec(t, db, ctx, "ALTER VIEW gv AS SELECT a, b FROM g1")
	mustExec(t, db, ctx, "ALTER ALGORITHM=MERGE SQL SECURITY INVOKER VIEW gv (x, y) AS SELECT a, b FROM g1 WHERE a > 1")
	if _, err := db.Exec(ctx, "ALTER VIEW nosuch AS SELECT 1"); err == nil || !strings.Contains(err.Error(), "nosuch") {
		t.Fatalf("ALTER VIEW of a missing view: %v", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE g1 ORDER BY b DESC, a")
	cases := []struct{ name, sql, want string }{
		{"altered view", "SELECT x, y FROM gv ORDER BY x", "2|20;3|30"},
		{"window extends window", "SELECT a, SUM(b) OVER w2 FROM g1 WINDOW w1 AS (ORDER BY a), w2 AS (w1 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY a", "1|10;2|30;3|50"},
		{"window chain", "SELECT a, SUM(b) OVER (w2) FROM g1 WINDOW w0 AS (), w1 AS (w0 ORDER BY a), w2 AS (w1) ORDER BY a", "1|10;2|30;3|60"},
	}
	runCases(t, db, ctx, cases)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, cases[:1])
}

// TestIndexNamedLikeAType pins that an index inside CREATE TABLE may be named
// like a type keyword (KEY timestamp (timestamp), from MySQL's join test):
// it was read as a column named KEY of type timestamp(timestamp), which
// added a column and lost the index, so every INSERT of the table's
// columns failed with 1136. A column named key of type TIMESTAMP(6) is
// still a column.
func TestIndexNamedLikeAType(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (id INT NOT NULL AUTO_INCREMENT, timestamp DATETIME NOT NULL, d DATE, PRIMARY KEY (id), KEY timestamp (timestamp), INDEX date (d))")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, '1999-12-23 17:22:21', '2024-01-01')")
	mustExec(t, db, ctx, "CREATE TABLE k2 (id INT, key TIMESTAMP(6))")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"columns", "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 't1'", "id,timestamp,d"},
		{"indexes", "SELECT GROUP_CONCAT(DISTINCT INDEX_NAME ORDER BY INDEX_NAME) FROM information_schema.STATISTICS WHERE TABLE_NAME = 't1'", "date,PRIMARY,timestamp"},
		{"key column", "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'k2'", "id,key"},
	})
}
