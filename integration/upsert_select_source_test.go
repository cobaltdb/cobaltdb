package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpsertSelectReadsSourceColumns pins MySQL's name resolution in the
// assignments of INSERT ... SELECT ... ON DUPLICATE KEY UPDATE: a name only
// the target table has reads the existing row, a name only the SELECT's
// tables have (or a name qualified by one of them or its alias) reads the
// source row, and a name both have is 1052. Such assignments used to fail
// with "Unknown column". It also pins that ON DUPLICATE KEY UPDATE into a
// table without a PRIMARY or UNIQUE key inserts the rows (expected values
// are MySQL 8.4's).
func TestUpsertSelectReadsSourceColumns(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t0 (k INT PRIMARY KEY, n INT DEFAULT 0)")
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b INT)")
	mustExec(t, db, ctx, "CREATE TABLE t2 (a INT, c2 INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (1, 100), (2, 200)")
	mustExec(t, db, ctx, "INSERT INTO t0 (k) VALUES (1), (2)")

	steps := []struct{ sql, want string }{
		{"INSERT INTO t0 (k) SELECT a FROM t1 ON DUPLICATE KEY UPDATE n = a + 10", "1|11;2|12;3|0"},
		{"INSERT INTO t0 (k) SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.a ON DUPLICATE KEY UPDATE n = t1.b + t2.c2", "1|110;2|220;3|0"},
		{"INSERT INTO t0 (k) SELECT a FROM t1 ON DUPLICATE KEY UPDATE n = b", "1|10;2|20;3|30"},
		{"INSERT INTO t0 (k, n) SELECT a, b FROM t1 ON DUPLICATE KEY UPDATE n = n + VALUES(n)", "1|20;2|40;3|60"},
		{"INSERT INTO t0 (k) SELECT DISTINCT a FROM t1 ON DUPLICATE KEY UPDATE n = a + 100", "1|101;2|102;3|103"},
		{"INSERT INTO t0 (k) SELECT a FROM (SELECT a FROM t1 GROUP BY a) AS dt ON DUPLICATE KEY UPDATE n = a + 200", "1|201;2|202;3|203"},
		{"INSERT INTO t0 (k) SELECT a FROM t1 AS x ON DUPLICATE KEY UPDATE n = x.b + 1", "1|11;2|21;3|31"},
	}
	for _, s := range steps {
		mustExec(t, db, ctx, s.sql)
		if got := rowsToStr(t, db, ctx, "SELECT k, n FROM t0 ORDER BY k"); got != s.want {
			t.Errorf("%s\n   got:  %s\n   want: %s", s.sql, got, s.want)
		}
	}

	mustExec(t, db, ctx, "CREATE TABLE s (a INT PRIMARY KEY, n INT)")
	mustExec(t, db, ctx, "INSERT INTO s VALUES (1, 5)")
	if _, err := db.Exec(ctx, "INSERT INTO s (a, n) SELECT a, b FROM t1 ON DUPLICATE KEY UPDATE n = a"); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Errorf("ambiguous name: err = %v", err)
	}

	mustExec(t, db, ctx, "CREATE TABLE t3 (x INT)")
	mustExec(t, db, ctx, "INSERT INTO t3 (x) VALUES (1) ON DUPLICATE KEY UPDATE x = 5")
	mustExec(t, db, ctx, "INSERT INTO t3 (x) SELECT a FROM t1 ON DUPLICATE KEY UPDATE x = 5")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"keyless table", "SELECT x FROM t3 ORDER BY x", "1;1;2;3"},
	})
}

// TestISODatetimeLiterals pins MySQL's ISO 8601 date-time input: a T
// between date and time ('2001-01-01T01:01:01', '20030102T131415'), parts
// with leading zeros ('2003-003-03'), and a time zone offset
// ('2024-05-06 07:08:09+02:00', stored in the session's time zone), on
// write and in comparisons with DATE/DATETIME columns.
func TestISODatetimeLiterals(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ti (id INT PRIMARY KEY, t DATETIME, d DATE, KEY it (t))")
	mustExec(t, db, ctx, "INSERT INTO ti (id, t) VALUES (1, '2003-003-03'), (2, '20030102T131415'), (3, '2001-01-01T01:01:01'), (4, '2001-1-1T1:01:01'), (5, '2024-05-06T07:08:09+02:00'), (6, '2024-05-06 07:08:09-14:00')")
	mustExec(t, db, ctx, "INSERT INTO ti (id, d) VALUES (7, '2024-05-07T00:00:00')")
	if _, err := db.Exec(ctx, "INSERT INTO ti (id, t) VALUES (8, '2024-05-06 07:08:09+14:30')"); err == nil {
		t.Error("an offset past +14:00 must be refused")
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"stored", "SELECT id, t FROM ti WHERE id < 7 ORDER BY id", "1|2003-03-03 00:00:00;2|2003-01-02 13:14:15;3|2001-01-01 01:01:01;4|2001-01-01 01:01:01;5|2024-05-06 05:08:09;6|2024-05-06 21:08:09"},
		{"indexed equality", "SELECT id FROM ti WHERE t = '2001-01-01T01:01:01' ORDER BY id", "3;4"},
		{"range", "SELECT id FROM ti WHERE t > '2024-05-06T06:00:00' ORDER BY id", "6"},
		{"date column", "SELECT id FROM ti WHERE d = '2024-05-07T00:00:00'", "7"},
		{"in list", "SELECT id FROM ti WHERE t IN ('2003-01-02T13:14:15', '2003-03-03T00:00:00') ORDER BY id", "1;2"},
	})
}
