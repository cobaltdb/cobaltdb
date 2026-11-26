package integration

import (
	"strings"
	"testing"
)

// A BIGINT primary key past 2^53 given as a string ('10020000000000003',
// as Apache Answer's xorm models send ids) is keyed by its exact value.
// The key went through a float64: the row was stored under its
// neighbour's key, so WHERE id = <value> missed it, and an id two away
// ('10020000000000005') failed with a false duplicate key.
func TestBigIntegerPrimaryKeyFromString(t *testing.T) {
	db, ctx := p2db(t)
	mustExec := func(sql string, args ...interface{}) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	mustExec("CREATE TABLE bk (id BIGINT NOT NULL PRIMARY KEY, v INT)")
	mustExec("INSERT INTO bk VALUES ('10020000000000003', 1)")
	mustExec("INSERT INTO bk VALUES ('10020000000000005', 2), ('10020000000000007', 3)")
	mustExec("INSERT INTO bk VALUES (?, 4)", "10020000000000009")
	mustExec("REPLACE INTO bk VALUES ('10020000000000011', 5)")
	mustExec("INSERT INTO bk VALUES ('10020000000000013', 6) ON DUPLICATE KEY UPDATE v = 60")
	mustExec("INSERT INTO bk VALUES ('10020000000000013', 6) ON DUPLICATE KEY UPDATE v = 61")
	mustExec("UPDATE bk SET id = '10020000000000015' WHERE id = 10020000000000011")
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, v FROM bk ORDER BY id", "10020000000000003|1;10020000000000005|2;10020000000000007|3;" +
			"10020000000000009|4;10020000000000013|61;10020000000000015|5"},
		{"SELECT v FROM bk WHERE id = 10020000000000003", "1"},
		{"SELECT v FROM bk WHERE id = '10020000000000005'", "2"},
		{"SELECT v FROM bk WHERE id IN (10020000000000007, 10020000000000009) ORDER BY v", "3;4"},
		{"SELECT v FROM bk WHERE id = 10020000000000015", "5"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	mustExec("DELETE FROM bk WHERE id = 10020000000000005")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM bk"); got != "5" {
		t.Errorf("COUNT after DELETE = %s", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO bk VALUES ('10020000000000003', 9)"); err == nil || !strings.Contains(err.Error(), "10020000000000003") {
		t.Errorf("a real duplicate: %v", err)
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE bk"); !strings.Contains(got, "OK") {
		t.Errorf("CHECK TABLE = %s", got)
	}
	// AUTO_INCREMENT continues past the largest key exactly.
	mustExec("CREATE TABLE ba (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
	mustExec("INSERT INTO ba VALUES ('10020000000000005', 1)")
	mustExec("INSERT INTO ba (v) VALUES (2)")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM ba ORDER BY id"); got != "10020000000000005;10020000000000006" {
		t.Errorf("AUTO_INCREMENT ids = %s", got)
	}
}

// An integer column compared with a string holding an integer compares
// the exact integers, as MySQL converts the constant to the column's
// type, so the result does not depend on an index: q = '10010000000000005'
// matched 10010000000000004 through doubles on a table scan, and Apache
// Answer refused a first answer as a second one.
func TestBigIntegerComparedWithString(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE bd (id INT PRIMARY KEY, q BIGINT, u BIGINT UNSIGNED)",
		"CREATE TABLE bi (id INT PRIMARY KEY, q BIGINT, KEY kq (q))",
		"INSERT INTO bd VALUES (1, 10010000000000003, 18446744073709551613), (2, 10010000000000004, 18446744073709551614)",
		"INSERT INTO bi SELECT id, q FROM bd",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tbl := range []string{"bd", "bi"} {
		for _, c := range []struct{ where, want string }{
			{"q = '10010000000000005'", ""},
			{"q IN ('10010000000000005', '10010000000000003')", "1"},
			{"q < '10010000000000004'", "1"},
			{"q BETWEEN '10010000000000004' AND '10010000000000004'", "2"},
			{"q = ' 10010000000000003 '", "1"},
			{"q = '10010000000000003abc'", "1"},
			{"q <> '10010000000000003'", "2"},
		} {
			sql := "SELECT id FROM " + tbl + " WHERE " + c.where + " ORDER BY id"
			if got := rowsToStr(t, db, ctx, sql); got != c.want {
				t.Errorf("%s = %q, want %q", sql, got, c.want)
			}
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM bd WHERE u = '18446744073709551614'"); got != "2" {
		t.Errorf("BIGINT UNSIGNED = string: %q", got)
	}
	rows, err := db.Query(ctx, "SELECT id FROM bd WHERE q = ?", "10010000000000005")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Errorf("q = ? bound to '10010000000000005' matched a row")
	}
}
