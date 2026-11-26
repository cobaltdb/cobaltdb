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

// SUM of integers that leaves BIGINT stays exact (MySQL's SUM is a
// DECIMAL; it went on in doubles: 9232379236109517000 for
// 9232379236109516799), in plain, grouped and window aggregates.
func TestBigIntegerSumStaysExact(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE bs (id INT PRIMARY KEY, a BIGINT, g INT)",
		"INSERT INTO bs VALUES (1, 9007199254740993, 1), (2, 9007199254740995, 1), (3, 9223372036854775806, 1), " +
			"(4, -9007199254740995, 2), (5, 9223372036854775807, 2), (6, 9223372036854775807, 2)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT SUM(a), AVG(a) FROM bs", "27679123309819068413|4613187218303178068.8333"},
		{"SELECT g, SUM(a) FROM bs GROUP BY g ORDER BY g", "1|9241386435364257794;2|18437736874454810619"},
		{"SELECT SUM(a) OVER (ORDER BY id) FROM bs ORDER BY id", "9007199254740993;18014398509481988;9241386435364257794;" +
			"9232379236109516799;18455751272964292606;27679123309819068413"},
		{"SELECT SUM(DISTINCT a) FROM bs", "18455751272964292606"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}

// A hash join of an integer column with a text column holding integers
// past 2^53 keys both sides by the exact integer: the text side was keyed
// by its double ('9007199254740993' as 9.007199254740992e+15) and no row
// joined.
func TestBigIntegerJoinedWithText(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE bg1 (id BIGINT PRIMARY KEY, a BIGINT, f DOUBLE)",
		"CREATE TABLE bg2 (id INT PRIMARY KEY, sref VARCHAR(30))",
		"INSERT INTO bg1 VALUES (9007199254740993, 9007199254740993, 9007199254740992), (9007199254740994, 9007199254740995, 5), " +
			"(9223372036854775807, 9223372036854775806, 1.5)",
		"INSERT INTO bg2 VALUES (1, '9007199254740993'), (2, '9007199254740995'), (3, '9223372036854775806'), " +
			"(4, '9007199254740992'), (5, '5.0'), (6, '1.5')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT b.id, a.id FROM bg2 b JOIN bg1 a ON a.a = b.sref ORDER BY b.id",
			"1|9007199254740993;2|9007199254740994;3|9223372036854775807"},
		{"SELECT b.id, a.id FROM bg2 b JOIN bg1 a ON a.f = b.sref ORDER BY b.id",
			"4|9007199254740993;5|9007199254740994;6|9223372036854775807"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}

// JSON integers past 2^53 compare exactly, as in MySQL's binary JSON:
// j->'$.k' = 9007199254740995 matched 9007199254740996 through doubles.
// A JSON double still compares as a double.
func TestBigJSONIntegersCompareExactly(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"CREATE TABLE jb (id INT PRIMARY KEY, j JSON)",
		"INSERT INTO jb VALUES (1, JSON_OBJECT('k', 9007199254740993)), (2, JSON_OBJECT('k', 9007199254740995)), " +
			"(3, JSON_OBJECT('k', 9007199254740996)), (4, '{\"k\": 9007199254740995.0}'), (5, JSON_OBJECT('k', 1.5))",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM jb WHERE JSON_EXTRACT(j, '$.k') = 9007199254740995", "2"},
		{"SELECT id FROM jb WHERE j->'$.k' = 9007199254740996 ORDER BY id", "3;4"},
		{"SELECT id FROM jb WHERE j->'$.k' > 9007199254740993 ORDER BY id", "2;3;4"},
		{"SELECT id FROM jb ORDER BY j->'$.k', id", "5;1;2;3;4"},
		{"SELECT id FROM jb WHERE j->'$.k' = CAST('9007199254740995' AS JSON)", "2"},
		{"SELECT id FROM jb WHERE j->'$.k' = 1.5", "5"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}

// JSON_CONTAINS, MEMBER OF, JSON_OVERLAPS and JSON_VALUE ... RETURNING
// SIGNED keep JSON integers past 2^53 exact (the documents were decoded
// to doubles, so neighbours were contained in each other), and the
// JSON_MERGE functions keep DOUBLE members as DOUBLEs (1.0 printed 1).
func TestBigJSONIntegersInJSONFunctions(t *testing.T) {
	db, ctx := p2db(t)
	if got, want := rowsToStr(t, db, ctx, "SELECT JSON_CONTAINS('[9007199254740995]', '9007199254740996'), "+
		"9007199254740996 MEMBER OF ('[9007199254740995]'), JSON_OVERLAPS('[9007199254740995]', '[9007199254740996]'), "+
		"JSON_CONTAINS('{\"k\": 9007199254740995}', '9007199254740995', '$.k'), "+
		"JSON_VALUE('[9007199254740995]', '$[0]' RETURNING SIGNED), JSON_CONTAINS('[1, 2.5, \"x\"]', '2.5'), "+
		"1 MEMBER OF ('[1.0]'), JSON_OVERLAPS('[1]', '[1.0]'), JSON_CONTAINS('[9007199254740995.0]', '9007199254740996')"),
		"0|0|0|1|9007199254740995|1|1|1|1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT JSON_MERGE_PRESERVE('[9007199254740995, 1.0, 5000.0]', '[2]'), "+
		"JSON_MERGE_PATCH('{\"a\": 1.50, \"b\": 2}', '{\"b\": 3.0, \"c\": 9007199254740995}')"),
		`[9007199254740995, 1.0, 5000.0, 2]|{"a": 1.5, "b": 3.0, "c": 9007199254740995}`; got != want {
		t.Errorf("merge: got %q, want %q", got, want)
	}
}
