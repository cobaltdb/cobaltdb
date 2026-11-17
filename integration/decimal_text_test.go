package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A DECIMAL converted to text lost its scale: CONCAT('v=', price) for a
// DECIMAL(8,3) of 1.5 was 'v=1.5' (MySQL: 'v=1.500'), and CEILING(-0.125)
// printed -0; GROUP_CONCAT(DISTINCT d) dropped the scale. Expected values are MySQL 8.4's.
func TestDecimalTextKeepsScale(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dt (id INT PRIMARY KEY, d DECIMAL(8,3), e DECIMAL(5,1), r REAL)")
	mustExec(t, db, ctx, "INSERT INTO dt VALUES (1, 1.5, 2.5, 1.5), (2, 0, NULL, 0), (3, -0.125, 1, 2)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT CONCAT('v=', d), CONCAT_WS(',', id, d), CAST(d AS CHAR), CONCAT(dt.d) FROM dt ORDER BY id",
			"v=1.500|1,1.500|1.500|1.500;v=0.000|2,0.000|0.000|0.000;v=-0.125|3,-0.125|-0.125|-0.125"},
		{"SELECT CONCAT(d * 2), CONCAT(d + e), CONCAT(d * e), CONCAT(d - 1), CONCAT(d * r), CONCAT(d / 2) FROM dt WHERE id = 1",
			"3.000|4.000|3.7500|0.500|2.25|0.7500000"},
		{"SELECT CONCAT(1, 2.50), CONCAT(1e0), CONCAT(r) FROM dt WHERE id = 1", "12.50|1|1.5"},
		{"SELECT CEILING(d), FLOOR(d) FROM dt WHERE id = 3", "0|-1"},
		// GROUP_CONCAT(DISTINCT) wrote 0,1.5 (MySQL: 0.000,1.500).
		{"SELECT GROUP_CONCAT(DISTINCT d ORDER BY d), GROUP_CONCAT(DISTINCT e) FROM dt", "-0.125,0.000,1.500|1.0,2.5"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// TestDecimalBranchOfStringResult pins MySQL 8.4's text when a DECIMAL
// meets a string literal in IF, CASE, COALESCE or IFNULL: the result is a
// string, and the DECIMAL value is written with its scale ('1.10', was
// '1.1'), also inside CONCAT and GROUP_CONCAT. NULLIF(x, y) has x's type.
func TestDecimalBranchOfStringResult(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, a INT, c DECIMAL(5,2))")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 5, 1.10), (2, NULL, NULL), (3, -3, 2.00)")
	cases := []struct{ q, want string }{
		{"SELECT IF(a > 0, c, 'neg'), CASE WHEN a > 0 THEN c ELSE 'z' END, COALESCE(c, 'none'), IFNULL(c, 'x') FROM t ORDER BY id",
			"1.10|1.10|1.10|1.10;neg|z|none|x;neg|z|2.00|2.00"},
		{"SELECT CONCAT(COALESCE(c, 'none')), CONCAT(IF(a > 0, c, 'neg')), CONCAT(NULLIF(c, 2)) FROM t ORDER BY id",
			"1.10|1.10|1.10;none|neg|NULL;2.00|neg|NULL"},
		{"SELECT GROUP_CONCAT(IFNULL(c, 'x') ORDER BY id) FROM t", "1.10,x,2.00"},
		// Numeric results are unchanged.
		{"SELECT IFNULL(c, 0) + 1, CASE WHEN a > 0 THEN c ELSE 0 END * 2 FROM t WHERE id = 1", "2.1|2.2"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}

// TestTriggerRowDecimalScale pins MySQL 8.4's text of NEW/OLD DECIMAL
// columns in trigger bodies: CONCAT('net=', NEW.net) is 'net=100.00' and
// OLD.net - NEW.net keeps the scale; the values were substituted as plain
// numbers ('net=100').
func TestTriggerRowDecimalScale(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE o (id INT PRIMARY KEY, net DECIMAL(10,2), vat DECIMAL(10,2), note VARCHAR(40))",
		"CREATE TABLE log (id INT AUTO_INCREMENT PRIMARY KEY, msg VARCHAR(100))",
		"CREATE TRIGGER o_bi BEFORE INSERT ON o FOR EACH ROW BEGIN SET NEW.vat = ROUND(NEW.net * 0.18, 2); SET NEW.note = CONCAT('net=', NEW.net, ' vat=', NEW.vat); END",
		"CREATE TRIGGER o_au AFTER UPDATE ON o FOR EACH ROW INSERT INTO log (msg) VALUES (CONCAT(OLD.net, '->', NEW.net, ' diff=', NEW.net - OLD.net))",
		"INSERT INTO o (id, net) VALUES (1, 100), (2, 0.1)",
		"UPDATE o SET net = net * 1.1 WHERE id = 1",
	} {
		mustExec(t, db, ctx, q)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT note FROM o ORDER BY id"), "net=100.00 vat=18.00;net=0.10 vat=0.02"; got != want {
		t.Errorf("notes = %s, want %s", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT msg FROM log"), "100.00->110.00 diff=10.00"; got != want {
		t.Errorf("log = %s, want %s", got, want)
	}
}
