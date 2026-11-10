package engine

import (
	"context"
	"strings"
	"testing"
)

// SHOW CREATE TABLE and information_schema wrote column types unlike
// MySQL 8.4 (found comparing OpenEMR's schema on both): ENUM values were
// lower-cased (enum('yes','no') for enum('Yes','No')), integer display
// widths were kept (int(11), MySQL 8 prints int; tinyint(1) stays), CHAR
// was not CHAR(1), FLOAT defaults kept their text ('0.0') and ON UPDATE
// CURRENT_TIMESTAMP() its parentheses. BINARY(n) values were not padded
// with 0x00 bytes to n, so OpenEMR's `uuid = '<16 NULs>'` found no row.
func TestMySQL8ColumnTypesAndBinaryPadding(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE ec (id int(11) NOT NULL, e enum('Yes','No') NOT NULL DEFAULT 'No', v tinyint(4) NOT NULL DEFAULT '0', " +
			"flag tinyint(1), c char, f float NOT NULL DEFAULT '0.0', u binary(4) NOT NULL DEFAULT '', " +
			"ts datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP(), PRIMARY KEY (id))",
		"INSERT INTO ec (id) VALUES (1)",
		"INSERT INTO ec (id, u) VALUES (2, 'ab')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	rows, err := db.Query(ctx, "SHOW CREATE TABLE ec")
	if err != nil {
		t.Fatal(err)
	}
	var name, ddl string
	if !rows.Next() || rows.Scan(&name, &ddl) != nil {
		t.Fatal("SHOW CREATE TABLE returned nothing")
	}
	rows.Close()
	for _, want := range []string{
		"`id` int NOT NULL,",
		"`e` enum('Yes','No') NOT NULL DEFAULT 'No',",
		"`v` tinyint NOT NULL DEFAULT '0',",
		"`flag` tinyint(1) DEFAULT NULL,",
		"`c` char(1) DEFAULT NULL,",
		"`f` float NOT NULL DEFAULT '0',",
		"`u` binary(4) NOT NULL DEFAULT '\\0\\0\\0\\0',",
		"DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, ddl)
		}
	}
	got := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return strings.Join(out, ",")
	}
	if g := got("SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ec' AND COLUMN_NAME IN ('id', 'e') ORDER BY ORDINAL_POSITION"); g != "int,enum('Yes','No')" {
		t.Errorf("COLUMN_TYPE = %s", g)
	}
	if g := got("SELECT HEX(u) FROM ec ORDER BY id"); g != "00000000,61620000" {
		t.Errorf("HEX(u) = %s", g)
	}
	if g := got("SELECT id FROM ec WHERE u = '\\0\\0\\0\\0'"); g != "1" {
		t.Errorf("u = zero bytes: %s", g)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ec (id, u) VALUES (3, 'abcde')"); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("five bytes into BINARY(4): %v", err)
	}
}
