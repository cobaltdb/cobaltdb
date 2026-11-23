package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// CREATE TABLE ... AS SELECT gives string expressions MySQL 8.4's column
// types: VARCHAR up to 512 characters, TEXT up to 65,535 bytes, LONGTEXT
// beyond (a TEXT column cut CONCAT(text_col, ...) at 64 KiB), and the
// binary counterparts for binary operands.
func TestCTASStringExpressionTypes(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE q (t TEXT, tt TINYTEXT, v1 VARCHAR(100), v2 VARCHAR(5000), b BLOB, vb VARBINARY(600))",
		"INSERT INTO q (t, v2) VALUES (REPEAT('a', 65535), 'z')",
		"CREATE TABLE c AS SELECT t, CONCAT(tt, tt) a1, CONCAT(tt, tt, tt) a2, LEFT(t, 20000) a4, UPPER(tt) a10, IFNULL(t, 'x') a11, " +
			"CONCAT(v1, v1, v1, v1, v1) a17, CONCAT(v2, 'x') a6, CONCAT(b, 'x') a18, CONCAT(vb) a19, CAST(t AS BINARY) a20, " +
			"CAST(v1 AS BINARY) a21, LEFT(vb, 10) a22, CONCAT(t, 'bc') a23 FROM q",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'c' ORDER BY ORDINAL_POSITION")
	if err != nil {
		t.Fatal(err)
	}
	var parts []string
	for rows.Next() {
		var n, ty, null string
		if err := rows.Scan(&n, &ty, &null); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, n+" "+ty+" "+null)
	}
	rows.Close()
	want := "t text YES,a1 varchar(510) YES,a2 text YES,a4 longtext YES,a10 varchar(255) YES,a11 longtext NO," +
		"a17 varchar(500) YES,a6 text YES,a18 longblob YES,a19 blob YES,a20 longblob YES," +
		"a21 varbinary(400) YES,a22 varbinary(10) YES,a23 longtext YES"
	if got := strings.Join(parts, ","); got != want {
		t.Errorf("columns =\n%s\nwant\n%s", got, want)
	}
	if got := rowsToStrEngine(t, db, "SELECT LENGTH(a23) FROM c"); got != "65537" {
		t.Errorf("LENGTH(a23) = %s, want 65537", got)
	}
}

func rowsToStrEngine(t *testing.T, db *DB, q string) string {
	t.Helper()
	rows, err := db.Query(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprint(v))
	}
	return strings.Join(out, ";")
}
