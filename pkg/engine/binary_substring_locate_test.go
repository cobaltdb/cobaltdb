package engine

import (
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// INSTR, LOCATE and POSITION convert a binary substring to the searched
// text's character set and search under its collation, as MySQL 8.4
// does (LOCATE(0x62, 'ABC') is 2), while a binary string searched
// compares bytes; a substring that is no UTF-8 is MySQL's 3854.
func TestBinarySubstringSearchesTextCollation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		"CREATE TABLE lc (c VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, b VARCHAR(10) COLLATE utf8mb4_bin, v VARBINARY(10))",
		"INSERT INTO lc VALUES ('ABC', 'ABC', 'b')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT LOCATE(0x62, 'ABC'), INSTR('ABC', 0x62), POSITION(0x62 IN 'ABC'), LOCATE(UNHEX('62'), 'ABC'), LOCATE(0x41, 'ÄbA')": "2,2,2,2,3",
		"SELECT LOCATE('b', 0x414243), INSTR(0x414243, 'b'), LOCATE('é', 0x78C3A9), LOCATE('É', 0x78C3A9)":                         "0,0,2,0",
		"SELECT LOCATE(v, c), LOCATE(v, b), INSTR(c, v), LOCATE(v, 'ABC'), LOCATE('B', v) FROM lc":                                 "2,0,2,2,0",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT LOCATE(0xE9, 'xé')":        `\xE9`,
		"SELECT LOCATE(0x61E9, c) FROM lc": `a\xE9`,
		"SELECT INSTR('x', 0x0AE9)":        `\x0A\xE9`,
		// A binary argument of these functions is converted to their
		// text subject's character set too.
		"SELECT REPLACE('abc', 'b', 0xFF)":         `\xFF`,
		"SELECT SUBSTRING_INDEX('a,b', 0x61FF, 1)": `a\xFF`,
		"SELECT LPAD('a', 3, 0xFF)":                `\xFF`,
		"SELECT INSERT('abc', 1, 1, X'E282')":      `\xE2\x82`,
		"SELECT TRIM(LEADING 0xFF FROM 'abc')":     `\xFF`,
		"SELECT REPLACE('12', 0x61FF62, NULL)":     `a\xFFb`,
		"SELECT QUOTE(0x61FF62)":                   `a\xFFb`,
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		var conv *query.StringConversionError
		if !errors.As(err, &conv) || conv.Value != want {
			t.Errorf("%s: err = %v, want 3854 for '%s'", q, err, want)
		}
	}
	// A string function of a number has the connection's collation, so
	// matching it with a binary pattern is 3995, as LOWER(5) is.
	for _, q := range []string{"SELECT LOWER(ORD('a')) REGEXP 0x61", "SELECT UPPER(LENGTH('ab') + 1) REGEXP 0x61"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		var mismatch *query.CharsetMismatchError
		if !errors.As(err, &mismatch) {
			t.Errorf("%s: err = %v, want 3995", q, err)
		}
	}
	// A binary subject keeps a binary result, a valid substring converts.
	if got, want := queryRowsText(t, db, ctx, "SELECT REPLACE('abc', 0x62, 'x'), HEX(REPLACE(0x61FF, 'a', 'b')), REPLACE('a', NULL, 0xFF) IS NULL"), "axc,62FF,true"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	// A search over a binary string gives a number MySQL converts as a
	// binary string in string functions.
	if got, want := queryRowsText(t, db, ctx, "SELECT HEX(INSERT(LOCATE(0xC3, 0xE2), 1, 1, 0xFF)), HEX(REPLACE(INSTR(0xE2, 0xC3), 0xFF, 'a')), CHARSET(CONCAT(FIELD(0xC3, 'x'), 'a')), CHARSET(CONCAT(INSTR('x', 0xC3), 'a')), LOCATE(0xC3, 0xE2) REGEXP '0'"), "FF,30,binary,utf8mb4,true"; got != want {
		t.Errorf("binary search numbers: got %q, want %q", got, want)
	}
	if _, err := db.Query(ctx, "SELECT INSERT(LOCATE(0xC3, 'x'), 1, 1, 0xFF)"); err == nil {
		t.Errorf("INSERT(LOCATE(0xC3, 'x'), 1, 1, 0xFF): want 3854")
	}
	// ORD of a binary string is its first byte.
	if got, want := queryRowsText(t, db, ctx, "SELECT ORD(0xC3A7), ORD(_binary 'ç'), ORD('ç'), ORD(UNHEX('FF'))"), "195,195,50087,255"; got != want {
		t.Errorf("ORD: got %q, want %q", got, want)
	}
}
