package engine

import "testing"

// BINARY x is a binary string, as MySQL 8.4 types it: string functions
// work on its bytes, LIKE matches bytes, CHARSET()/COLLATION() are
// 'binary' (also of hex literals and CAST AS BINARY), and SOUNDEX skips
// its bytes past ASCII.
func TestBinaryOperatorIsBinaryString(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT HEX(LEFT(BINARY 'ßtest', 1)), CHAR_LENGTH(BINARY 'ß'), CHARSET(BINARY 'a'), COLLATION(BINARY 'a'), " +
		"BINARY 'ß' LIKE '_', 'ß' LIKE BINARY '__', HEX(SOUNDEX(BINARY 'ßtest')), CHARSET(CAST('a' AS BINARY)), " +
		"COLLATION(0x61), CHARSET('a'), BINARY 'a%' LIKE 'a|%' ESCAPE '|', BINARY 'aB' LIKE 'ab'"
	if got, want := queryRowsText(t, db, ctx, q), "C3,2,binary,binary,false,true,54323330,binary,binary,utf8mb4,true,false"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for _, s := range []string{
		"CREATE TABLE lb (id INT PRIMARY KEY, s VARCHAR(20), b BLOB, KEY(s))",
		"INSERT INTO lb VALUES (1, 'Abc', 'ßa'), (2, 'abc', 'a'), (3, 'ßx', 'x')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]string{
		"SELECT id FROM lb WHERE s LIKE BINARY 'Ab%'": "1",
		"SELECT id FROM lb WHERE s LIKE BINARY '_x'":  "",
		"SELECT id FROM lb WHERE b LIKE '__a'":        "1",
		"SELECT CHARSET(b) FROM lb WHERE id = 1":      "binary",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	if _, err := db.Query(ctx, "SELECT 'ax' REGEXP BINARY 'x'"); err == nil {
		t.Error("REGEXP BINARY next to a character string: want 3995")
	}
}
