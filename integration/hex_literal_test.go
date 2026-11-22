package integration

import "testing"

// 0x literals were read as numbers, so a BLOB written the way mysqldump
// --hex-blob writes it (0x0102FF) was stored as the number 66303 and a
// restore corrupted every binary value; literals over 8 bytes failed to
// parse. A hex literal (0x.., x'..', b'..') is a binary string now, read
// as an unsigned number by arithmetic, numeric columns, comparisons with
// numbers and numeric CASTs, as in MySQL.
func TestHexLiterals(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE b (id INT PRIMARY KEY, d BLOB, t VARCHAR(10), n INT, r DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (1, 0x0102FF, 0x4142, 0x10, x'0A')")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (0x02, 0x00000000000000000000000000000001, 0x61, 0x0, 0x1)")
	mustExec(t, db, ctx, "INSERT INTO b (id, d, t, n) VALUES (3, X'00FF', b'01000001', 0xF)")
	mustExec(t, db, ctx, "CREATE TABLE dflt (id INT PRIMARY KEY, d BLOB DEFAULT 0x00FF, n INT DEFAULT 0x10)")
	mustExec(t, db, ctx, "INSERT INTO dflt (id) VALUES (1)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"stored", "SELECT id, HEX(d), LENGTH(d), t, n, r FROM b ORDER BY id", "1|0102FF|3|AB|16|10;2|00000000000000000000000000000001|16|a|0|1;3|00FF|2|A|15|NULL"},
		{"int key from hex", "SELECT t FROM b WHERE id = 2", "a"},
		{"compare number", "SELECT id FROM b WHERE n = 0x0F", "3"},
		{"compare bytes", "SELECT id FROM b WHERE d = 0x0102FF", "1"},
		{"expressions", "SELECT 0x41 + 1, CONCAT(0x41, 'b'), 0x4142 = 'AB', HEX(0xABCDEF0123456789AB), -0x10, 0xF & 0x3, 0x41 = 65", "66|Ab|true|ABCDEF0123456789AB|-16|3|true"},
		{"cast", "SELECT CAST(0x41 AS UNSIGNED), CAST(0x41 AS CHAR), x'41' + 0", "65|A|65"},
		{"defaults", "SELECT HEX(d), n FROM dflt", "00FF|16"},
	})
	mustExec(t, db, ctx, "UPDATE b SET n = 0x20, d = 0xCAFE WHERE id = 1")
	if got := rowsToStr(t, db, ctx, "SELECT HEX(d), n FROM b WHERE id = 1"); got != "CAFE|32" {
		t.Fatalf("update: %s", got)
	}
}

// Binary columns were declared to MySQL clients as UTF-8 text, so drivers
// decoded their bytes as text and mysqldump --hex-blob wrote them as
// quoted strings. Their results now carry binary hints (sent with the
// binary character set): the BLOB type's own, VARBINARY(n) for VARBINARY.
func TestBinaryColumnsDeclaredAsBlob(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE b (id INT PRIMARY KEY, d LONGBLOB, v VARBINARY(8), t TEXT)")
	mustExec(t, db, ctx, "INSERT INTO b VALUES (1, 0x00FF, 0xDEAD, 'x')")
	rows, err := db.Query(ctx, "SELECT d, v, t FROM b")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if got := rows.ColumnTypeHints(); len(got) != 3 || got[0] != "LONGBLOB" || got[1] != "VARBINARY(8)" || got[2] == "BLOB" {
		t.Fatalf("hints: %q", got)
	}
}

// IS TRUE/FALSE read a hex literal as a string (0x41 IS TRUE was false),
// and BETWEEN and IN lists compared it with numbers as a string. MySQL
// reads it as its number in a condition and next to numbers.
func TestHexLiteralNumericPredicates(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"is true", "SELECT 0x41 IS TRUE, 0x00 IS TRUE, 0x41 IS FALSE, 0x41 IS NOT TRUE, 0x41 IS NOT FALSE", "true|false|false|false|true"},
		{"between", "SELECT 0x41 BETWEEN 1 AND 100, 0x41 BETWEEN 'A' AND 'B', 5 BETWEEN 0x01 AND 0x41, 'A' BETWEEN 0x41 AND 0x42", "true|true|true|true"},
		{"in", "SELECT 0x41 IN (65, 1), 0x41 IN ('A'), 65 IN (0x41, 2), 'A' IN (0x41), 0x41 IN (65, NULL), 0x41 NOT IN (1, 2)", "true|true|true|true|true|true"},
	})
}
