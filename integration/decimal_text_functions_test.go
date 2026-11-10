package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// String functions and LIKE read a DECIMAL as its text with the scale, as
// MySQL does: LENGTH(1.50) is 4 and amt LIKE '%.50' matches 1.50. They
// saw the float (1.5), so LPAD, MD5, LEFT, REPLACE, QUOTE ... of money
// columns came out differently. HEX of a fraction rounds (HEX(1.5) = 2).
// Expected values are MySQL 8.4's.
func TestDecimalTextInStringFunctions(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE dt (id INT PRIMARY KEY, amt DECIMAL(8,2), q DECIMAL(5,0))",
		"INSERT INTO dt VALUES (1, 1.5, 7), (2, -0.25, 0), (3, 100, NULL)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT QUOTE(1.50), QUOTE(amt), LENGTH(amt), CHAR_LENGTH(amt) FROM dt ORDER BY id", "'1.50'|'1.50'|4|4;'1.50'|'-0.25'|5|5;'1.50'|'100.00'|6|6"},
		{"SELECT LEFT(amt, 3), RIGHT(amt, 2), SUBSTRING(amt, 2), LPAD(amt, 8, '*'), RPAD(amt, 7, '-') FROM dt ORDER BY id", "1.5|50|.50|****1.50|1.50---;-0.|25|0.25|***-0.25|-0.25--;100|00|00.00|**100.00|100.00-"},
		{"SELECT REPLACE(amt, '.', ','), REVERSE(amt), INSTR(amt, '.'), LOCATE('0', amt) FROM dt ORDER BY id", "1,50|05.1|2|4;-0,25|52.0-|3|2;100,00|00.001|4|2"},
		{"SELECT HEX(amt), MD5(amt), TO_BASE64(amt), ELT(1, amt) FROM dt ORDER BY id", "2|a6acbd7fe3dcc4f4328712278f6da218|MS41MA==|1.50;0|9de66d68e599af6c25f16d02ccd41830|LTAuMjU=|-0.25;64|a5d837f89cb372e64ad14d9011c3790e|MTAwLjAw|100.00"},
		{"SELECT id FROM dt WHERE amt LIKE '%.50' OR q LIKE '0'", "1;2"},
		{"SELECT LENGTH(1.50), LEFT(2.500, 4), QUOTE(-0.10), HEX(1.5), HEX(-1.5), HEX(2.4)", "4|2.50|'-0.10'|2|FFFFFFFFFFFFFFFE|2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}

// CREATE TABLE ... LIKE kept every text column's collation as declared, so
// SHOW CREATE TABLE of the copy printed CHARACTER SET/COLLATE for columns
// that only inherited the table's collation (MySQL leaves them out).
func TestCreateTableLikeKeepsInheritedCollations(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	opts.DefaultCollation = "utf8mb4_0900_ai_ci"
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE w (id INT PRIMARY KEY, d VARCHAR(5) DEFAULT 'x', b VARCHAR(5) COLLATE utf8mb4_bin)",
		"CREATE TABLE w3 LIKE w",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE w3")
	if !strings.Contains(got, "`d` varchar(5) DEFAULT 'x'") {
		t.Errorf("inherited collation written out: %s", got)
	}
	if !strings.Contains(got, "`b` varchar(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin") {
		t.Errorf("declared collation lost: %s", got)
	}
}
