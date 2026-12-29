package protocol

import "testing"

// A string function of NULL arguments is a binary string in MySQL (NULL
// has the binary character set): CHARSET() says so and a regular
// expression function refuses it with 3995, while a bare NULL, a NULL
// constant IFNULL/COALESCE fold to, or a NULL next to a string gives way.
// Results are MySQL 8.4's.
func TestMySQLNullStringFunctionCharset(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE nsc (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)")
	exec("INSERT INTO nsc VALUES (1, 'abc'), (2, 'xyz')")
	for _, c := range []struct{ q, want string }{
		{"SELECT CHARSET(LOWER(NULL)), CHARSET(LEFT(NULL, 2)), CHARSET(REPLACE(NULL, 'a', 'b')), CHARSET(LPAD(NULL, 2, 'x')), CHARSET(REPEAT(NULL, 2))", "binary|binary|binary|binary|binary"},
		{"SELECT CHARSET(CONCAT(LOWER(NULL), 'a')), CHARSET(CONCAT(NULL, 'a')), CHARSET(LPAD('a', 3, NULL))", "utf8mb4|utf8mb4|utf8mb4"},
		{"SELECT CHARSET(TRIM(BOTH NULL FROM 'a')), CHARSET(TRIM(LEADING 'a' FROM NULL))", "utf8mb4|binary"},
		{"SELECT REGEXP_SUBSTR(NULL, '.$'), REGEXP_SUBSTR(IFNULL(NULL, NULL), '.$'), REGEXP_LIKE(CONCAT(LOWER(NULL), 'a'), 'a')", "||"},
		{"SELECT id, TRIM(BOTH 'x' FROM s) = 'YZ' FROM nsc ORDER BY id", "1|0;2|1"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
	for _, q := range []string{
		"SELECT REGEXP_SUBSTR(LOWER(NULL), '.$')",
		"SELECT LOWER(NULL) REGEXP 'a'",
		"SELECT REGEXP_LIKE('a', SUBSTRING(NULL, 1))",
	} {
		fails(q, 3995)
	}
}

// GREATEST/LEAST of numbers and strings compare every argument as text
// under the strings' collation and return the winner's text: symbols and
// emoji sort before digits in utf8mb4_0900_ai_ci, not in general_ci.
// A binary literal that is no UTF-8 next to winning text is 3854 in IN,
// LIKE and BETWEEN as in a comparison. Results are MySQL 8.4's.
func TestMySQLMixedExtremeAndBinaryLiteralConversion(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
	if got, want := rowsOf("SELECT LEAST('€', 0), LEAST('💡', 0.5), GREATEST('😀', 0)"), "0|0.5|😀"; got != want {
		t.Errorf("general_ci: got %q, want %q", got, want)
	}
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	if got, want := rowsOf("SELECT LEAST('€', 0), LEAST('💡', 0.5), GREATEST('😀', 0), LEAST('a', 0), HEX(LEAST('💡', 0))"), "€|💡|0|0|F09F92A1"; got != want {
		t.Errorf("0900_ai_ci: got %q, want %q", got, want)
	}
	for _, q := range []string{
		"SELECT X'E282' < CONCAT(CAST('a' AS CHAR), 'b')",
		"SELECT X'E282' IN (CAST('a' AS CHAR))",
		"SELECT X'FF' LIKE CAST('a' AS CHAR)",
		"SELECT X'E282' BETWEEN CAST('a' AS CHAR) AND 'z'",
	} {
		fails(q, 3854)
	}
	if got, want := rowsOf("SELECT 0xE282 LIKE 'a', 0xE282 IN ('a'), 0xE282 BETWEEN 'a' AND 'b', CONCAT('a', 'b') = 0xE282"), "0|0|0|0"; got != want {
		t.Errorf("literals: got %q, want %q", got, want)
	}
}

// Regular expression charset rules found by fuzzing: a search function's
// number inside a string function is binary when the searched string is,
// REGEXP_REPLACE's LONGTEXT matches binary and character strings alike,
// Results are MySQL 8.4's.
func TestMySQLRegexpCharsetNestedAndConversionText(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	fails("SELECT REGEXP_INSTR(CONCAT(FIELD(0x61, 'a')), 'a')", 3995)
	fails("SELECT REGEXP_INSTR(INSERT(INSTR(0x61, 'a'), 1, 1, 'x'), 'a')", 3995)
	if got, want := rowsOf("SELECT REGEXP_INSTR(LOCATE(0x61, 0x61), 'a'), REGEXP_LIKE(REGEXP_REPLACE('a', 'a', 'b'), 0x62), REGEXP_LIKE(0x62, REGEXP_REPLACE('a', 'a', 'b'))"), "0|1|1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	fails("SELECT X'FFFFFFFFFFFFFF' = CAST('a' AS CHAR)", 3854)
}
