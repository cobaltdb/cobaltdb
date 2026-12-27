package engine

import "testing"

// SUBSTRING_INDEX, QUOTE, ELT, INSERT, REPEAT, REGEXP_REPLACE and
// MAKE_SET of a case-insensitive column keep its collation, so their
// comparisons fold as in MySQL (they compared byte-wise), and string
// functions of a JSON column are LONGTEXT in CREATE TABLE ... AS SELECT.
func TestLiteralStringFunctionsKeepColumnCollation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE lsf (id INT PRIMARY KEY, c CHAR(5) COLLATE utf8mb4_0900_ai_ci, j JSON)",
		`INSERT INTO lsf VALUES (1, 'ab', '{"a": 1}')`)
	got := queryRowsText(t, db, ctx, "SELECT SUBSTRING_INDEX(c, ',', 1) = 'AB', QUOTE(c) = '''AB''', ELT(1, c) = 'AB', INSERT(c, 1, 0, 'x') = 'XAB', REPEAT(c, 2) = 'ABAB', REGEXP_REPLACE(c, 'a', 'b') = 'BB', MAKE_SET(1, c) = 'AB' FROM lsf")
	if got != "true,true,true,true,true,true,true" {
		t.Errorf("folded comparisons %s", got)
	}
	execAll(t, db, ctx, "CREATE TABLE lsf2 AS SELECT UPPER(j) a, SUBSTR(j, 2) b, TRIM(j) c2 FROM lsf")
	if got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'lsf2' ORDER BY ORDINAL_POSITION"); got != "a,longtext b,longtext c2,longtext" {
		t.Errorf("CTAS columns %s", got)
	}
}
