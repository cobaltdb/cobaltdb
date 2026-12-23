package engine

import "testing"

// String functions count a binary string's bytes, as MySQL 8.4 does:
// UNHEX results, CAST AS BINARY, _binary literals and BINARY/VARBINARY/
// BLOB columns; a binary argument makes the call binary unless a text
// column (or, for LOCATE/INSTR/POSITION, text beyond ASCII) is the
// stronger argument. UPPER and LOWER leave binary strings alone.
func TestBinaryStringFunctionsCountBytes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE pb (id INT PRIMARY KEY, b VARBINARY(10), bl BLOB, s VARCHAR(10))",
		"INSERT INTO pb VALUES (1, 'éa', 'éa', 'éa')")
	for q, want := range map[string]string{
		"SELECT CHAR_LENGTH(UNHEX('C3A9')), HEX(LEFT(UNHEX('C3A9C3A9'), 1)), HEX(REVERSE(CAST('é' AS BINARY)))":               "2,C3,A9C3",
		"SELECT HEX(SUBSTRING(_binary'éé', 2)), LOCATE(UNHEX('A9'), UNHEX('C3A9')), HEX(LPAD(UNHEX('C3A9'), 3, 'é'))":         "A9C3A9,2,C3C3A9",
		"SELECT HEX(UPPER(UNHEX('C3A9'))), HEX(SUBSTRING_INDEX(UNHEX('C3A9C3A9'), UNHEX('A9'), 1))":                           "C3A9,C3",
		"SELECT HEX(INSERT(UNHEX('C3A9'), 2, 1, 'x')), LOCATE(UNHEX('61'), CONCAT('é', 'a')), CHAR_LENGTH('é')":               "C378,2,1",
		"SELECT CHAR_LENGTH(b), CHAR_LENGTH(bl), CHAR_LENGTH(s), HEX(LEFT(b, 1)), HEX(RIGHT(bl, 2)) FROM pb":                  "3,3,2,C3,A961",
		"SELECT LOCATE('a', b), LOCATE(0x61, s), INSTR(bl, 'a'), HEX(LPAD(s, 4, 0x2D)), LOCATE('a', UNHEX('C3A961')) FROM pb": "3,2,3,2D2DC3A961,3",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
