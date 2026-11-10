package query

import "testing"

// PHP sends binary values unescaped inside string literals (OpenEMR
// compares a BINARY(16) uuid with '<16 NUL bytes>'); MySQL reads NUL bytes
// there as part of the literal, while the lexer ended the string at the
// first NUL and failed with "unterminated string literal".
func TestNULBytesInsideStringLiteral(t *testing.T) {
	stmt, err := Parse("SELECT 'a\x00\x00b' FROM t WHERE u = '\x00\x00'")
	if err != nil {
		t.Fatal(err)
	}
	sel := stmt.(*SelectStmt)
	if got := sel.Columns[0].(*StringLiteral).Value; got != "a\x00\x00b" {
		t.Fatalf("literal = %q", got)
	}
	if _, err := Parse("SELECT 'abc\x00"); err == nil {
		t.Fatal("unterminated literal accepted")
	}
	if _, err := Parse("SELECT 1\x00"); err == nil {
		t.Fatal("NUL outside a literal accepted")
	}
}
