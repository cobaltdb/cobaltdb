package query

import "testing"

// An introduced hexadecimal literal is text in its character set, as in
// MySQL (`_utf8mb4 0xC3A7` is 'ç' and `_utf8mb4 0x31 + 1` is 2), while
// `_binary` keeps it binary; it used to stay a binary string, which the
// protocol typed binary (63) and never converted to the client's set.
func TestIntroducedHexLiteralIsText(t *testing.T) {
	cases := []struct {
		sql, want string
		hex       bool
	}{
		{"SELECT _utf8mb4 0xC3A7", "ç", false},
		{"SELECT _utf8mb4 X'C3A7'", "ç", false},
		{"SELECT _latin1 0xE7", "ç", false},
		{"SELECT _sjis 0x955C", "表", false},
		{"SELECT _utf8 0x41", "A", false},
		{"SELECT _binary 0xE7", "\xe7", false},  // a binary string, no hex literal
		{"SELECT _utf16 0x0061", "\x00a", true}, // the wide sets stay binary
		{"SELECT 0xC3A7", "ç", true},
		// CONVERT(hex USING cs) is a charset cast of the hex literal,
		// which reads its bytes in cs.
		{"SELECT CONVERT(0xC3A7 USING utf8mb4)", "ç", true},
		{"SELECT CONVERT(0xE7 USING latin1)", "\xe7", true},
		{"SELECT CONVERT(0xE7 USING binary)", "\xe7", true},
	}
	for _, c := range cases {
		stmt, err := Parse(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		col := stmt.(*SelectStmt).Columns[0]
		if cast, isCast := col.(*CastExpr); isCast && cast.Using {
			col = cast.Expr
		}
		s, ok := col.(*StringLiteral)
		if !ok || s.Value != c.want || s.Hex != c.hex {
			t.Errorf("%s = %#v, want %q hex=%v", c.sql, stmt.(*SelectStmt).Columns[0], c.want, c.hex)
		}
	}
}
