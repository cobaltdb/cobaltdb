package query

import "testing"

// TestOrdinalPosition pins which GROUP BY / ORDER BY numbers are column
// positions: unsigned integer literals as written, nothing else (#52).
func TestOrdinalPosition(t *testing.T) {
	for _, tc := range []struct {
		item string
		pos  int
		ok   bool
	}{
		{"1", 1, true}, {"01", 1, true}, {"+1", 1, true}, {"(1)", 1, true}, {"3", 3, true}, {"0", 0, true},
		// Up to 18446744073709551615 a position, MySQL's low 32 bits of the
		// value (#56: 4294967297 is 1; a low half past 2147483647 or zero
		// names no column, 0); past it a DECIMAL constant (#408).
		{"2147483647", 2147483647, true}, {"2147483648", 0, true}, {"4294967296", 0, true},
		{"4294967297", 1, true}, {"4294967298", 2, true}, {"04294967298", 2, true},
		{"6442450945", 0, true}, {"8589934593", 1, true},
		{"9223372036854775807", 0, true}, {"9223372036854775808", 0, true}, {"9223372036854775809", 1, true},
		{"18446744069414584322", 2, true},
		{"18446744073709551614", 0, true}, {"18446744073709551615", 0, true}, {"018446744073709551615", 0, true},
		{"18446744073709551616", 0, false}, {"0018446744073709551616", 0, false},
		{"99999999999999999999", 0, false},
		{"1.0", 0, false}, {"1.", 0, false}, {"1.5", 0, false}, {"1e0", 0, false}, {"1E0", 0, false},
		{"10e-1", 0, false}, {".1e1", 0, false}, {"-1", 0, false}, {"-1.0", 0, false},
		{"'1'", 0, false}, {"0x1", 0, false}, {"TRUE", 0, false}, {"1 + 0", 0, false},
	} {
		st, err := Parse("SELECT g FROM t ORDER BY " + tc.item)
		if err != nil {
			t.Fatalf("%s: %v", tc.item, err)
		}
		e := st.(*SelectStmt).OrderBy[0].Expr
		pos, ok := OrdinalPosition(e)
		if pos != tc.pos || ok != tc.ok {
			t.Errorf("OrdinalPosition(%s) = %d, %v, want %d, %v", tc.item, pos, ok, tc.pos, tc.ok)
		}
		_, isNumber := e.(*NumberLiteral)
		if got, want := ConstantNumberItem(e), isNumber && !tc.ok; got != want {
			t.Errorf("ConstantNumberItem(%s) = %v, want %v", tc.item, got, want)
		}
	}
	// A position is named as written (sql_resolver.cc: full_name()).
	for item, want := range map[string]string{"03": "03", "00": "00", "+3": "3", "(3)": "3", "4294967296": "4294967296", "4294967298": "4294967298"} {
		st, err := Parse("SELECT g FROM t ORDER BY " + item)
		if err != nil {
			t.Fatalf("%s: %v", item, err)
		}
		if got := OrdinalName(st.(*SelectStmt).OrderBy[0].Expr); got != want {
			t.Errorf("OrdinalName(%s) = %q, want %q", item, got, want)
		}
	}
	// Numbers without written text (substituted values) are no positions.
	if _, ok := OrdinalPosition(&NumberLiteral{Value: 2}); ok {
		t.Error("a number without text is a position")
	}
}
