package query

import (
	"math"
	"testing"
)

// TestOrdinalPosition pins which GROUP BY / ORDER BY numbers are column
// positions: unsigned integer literals as written, nothing else (#52).
func TestOrdinalPosition(t *testing.T) {
	for _, tc := range []struct {
		item string
		pos  int
		ok   bool
	}{
		{"1", 1, true}, {"01", 1, true}, {"+1", 1, true}, {"(1)", 1, true}, {"3", 3, true}, {"0", 0, true},
		{"99999999999999999999", math.MaxInt, true},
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
	// Numbers without written text (substituted values) are no positions.
	if _, ok := OrdinalPosition(&NumberLiteral{Value: 2}); ok {
		t.Error("a number without text is a position")
	}
}
