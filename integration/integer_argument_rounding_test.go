package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Integer parameters of string and rounding functions are read as MySQL
// 8.4's val_int reads them: a DECIMAL rounds half away from zero, a
// DOUBLE half to even, a string is its leading integer. They were
// truncated (LEFT('abcd', 1.5) was 'a', ELT(1.5, 'a', 'b') 'a') or, for
// some strings, rounded (MID('abcd', '2.5', 1) was 'c').
func TestIntegerArgumentRounding(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ expr, want string }{
		{"ELT(1.5, 'a', 'b')", "b"},
		{"LEFT('abcd', 1.5)", "ab"},
		{"RIGHT('abcd', 2.5)", "bcd"},
		{"SUBSTRING('abcd', 1.5, 1.5)", "bc"},
		{"REPEAT('x', 2.5)", "xxx"},
		{"LPAD('a', 2.5, 'x')", "xxa"},
		{"INSERT('abcd', 1.5, 1.5, 'X')", "aXd"},
		{"LOCATE('b', 'abcb', 2.5)", "4"},
		{"MID('abcd', '2.5', 1)", "b"},
		{"LEFT('abcd', '1.5')", "a"},
		{"SUBSTRING_INDEX('a.b.c', '.', 1.5)", "a.b"},
		{"MAKE_SET(1.5, 'a', 'b')", "b"},
		{"REPEAT('x', 0.5)", "x"},
		{"LEFT('abcd', -0.5)", ""},
		{"LEFT('abcd', 2.5e0)", "ab"},
		{"LEFT('abcd', 3.5e0)", "abcd"},
		{"ROUND(1.25, 1.5)", "1.25"},
		{"ROUND(12.345, -0.6)", "10"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+c.expr); got != c.want {
			t.Errorf("%s = %q, want %q", c.expr, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE ia (n DECIMAL(4,1), f DOUBLE, s VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO ia VALUES (1.5, 2.5, '2.7')")
	if got := rowsToStr(t, db, ctx, "SELECT LEFT('abcd', n), LEFT('abcd', f), LEFT('abcd', s), SUBSTRING('abcdef', f, n) FROM ia"); got != "ab|ab|ab|bc" {
		t.Errorf("column arguments: %s", got)
	}
}
