package integration

import (
	"strings"
	"testing"
)

// ROUND/TRUNCATE/FLOOR/CEIL/ABS of a BIGINT UNSIGNED value past BIGINT
// are exact, as in MySQL 8.4: ROUND(18446744073709551615) was
// -9223372036854776000 (through float64 and back to int64). Also
// MICROSECOND of a number reads it as a TIME (MICROSECOND(0.1) is 100000).
func TestUnsignedMathFunctionsAreExact(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE u (id INT PRIMARY KEY, v BIGINT UNSIGNED)")
	mustExec(t, db, ctx, "INSERT INTO u VALUES (1, 18446744073709551615), (2, 18446744073709551606), (3, 42)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT ROUND(v), FLOOR(v), CEIL(v), ABS(v), TRUNCATE(v, 2) FROM u WHERE id = 1", "18446744073709551615|18446744073709551615|18446744073709551615|18446744073709551615|18446744073709551615"},
		{"SELECT ROUND(v, -1), TRUNCATE(v, -2), ROUND(v, -20) FROM u WHERE id = 2", "18446744073709551610|18446744073709551600|0"},
		{"SELECT ROUND(v, -1), ROUND(v) FROM u WHERE id = 3", "40|42"},
		{"SELECT MICROSECOND(0.1), MICROSECOND(1.25), MICROSECOND(-1.5)", "100000|250000|500000"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT ROUND(v, -1) FROM u WHERE id = 1"); !strings.Contains(got, "BIGINT UNSIGNED value is out of range in 'round(18446744073709551615,-(1))'") {
		t.Fatalf("overflow: %q", got)
	}
}
