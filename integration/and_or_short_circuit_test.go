package integration

import "testing"

// AND and OR do not evaluate their right operand when the left decides the
// result, as in MySQL: 0 AND EXP(2024) is 0 and 1 OR EXP(2024) is 1, while
// NULL AND EXP(2024) still evaluates it. Both operands were evaluated, so
// such expressions failed with an out-of-range error.
func TestAndOrShortCircuit(t *testing.T) {
	db, ctx := p2db(t)
	want := "false|true|false|false|false|true|NULL|false|true"
	got := rowsToStr(t, db, ctx, "SELECT 0 AND EXP(2024), 1 OR EXP(2024), ROUND(FALSE) AND EXP(2024), (1 = 2) AND EXP(2024), 'abc' AND EXP(2024), NULL OR 1, 0 OR NULL, NULL AND 0, 2 AND 3")
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if _, err := db.Query(ctx, "SELECT NULL AND EXP(2024)"); err == nil {
		t.Fatal("NULL AND EXP(2024) did not evaluate EXP")
	}
	mustExec(t, db, ctx, "CREATE TABLE sc (a INT)")
	mustExec(t, db, ctx, "INSERT INTO sc VALUES (1), (2)")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM sc WHERE a < 0 AND EXP(a * 2000)"); got != "0" {
		t.Fatalf("WHERE: %q", got)
	}
}
