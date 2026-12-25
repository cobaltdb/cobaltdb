package engine

import "testing"

// CAST of a text to SIGNED/UNSIGNED gives MySQL 8.4's conditions for its
// leading integer: 1105 for a negative one to UNSIGNED and one past
// BIGINT to SIGNED, 1292 past 64 bits; ADDTIME of a literal is read as
// its text there.
func TestCastIntegerTextConditions(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CAST('-5' AS UNSIGNED), CAST('18446744073709551615' AS SIGNED), CAST('99999999999999999999' AS UNSIGNED), CAST(ADDTIME('10:00:00', 1) AS SIGNED), ADDTIME('10:00:00', 1) + 0"
	if got, want := queryRowsText(t, db, ctx, q), "18446744073709551611,-1,18446744073709551615,10,100001"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	want := "Warning,0,Cast to unsigned converted negative integer to its positive complement" +
		" Warning,0,Cast to signed converted positive out-of-range integer to its negative complement" +
		" Warning,0,Truncated incorrect INTEGER value: '99999999999999999999'" +
		" Warning,0,Truncated incorrect INTEGER value: '10:00:01'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE cu (u BIGINT UNSIGNED)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO cu VALUES (CAST('-5' AS UNSIGNED))"); err != nil {
		t.Errorf("strict INSERT: 1105 is a warning, got %v", err)
	}
}
