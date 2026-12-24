package engine

import "testing"

// CEIL/FLOOR of a DOUBLE or a string keep a negative zero, as MySQL 8.4
// prints it, while CEIL of a DECIMAL is the integer 0.
func TestFloorCeilNegativeZero(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CONCAT(CEIL(-0.75e0)), CONCAT(FLOOR(-0e0)), CONCAT(CEIL('-0.2')), CONCAT(CEIL(IF(1, -0.75, 'x'))), CONCAT(CEIL(-0.2)), CONCAT(CEIL(-1.5))"
	if got, want := queryRowsText(t, db, ctx, q), "-0,-0,-0,-0,0,-1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
