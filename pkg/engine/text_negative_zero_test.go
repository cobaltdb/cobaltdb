package engine

import "testing"

// Text read as a number is a DOUBLE whose zero keeps its sign, as in
// MySQL 8.4: 'a' * -1 is -0.
func TestTextArithmeticNegativeZero(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CONCAT('a' * -1), CONCAT(-1 * 'a'), CONCAT('-0x' * 1), CONCAT(TRUNCATE('-00:00:04.0000', -1)), CONCAT('-0x' + 0), CONCAT('a' * 1)"
	if got, want := queryRowsText(t, db, ctx, q), "-0,-0,-0,-0,0,0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
