package engine

import "testing"

// Bit operators read IF/CASE through the chosen branch, as MySQL 8.4's
// val_int does; binary strings still work bytewise.
func TestBitOperatorsReadChosenBranch(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT IF(1, -0.75, 'x') << 0, CASE WHEN 1 THEN 2.5 ELSE 'x' END & 7, IF(1, CURDATE(), 'x') | 0 > 20000000, " +
		"IF(1, 0x41, 'x') | 0, HEX(IF(1, 'ab', CAST('x' AS BINARY)) | CAST('zz' AS BINARY)), IF(0, 1, 'abc') | 0"
	if got, want := queryRowsText(t, db, ctx, q), "18446744073709551615,3,true,65,7B7A,0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
