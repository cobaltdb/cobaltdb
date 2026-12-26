package engine

import "testing"

// MAKETIME checks the whole seconds before rounding the fraction to
// microseconds, so a carry moves into the minute (it was NULL), and one
// past 838:59:59 warns twice, as MySQL 8.4 does.
func TestMakeTimeSecondCarry(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT MAKETIME(0, 0, 59.9999999), MAKETIME(837, 59, 59.9999995), MAKETIME(0, 0, 59.9999999e0)," +
		" MAKETIME(0, 0, '59.9999999'), MAKETIME(0, 0, 59.99999949), MAKETIME(1, 2, 60.0), MAKETIME(1, 2, 59.99999951)"
	if got, want := queryRowsText(t, db, ctx, q), "00:01:00.000000,838:00:00.000000,00:01:00.000000,00:01:00.000000,00:00:59.999999,<nil>,01:03:00.000000"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	q = "SELECT MAKETIME(838, 59, 59.9999999), MAKETIME(-838, 59, 59.9999999e0), MAKETIME(838, 59, '59.9999999'), MAKETIME(838, 59, 59.5)"
	if got, want := queryRowsText(t, db, ctx, q), "838:59:59.000000,-838:59:59.000000,838:59:59.000000,838:59:59.0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	want := "Warning,0,Truncated incorrect time value: '838:59:59.999999'" +
		" Warning,0,Truncated incorrect time value: '838:59:59.9999999'" +
		" Warning,0,Truncated incorrect time value: '-838:59:59.999999'" +
		" Warning,0,Truncated incorrect time value: '-838:59:59.999999900'" +
		" Warning,0,Truncated incorrect time value: '838:59:59.999999'" +
		" Warning,0,Truncated incorrect time value: '838:59:59.999999900'" +
		" Warning,0,Truncated incorrect time value: '838:59:59.5'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
}
