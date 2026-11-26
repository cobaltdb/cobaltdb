package integration

import "testing"

// A BIGINT UNSIGNED value past BIGINT given to a TIME function or CAST
// AS TIME is read as a signed integer, as MySQL's val_int reads it:
// 18446744073709551615 is -1, so TIME() of it is -00:00:01 (these were
// NULL).
func TestUnsignedTimeArguments(t *testing.T) {
	db, ctx := p2db(t)
	if got, want := rowsToStr(t, db, ctx, "SELECT TIME(18446744073709551615), HOUR(18446744073709551615), "+
		"ADDTIME('10:00:00', 18446744073709551614), TIMEDIFF(18446744073709551000, 0), "+
		"TIME_TO_SEC(18446744073709551615), ADDTIME('10:00:00', 9223372036854775808), SECOND(18446744073709551615), "+
		"ADDTIME(CAST(-1 AS UNSIGNED), '00:00:02'), CAST(18446744073709551615 AS TIME)"),
		"-00:00:01|0|09:59:58|-00:06:16|-1|NULL|1|00:00:01|-00:00:01"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
