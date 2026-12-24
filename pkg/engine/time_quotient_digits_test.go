package engine

import "testing"

// TIMEDIFF, MAKETIME and SEC_TO_TIME read a DECIMAL quotient at
// microseconds and cut their result to its digits, while TIME() rounds to
// the scale, as MySQL 8.4 does.
func TestTimeFunctionsOfQuotients(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT TIME(2/3), TIMEDIFF(2/3, 0), MAKETIME(0, 0, 2/3), SEC_TO_TIME(2/3), " +
		"TIMEDIFF('00:00:01.99999', 1/3), TIMEDIFF(1/3, '00:00:01'), MAKETIME(1, 2, 10/7)"
	want := "00:00:00.6667,00:00:00.6666,00:00:00.6666,00:00:00.6666,00:00:01.66665,-00:00:00.6666,01:02:01.4285"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
