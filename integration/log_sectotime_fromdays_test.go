package integration

import "testing"

// LOG(b, NULL) is NULL (it was LOG(b)), SEC_TO_TIME of a DECIMAL keeps its
// scale (SEC_TO_TIME(1.0000) is 00:00:01.0000), and FROM_DAYS reads text
// by its leading integer (FROM_DAYS('739000x') is 2023-04-25), as in MySQL
// 8.4.
func TestLogSecToTimeFromDays(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE st (d DECIMAL(8,3))")
	mustExec(t, db, ctx, "INSERT INTO st VALUES (90.5)")
	want := "NULL|3|2023-04-25|0000-00-00|00:00:01.0000|-00:00:03.250|00:00:05|00:01:30.500"
	got := rowsToStr(t, db, ctx, `SELECT LOG(3.14159, NULL), LOG(2, 8), FROM_DAYS('739000x'), FROM_DAYS('12x'),
		SEC_TO_TIME(1.0000), SEC_TO_TIME(-3.250), SEC_TO_TIME(5), SEC_TO_TIME(d) FROM st`)
	if got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}
