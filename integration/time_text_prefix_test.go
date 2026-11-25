package integration

import "testing"

// Time functions read a text's time up to trailing junk, as MySQL 8.4
// does (with a warning): TIME('10:30x') is 10:30:00, HOUR('1:2:3abc') 1,
// TIME_TO_SEC('5 x') 5; text without a leading time stays NULL; and
// DATE(FALSE) is NULL like DATE(0).
func TestTimeFunctionsReadTimePrefix(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT TIME('12x'), TIME('10:30x'), TIME('12.5x'), TIME('x12'), TIME('1:2')", "00:00:12|10:30:00|00:00:12.5|NULL|01:02:00"},
		{"SELECT HOUR('1:2:3abc'), MINUTE('10:30 pm'), SECOND('12.5x'), MINUTE('12x'), MINUTE('abc')", "1|30|12|0|NULL"},
		{"SELECT TIME_TO_SEC('5 x'), TIME_TO_SEC('12:00:00junk'), TIME_FORMAT('10:30x', '%H|%i')", "5|43200|10|30"},
		{"SELECT DATE(FALSE), DATE(0), DAY(FALSE), HOUR('2024-02-29 10:11:12')", "NULL|NULL|0|10"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
	// Writes stay strict: a TIME column refuses junk.
	mustExec(t, db, ctx, "CREATE TABLE tt (t TIME)")
	if _, err := db.Exec(ctx, "INSERT INTO tt VALUES ('10:30x')"); err == nil {
		t.Fatal("TIME column accepted '10:30x'")
	}
}

// ADDDATE/SUBDATE(d, n) are the INTERVAL n DAY forms: n rounds half away
// from zero (1.5 days was 1) and a text date-time keeps six fractional
// digits; SEC_TO_TIME clamps at 838:59:59 (it wrapped to 00:00:00); a TIME
// text has no exponent (TIME('12e5') was 120:00:00).
func TestAddDateDaysAndTimeRanges(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT ADDDATE('2024-01-01', 1.5), ADDDATE('2024-01-01', 1.4), ADDDATE('2024-01-01', -1.5), ADDDATE('2024-01-01', '2')", "2024-01-03|2024-01-02|2023-12-30|2024-01-03"},
		{"SELECT SUBDATE('2024-02-29 13:45:10.5', 1), ADDDATE(TIMESTAMP '2024-01-01 10:00:00.25', 1), ADDDATE('10:00:00', 1)", "2024-02-28 13:45:10.500000|2024-01-02 10:00:00.25|NULL"},
		{"SELECT SEC_TO_TIME(9223372036854775807), SEC_TO_TIME(-3020400), TIME('12e5'), MINUTE('12e'), TIME('12ex')", "838:59:59|-838:59:59|NULL|0|00:00:12"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
