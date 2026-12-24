package engine

import "testing"

// FROM_DAYS reads its argument as an integer parameter, an IF with a
// numeric function branch reads a temporal branch's number, and the zero
// date given as text is NULL under NO_ZERO_DATE, as in MySQL 8.4.
func TestFromDaysAndZeroDateText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT FROM_DAYS(730000.6), FROM_DAYS(TIME('10:29:59')), FROM_DAYS(DATE('2024-01-01')), " +
		"IF(1, ADDTIME('2024-02-29', 1e3), MOD(5, '12x')) / 1, DAY('0000-00-00'), QUARTER('0000-00-00 00:00:00'), DAY(0), DAY('2024-01-00')"
	if got, want := queryRowsText(t, db, ctx, q), "1998-09-04,0281-11-22,0000-00-00,3024,<nil>,<nil>,0,0"; got != want {
		t.Errorf("default sql_mode: got %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "SET sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT DAY('0000-00-00'), DATE_FORMAT('0000-00-00', '%Y')"), "0,0000"; got != want {
		t.Errorf("empty sql_mode: got %q, want %q", got, want)
	}
}
