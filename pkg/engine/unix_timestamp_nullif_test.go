package engine

import "testing"

// UNIX_TIMESTAMP of a date number with a fraction reads it as midnight
// (MySQL drops the fraction of a number naming only a date), while a
// date-time number keeps its fractional seconds; NULLIF compares like =,
// so a DATE expression against a string that is no date is 1525.
func TestUnixTimestampDateNumberAndNullifTemporal(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT UNIX_TIMESTAMP(20240101.5), UNIX_TIMESTAMP(20240101000000.5)":               "1704067200,1.7040672005e+09",
		"SELECT UNIX_TIMESTAMP(2.02401011e7), NULLIF('2024-01-31', LAST_DAY('2024-01-05'))": "1704067200,<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	queryFails(t, db, ctx, map[string]string{
		"SELECT NULLIF('abc', LAST_DAY('2024-01-01'))": "Incorrect DATE value: 'abc'",
		"SELECT NULLIF(CURDATE(), 'zz')":               "Incorrect DATE value: 'zz'",
	})
}
