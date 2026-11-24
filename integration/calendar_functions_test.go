package integration

import (
	"strings"
	"testing"
)

// Calendar functions as MySQL 8.4 computes them: PERIOD_ADD/PERIOD_DIFF
// refuse periods with a zero or out-of-range month (1210) and round their
// arguments; FIELD compares as numbers once an argument is a number;
// TIME_FORMAT writes zero date parts and is NULL for names and week or day
// numbers; year 0 is no leap year (TO_DAYS, weekdays, February 29);
// QUARTER and HOUR read zero dates; a date number with a zero part has
// its parts; a number past TIME's range is a date-time when long enough.
func TestCalendarFunctionsFollowMySQL(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, tc := range []struct{ expr, want string }{
		{"PERIOD_ADD(202401, 1.5)", "202403"},
		{"PERIOD_DIFF(202401.6, 202401)", "1"},
		{"PERIOD_DIFF(1000001, 1)", "96000"},
		{"PERIOD_ADD(200001, -23999)", "200002"},
		{"PERIOD_ADD(200001, -24001)", "6148914691236517176"},
		{"PERIOD_ADD(202401, NULL)", "NULL"},
		{"FIELD(2, '1', '2x', 2)", "2"},
		{"FIELD('a', 0)", "1"},
		{"FIELD('1e0', 1)", "1"},
		{"FIELD('b', 'a', NULL, 'b')", "3"},
		{"TIME_FORMAT('10:00', '%Y-%m-%d %c %e %H')", "0000-00-00 0 0 10"},
		{"TIME_FORMAT('10:00', '%M')", "NULL"},
		{"TIME_FORMAT('10:00', '%j')", "NULL"},
		{"TO_DAYS('0000-01-01')", "1"},
		{"TO_DAYS('0000-02-29')", "NULL"},
		{"TO_SECONDS('0000-01-01 00:00:01')", "86401"},
		{"DAYOFYEAR('0000-03-01')", "60"},
		{"DAYOFWEEK('0000-01-01')", "1"},
		{"DATE_FORMAT('0000-01-05', '%a %W %w')", "Thu Thursday 4"},
		{"DATEDIFF('0000-03-01', '0000-01-01')", "59"},
		{"LAST_DAY('0000-02-01')", "0000-02-28"},
		{"LAST_DAY('2024-02-10')", "2024-02-29"},
		{"QUARTER('2024-00-05')", "0"},
		{"HOUR('0000-00-00 10:00:00')", "10"},
		{"YEAR(0)", "0"},
		{"YEAR(20240005)", "2024"},
		{"DATE(0)", "NULL"},
		{"HOUR(20240501101112)", "10"},
		{"HOUR('20240501101112')", "10"},
		{"HOUR(8395959)", "NULL"},
		{"HOUR(20240500101112)", "NULL"},
		{"TIME_TO_SEC(20240501101112.5)", "36672"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
	for _, q := range []string{
		"SELECT PERIOD_ADD(202413, 1)", "SELECT PERIOD_ADD(202400, 1)",
		"SELECT PERIOD_ADD(0, 5)", "SELECT PERIOD_DIFF(200001, 0)",
	} {
		got := rowsToStr(t, db, ctx, q)
		if !strings.Contains(got, "Incorrect arguments to period_") {
			t.Errorf("%s = %q, want Incorrect arguments", q, got)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE cal_enum (id INT PRIMARY KEY, st ENUM('new', 'paid', 'sent'), d DATE)")
	mustExec(t, db, ctx, "INSERT INTO cal_enum VALUES (1, 'paid', '2024-01-01')")
	if got := rowsToStr(t, db, ctx, "SELECT FIELD(st, 2), FIELD(st, 'paid') FROM cal_enum"); got != "1|1" {
		t.Errorf("FIELD over ENUM = %q, want 1|1", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO cal_enum VALUES (2, 'new', '0000-02-29')"); err == nil {
		t.Errorf("'0000-02-29' was stored; MySQL's year 0 has no February 29")
	}
}
