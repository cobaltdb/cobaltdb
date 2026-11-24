package integration

import "testing"

// Date arithmetic with INTERVAL shows MySQL 8.4's fractional digits: a
// DATE/DATETIME/TIMESTAMP operand keeps the larger of its and the
// interval's decimals (6 for MICROSECOND units, the amount's decimals for
// SECOND: a string's are 6, 1.5's one), and a string operand gives six
// digits when the result has microseconds and none otherwise.
func TestIntervalResultFractionDigits(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE fz (id INT PRIMARY KEY, dt DATETIME(3), d0 DATETIME, d DATE)")
	mustExec(t, db, ctx, "INSERT INTO fz VALUES (1, '2024-01-01 00:00:00.123', '2024-01-01 00:00:00', '2024-01-01')")
	for _, tc := range []struct{ expr, want string }{
		{"dt + INTERVAL '1.5' SECOND", "2024-01-01 00:00:01.623000"},
		{"dt + INTERVAL 1.5 SECOND", "2024-01-01 00:00:01.623"},
		{"dt + INTERVAL '1' SECOND", "2024-01-01 00:00:01.123000"},
		{"dt + INTERVAL 1 DAY", "2024-01-02 00:00:00.123"},
		{"d0 + INTERVAL 1.5 SECOND", "2024-01-01 00:00:01.5"},
		{"d0 + INTERVAL '1' SECOND", "2024-01-01 00:00:01.000000"},
		{"d0 + INTERVAL 1.25 SECOND", "2024-01-01 00:00:01.25"},
		{"d + INTERVAL 1.5 SECOND", "2024-01-01 00:00:01.5"},
		{"DATE_ADD(dt, INTERVAL '1:2' MINUTE_SECOND)", "2024-01-01 00:01:02.123"},
		{"DATE_SUB(d0, INTERVAL 5 MICROSECOND)", "2023-12-31 23:59:59.999995"},
		{"'2024-01-01 00:00:00.123' + INTERVAL 1 SECOND", "2024-01-01 00:00:01.123000"},
		{"'2024-01-01 00:00:00.000' + INTERVAL 1 DAY", "2024-01-02 00:00:00"},
		{"'2024-01-01' + INTERVAL '1.25' SECOND", "2024-01-01 00:00:01.250000"},
		{"CAST('2024-01-01' AS DATETIME(2)) + INTERVAL 1.5 SECOND", "2024-01-01 00:00:01.50"},
		{"TIMESTAMPADD(MINUTE, 90, dt)", "2024-01-01 01:30:00.123"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr+" FROM fz"); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
}
