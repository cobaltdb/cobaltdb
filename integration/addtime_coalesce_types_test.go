package integration

import (
	"context"
	"testing"
)

// TestAddTimeFractionAndCoalesceString pins MySQL 8.4's results:
// ADDTIME/SUBTIME keep the fractional digits of the wider argument
// (a DATETIME(3) column plus '01:00:00' prints .000; a TIME(2) .00), and
// COALESCE of a DATE, a DATETIME and a string is a string, so its DATE
// values print as dates (they read with a midnight time).
func TestAddTimeFractionAndCoalesceString(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE at1 (id INT PRIMARY KEY, ts DATETIME(3), t TIME(2), dt DATETIME, d DATE)")
	mustExec(t, db, ctx, "INSERT INTO at1 VALUES (1, '2024-01-01 12:00:00', '01:00:00', '2024-01-01 12:00:00', '2024-02-29'), (2, NULL, NULL, NULL, NULL)")
	cases := []struct{ q, want string }{
		{"SELECT ADDTIME(ts, '01:00:00'), SUBTIME(ts, '1 01:00:00') FROM at1 WHERE id = 1", "2024-01-01 13:00:00.000|2023-12-31 11:00:00.000"},
		{"SELECT ADDTIME(dt, '00:00:00.5'), ADDTIME(dt, '01:00:00') FROM at1 WHERE id = 1", "2024-01-01 12:00:00.5|2024-01-01 13:00:00"},
		{"SELECT ADDTIME(t, '01:00:00'), SUBTIME(t, '00:00:01.123') FROM at1 WHERE id = 1", "02:00:00.00|00:59:58.877"},
		{"SELECT COALESCE(d, ts, 'x') FROM at1 ORDER BY id", "2024-02-29;x"},
		{"SELECT COALESCE(d, ts) FROM at1 WHERE id = 1", "2024-02-29 00:00:00.000"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
