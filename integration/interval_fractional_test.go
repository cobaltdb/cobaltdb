package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestIntervalArithmeticOnFractionalDatetimes pins MySQL 8.4's results:
// `col + INTERVAL n unit` of a DATETIME(fsp)/TIMESTAMP(fsp) column with
// fractional seconds was NULL (the column became its number,
// 20240501100000.123, before the INTERVAL applied), and the result keeps
// the value's fractional digits; UNIX_TIMESTAMP of such a column keeps them.
func TestIntervalArithmeticOnFractionalDatetimes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE fi (id INT PRIMARY KEY, a DATETIME(3), b DATETIME, c DATE, d TIMESTAMP(6))")
	mustExec(t, db, ctx, "INSERT INTO fi VALUES (1, '2024-05-01 10:00:00.123', '2024-05-01 10:00:00', '2024-05-01', '2024-05-01 10:00:00.5')")
	cases := []struct{ q, want string }{
		{"SELECT a + INTERVAL 1 DAY FROM fi", "2024-05-02 10:00:00.123"},
		{"SELECT a - INTERVAL 1 SECOND FROM fi", "2024-05-01 09:59:59.123"},
		{"SELECT INTERVAL 1 DAY + a FROM fi", "2024-05-02 10:00:00.123"},
		{"SELECT a + INTERVAL 1 MICROSECOND FROM fi", "2024-05-01 10:00:00.123001"},
		{"SELECT d + INTERVAL 1 MONTH FROM fi", "2024-06-01 10:00:00.500000"},
		{"SELECT CAST('2024-05-01 10:00:00.123' AS DATETIME(3)) + INTERVAL 1 DAY", "2024-05-02 10:00:00.123"},
		{"SELECT b + INTERVAL 1 DAY FROM fi", "2024-05-02 10:00:00"},
		{"SELECT c + INTERVAL 1 DAY FROM fi", "2024-05-02"},
		{"SELECT c + INTERVAL 1 HOUR FROM fi", "2024-05-01 01:00:00"},
		{"SELECT id FROM fi WHERE a < NOW() - INTERVAL 1 DAY", "1"},
		{"SELECT UNIX_TIMESTAMP(a) FROM fi", "1.714557600123e+09"},
		{"SELECT UNIX_TIMESTAMP(b) FROM fi", "1714557600"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
