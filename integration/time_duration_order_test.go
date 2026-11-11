package integration

import "testing"

// TestTimeValuesCompareAsDurations pins MySQL's order of TIME values past
// 99 hours or negative: CAST('100:55:50' AS TIME) > CAST('24:00:00' AS
// TIME), ORDER BY, MIN/MAX and indexed ranges of a TIME column follow the
// durations. They compared as text, so '100:00:00' sorted before
// '24:00:00' and '-02:00:00' after '-01:00:00'. Results are MySQL 8.4's.
func TestTimeValuesCompareAsDurations(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE tt (id INT PRIMARY KEY, d TIME, KEY (d))",
		"INSERT INTO tt VALUES (1, '24:00:00'), (2, '100:55:50'), (3, '-02:00:00'), (4, '-01:00:00'), (5, '09:30:00'), (6, '838:59:59')",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT CAST('100:55:50' AS TIME) < CAST('24:00:00' AS TIME), CAST('100:55:50' AS TIME) > CAST('024:00:00' AS TIME)", "false|true"},
		{"SELECT id FROM tt ORDER BY d", "3;4;5;1;2;6"},
		{"SELECT id FROM tt ORDER BY d DESC LIMIT 3", "6;2;1"},
		{"SELECT MIN(d), MAX(d) FROM tt", "-02:00:00|838:59:59"},
		{"SELECT id FROM tt WHERE d > '24:00:00' ORDER BY id", "2;6"},
		{"SELECT id FROM tt WHERE d BETWEEN '-01:30:00' AND '100:00:00' ORDER BY id", "1;4;5"},
		{"SELECT 1 FROM tt WHERE CAST('100:00:00' AS TIME) BETWEEN d AND '838:00:00' AND id = 1", "1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
