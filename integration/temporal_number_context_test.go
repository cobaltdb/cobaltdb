package integration

import (
	"context"
	"strings"
	"testing"
)

// TestTemporalValuesInNumberContexts pins MySQL 8.4's results: numeric
// aggregates and functions read DATE/DATETIME/TIME columns as their
// numbers (SUM of DATEs adds YYYYMMDD values; it failed with "cannot add
// non-numeric values"; ABS(d) gave the text and ROUND(d) the year),
// MAX(d) in arithmetic is its number, and a date-shaped string counts by
// its leading number ('2024-01-31' + 0 is 2024; it was NULL).
func TestTemporalValuesInNumberContexts(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dd (id INT PRIMARY KEY, d DATE, dt DATETIME, t TIME)")
	mustExec(t, db, ctx, "INSERT INTO dd VALUES (1, '2024-01-31', '2024-01-31 10:00:00', '10:30:00'), (2, '2024-02-01', '2024-02-01 00:00:01', '01:00:00')")
	cases := []struct{ q, want string }{
		{"SELECT SUM(d), SUM(dt), SUM(t), MAX(d) + 0, MAX(d) - MIN(d) FROM dd", "40480332|40480332100001|113000|20240201|70"},
		{"SELECT ABS(d), ROUND(d), ABS(t) FROM dd WHERE id = 1", "20240131|20240131|103000"},
		{"SELECT '2024-01-31' + 0, '10:30:00' + 0, ABS('2024-01-31')", "2024|10|2024"},
		{"SELECT MAX(d), CONCAT(MAX(d), '!') FROM dd", "2024-02-01|2024-02-01!"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	rows, err := db.Query(ctx, "SELECT AVG(d) FROM dd")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if h := rows.ColumnTypeHints(); len(h) != 1 || !strings.HasSuffix(h[0], ",4)") {
		t.Errorf("AVG(d) type = %v, want a DECIMAL of scale 4", h)
	}
}
