package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBetweenComparesUnderOneType pins MySQL's BETWEEN over mixed types:
// with a number among the three operands every one compares as a number,
// so '5' BETWEEN 1 AND '10' is true; '5' and '10' were compared as text.
func TestBetweenComparesUnderOneType(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE bt (id INT PRIMARY KEY, a INT, s VARCHAR(10))")
	mustExec(t, db, ctx, "INSERT INTO bt VALUES (1, 5, '7'), (2, 15, 'x'), (3, NULL, '12')")
	for _, c := range []struct{ q, want string }{
		{"SELECT '5' BETWEEN 1 AND '10', '2024-01-31' BETWEEN 1 AND 'abc', '1e1' BETWEEN 5 AND '20', '-3' BETWEEN -5 AND '-1'", "true|false|true|true"},
		{"SELECT id FROM bt WHERE s BETWEEN 1 AND '10' ORDER BY id", "1"},
		{"SELECT id FROM bt WHERE ('2024-01-31' BETWEEN a AND 'abc') IS NOT NULL ORDER BY id", "1;2;3"},
		{"SELECT COUNT(*) FROM bt WHERE (0x41 BETWEEN a AND '') IS NULL", "0"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}

// TestTemporalGreatestLeast pins GREATEST/LEAST with a DATE/DATETIME
// argument: MySQL compares every argument as that type and returns one,
// so LEAST(d, '2024-2-1') is 2024-02-01 00:00:00 (comparing the strings
// picked d) and GREATEST(d, 20240201) a DATETIME (it was the number).
func TestTemporalGreatestLeast(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE gl (id INT PRIMARY KEY, d DATETIME, dt DATE, t3 DATETIME(3))")
	mustExec(t, db, ctx, "INSERT INTO gl VALUES (1, '2024-01-31 10:00:00', '2024-01-15', '2024-01-31 10:00:00.123'), (2, '2024-03-01 00:00:00', '2025-01-01', NULL)")
	for _, c := range []struct{ q, want string }{
		{"SELECT GREATEST(d, '2024-02-01'), LEAST(d, '2024-2-1'), GREATEST(d, 20240201), GREATEST(d, dt), GREATEST(dt, '2024-02-01') FROM gl WHERE id = 2",
			"2024-03-01 00:00:00|2024-02-01 00:00:00|2024-03-01 00:00:00|2025-01-01 00:00:00|2025-01-01"},
		{"SELECT GREATEST(d, t3), LEAST(t3, '2024-01-01') FROM gl WHERE id = 1", "2024-01-31 10:00:00.123|2024-01-01 00:00:00.000"},
		{"SELECT GREATEST(1, 2, '3'), LEAST('b', 'a')", "3|a"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
