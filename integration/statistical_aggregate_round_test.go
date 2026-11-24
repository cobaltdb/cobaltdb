package integration

import "testing"

// STD/STDDEV/VARIANCE and friends are DOUBLE in MySQL 8.4, so ROUND of
// them rounds half to even (306.28125 -> 306.2812), in GROUP BY and over
// windows alike; window SUM/LAG of a DOUBLE column too.
func TestStatisticalAggregatesRoundAsDouble(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE v (g INT, x DECIMAL(10,2), f DOUBLE, i INT)")
	mustExec(t, db, ctx, "INSERT INTO v VALUES (1, 50.25, 0.5, 1), (1, 75.00, 1.5, 2), (2, 1.00, 2.5, 3)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT ROUND(VAR_SAMP(x), 4), ROUND(VARIANCE(x) * 4, 1), ROUND(STD(i), 0) FROM v WHERE g = 1", "306.2812|612.6|0"},
		{"SELECT ROUND(VAR_SAMP(x) OVER (PARTITION BY g), 4) FROM v WHERE g = 1 ORDER BY i", "306.2812;306.2812"},
		{"SELECT ROUND(SUM(f) OVER (ORDER BY i), 0), ROUND(LAG(f) OVER (ORDER BY i), 0) FROM v ORDER BY i", "0|NULL;2|0;4|2"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
