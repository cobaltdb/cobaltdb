package engine

import "testing"

// MySQL 8.4 groups rows it does not read through an index in a temporary
// table that stores each SUM/AVG argument in a field of its type, so a
// quotient is added rounded to its scale; ungrouped aggregates, index
// reads, WITH ROLLUP and DISTINCT aggregates read it unrounded.
func TestGroupByRoundsDecimalArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE gr (id INT PRIMARY KEY, g INT, h DECIMAL(10,2))",
		"INSERT INTO gr VALUES (1,1,1),(2,2,3),(3,0,7),(4,1,9),(5,2,11),(6,0,13)",
	)
	for _, c := range []struct{ q, want string }{
		{"SELECT g, SUM(h/70000), AVG(h/70000) FROM gr GROUP BY g ORDER BY g",
			"0,0.000286,0.000143 1,0.000143,7.15e-05 2,0.0002,0.0001"},
		{"SELECT a.g, AVG(a.h/70000) FROM gr a JOIN gr b ON a.id = b.id GROUP BY a.g ORDER BY a.g",
			"0,0.000143 1,7.15e-05 2,0.0001"},
		{"SELECT AVG(h/70000) FROM gr", "0.0001047615"},
		{"SELECT x.g, AVG(x.h/70000) FROM (SELECT * FROM gr) x GROUP BY x.g ORDER BY x.g",
			"0,0.000143 1,7.15e-05 2,0.0001"},
		{"SELECT g, AVG(h/70000), COUNT(DISTINCT id) FROM gr GROUP BY g ORDER BY g",
			"0,0.000142857,2 1,7.1428e-05,2 2,9.99995e-05,2"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	execAll(t, db, ctx, "CREATE INDEX gr_g ON gr (g)")
	q := "SELECT g, AVG(h/70000) FROM gr GROUP BY g ORDER BY g"
	if got, want := queryRowsText(t, db, ctx, q), "0,0.000142857 1,7.1428e-05 2,9.99995e-05"; got != want {
		t.Errorf("index read: got %s, want %s", got, want)
	}

	// A quotient's scale is capped at DECIMAL's 30 digits before it is
	// rounded: the grouped sum is the sum of the values a SELECT shows.
	execAll(t, db, ctx,
		"CREATE TABLE gq (id INT PRIMARY KEY, g INT, b DECIMAL(20,6), d DECIMAL(65,30))",
		"INSERT INTO gq VALUES (1,1,-9409605,'-91878601.24279951939388365722587170243'),(4,1,8.67372,'77764696.37'),(7,1,93741369.45955,'5750.33'),(10,1,0,'1980955.814417157948268851525124111132')",
	)
	q = "SELECT CAST(SUM(d / (b + 1.5)) AS CHAR) FROM gq GROUP BY g"
	if got, want := queryRowsText(t, db, ctx, q), "8964330.540106217572209112316898449454"; got != want {
		t.Errorf("scale 30: got %s, want %s", got, want)
	}
}
