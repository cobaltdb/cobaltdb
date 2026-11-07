package integration

import "testing"

// Window functions in grouped queries: ORDER BY, OFFSET and LIMIT ran
// before the windows were computed, so ORDER BY <window alias> sorted
// NULLs and LIMIT cut the rows the windows saw; with a JOIN the windows
// were never computed (NULL). Expected results are MySQL 8.4's.
func TestGroupedWindowOrderAndJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, region VARCHAR(10), rep VARCHAR(10), amt INT)",
		"INSERT INTO s VALUES (1,'N','al',100),(2,'N','bo',250),(3,'S','al',75),(4,'S','cy',NULL),(5,'N','al',300),(6,'E','cy',20),(7,'S','bo',90)",
		"CREATE TABLE r (rep VARCHAR(10) PRIMARY KEY, team INT)",
		"INSERT INTO r VALUES ('al',1),('bo',1),('cy',2)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT region, rep, RANK() OVER (PARTITION BY region ORDER BY SUM(amt) DESC) r FROM s GROUP BY region, rep ORDER BY region, r, rep",
			"E|cy|1;N|al|1;N|bo|2;S|bo|1;S|al|2;S|cy|3"},
		{"SELECT region, ROW_NUMBER() OVER (ORDER BY region DESC) rn FROM s GROUP BY region ORDER BY region LIMIT 1", "E|3"},
		{"SELECT region, ROW_NUMBER() OVER (ORDER BY region DESC) rn FROM s GROUP BY region ORDER BY rn LIMIT 2 OFFSET 1", "N|2;E|3"},
		{"SELECT DISTINCT COUNT(*) OVER () FROM s GROUP BY rep", "3"},
		{"SELECT r.team, SUM(s.amt) t, RANK() OVER (ORDER BY SUM(s.amt)) k FROM s JOIN r ON r.rep = s.rep GROUP BY r.team ORDER BY k DESC",
			"1|815|2;2|20|1"},
		{"SELECT r.team, ROW_NUMBER() OVER (ORDER BY r.team DESC) rn FROM s JOIN r ON r.rep = s.rep GROUP BY r.team ORDER BY r.team LIMIT 1", "1|2"},
		{"SELECT r.team, COUNT(*) c, SUM(COUNT(*)) OVER () tot, LAG(r.team) OVER (ORDER BY r.team) p FROM s JOIN r ON r.rep = s.rep GROUP BY r.team ORDER BY tot, r.team DESC",
			"2|2|7|1;1|5|7|NULL"},
		{"SELECT s.rep, r.team, DENSE_RANK() OVER (PARTITION BY r.team ORDER BY MAX(s.amt) DESC) d FROM s LEFT JOIN r ON r.rep = s.rep GROUP BY s.rep, r.team ORDER BY d, s.rep",
			"al|1|1;cy|2|1;bo|1|2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
}
