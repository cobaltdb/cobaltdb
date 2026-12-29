package engine

import (
	"strings"
	"testing"
)

// SUM/AVG(DISTINCT) of a DOUBLE argument add the distinct values in
// ascending order, as MySQL's sorted tree gives them, on every path
// (ungrouped, grouped, joined): the last digits of the sum follow it.
func TestDistinctDoubleSumsAddInSortedOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ga (id INT PRIMARY KEY, f DOUBLE, u INT)",
		"INSERT INTO ga VALUES (1, 0, 1), (2, 2.2, 1), (3, 0.1, 1), (4, 7, 1), (5, -1000, 1), (6, 2.2, NULL)")
	for q, want := range map[string]string{
		"SELECT AVG(DISTINCT ROUND(f, 1)), SUM(DISTINCT ROUND(f, 1)) FROM ga WHERE u IS NOT NULL": "-198.14,-990.6999999999999",
		"SELECT SUM(DISTINCT f) FROM ga":                                                                       "-990.6999999999999",
		"SELECT SUM(DISTINCT f) FROM ga GROUP BY u ORDER BY 1":                                                 "-990.6999999999999 2.2",
		"SELECT SUM(DISTINCT a.f) FROM ga a JOIN ga b ON a.id = b.id":                                          "-990.6999999999999",
		"SELECT SUM(DISTINCT a.f) FROM ga a JOIN ga b ON a.id = b.id GROUP BY a.u ORDER BY 1":                  "-990.6999999999999 2.2",
		"SELECT SUM(DISTINCT x) FROM (SELECT f AS x FROM ga UNION ALL SELECT f FROM ga) d WHERE x IS NOT NULL": "-990.6999999999999",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}

// MySQL's grammar gives no DISTINCT to STD/VARIANCE/BIT_*/JSON_*AGG and
// no ALL to GROUP_CONCAT (1064), and runs no window aggregate with
// DISTINCT but MIN/MAX and no GROUP_CONCAT window (1235); the window
// forms silently ignored DISTINCT.
func TestAggregateQuantifiersFollowMySQLGrammar(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, err string }{
		{"SELECT STD(DISTINCT 1)", "syntax error"},
		{"SELECT BIT_AND(DISTINCT 1)", "syntax error"},
		{"SELECT VAR_SAMP(DISTINCT 1)", "syntax error"},
		{"SELECT JSON_ARRAYAGG(DISTINCT 1)", "syntax error"},
		{"SELECT JSON_OBJECTAGG(DISTINCT 'a', 1)", "syntax error"},
		{"SELECT GROUP_CONCAT(ALL 1)", "syntax error"},
		{"SELECT SUM(DISTINCT 1) OVER ()", "<window function>(DISTINCT ..)"},
		{"SELECT COUNT(DISTINCT 1) OVER ()", "<window function>(DISTINCT ..)"},
		{"SELECT GROUP_CONCAT(1) OVER ()", "group_concat as window function"},
		{"SELECT MIN(DISTINCT 1) OVER (), STD(ALL 1), JSON_ARRAYAGG(ALL 1), COUNT(ALL 1)", ""},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			rows.Close()
		}
		if c.err == "" {
			if err != nil {
				t.Errorf("%s: %v", c.q, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: err %v, want %q", c.q, err, c.err)
		}
	}
}

// A derived table's FLOAT/DOUBLE columns and DOUBLE expressions stay
// approximate in the outer query (SUM of 0.1 and 0.2 is
// 0.30000000000000004, as in MySQL; it was rounded as a DECIMAL sum to
// 0.3), FLOAT values print as floats, and GROUP_CONCAT over a derived
// table writes its values as CONCAT does (DECIMAL scale, FLOAT digits).
func TestDerivedApproximateColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE gd (id INT PRIMARY KEY, f DOUBLE, g FLOAT, dc DECIMAL(6,2))",
		"INSERT INTO gd VALUES (1, 0.1, 0.1, 1.25), (2, 0.2, 2.35, -0.5)")
	for q, want := range map[string]string{
		"SELECT SUM(x), AVG(x) FROM (SELECT f AS x FROM gd) d":                                                        "0.30000000000000004,0.15000000000000002",
		"SELECT SUM(x) FROM (SELECT f AS x FROM gd) d GROUP BY x > 0":                                                 "0.30000000000000004",
		"SELECT SUM(DISTINCT x) FROM (SELECT f AS x FROM gd) d":                                                       "0.30000000000000004",
		"SELECT SUM(x) FROM (SELECT f * 1 AS x FROM gd) d":                                                            "0.30000000000000004",
		"SELECT SUM(x) FROM (SELECT 0.1 AS x UNION ALL SELECT f FROM gd WHERE id = 2) d":                              "0.30000000000000004",
		"WITH c AS (SELECT f FROM gd) SELECT SUM(f) FROM c":                                                           "0.30000000000000004",
		"SELECT CONCAT(x) FROM (SELECT g AS x, id FROM gd) d ORDER BY id":                                             "0.1 2.35",
		"SELECT GROUP_CONCAT(x ORDER BY id), GROUP_CONCAT(w ORDER BY id) FROM (SELECT g AS x, dc AS w, id FROM gd) d": "0.1,2.35,1.25,-0.50",
		"SELECT GROUP_CONCAT(DISTINCT w) FROM (SELECT dc AS w FROM gd) d":                                             "-0.50,1.25",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
