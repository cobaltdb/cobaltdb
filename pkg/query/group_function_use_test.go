package query

import (
	"strings"
	"testing"
)

// Aggregates and window functions are refused where MySQL 8.4 refuses
// them (1111, 3593, 3595) and accepted where it accepts them.
func TestGroupFunctionUse(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT a FROM t GROUP BY SUM(a)":                                   "Invalid use of group function",
		"SELECT MAX(COUNT(*)) FROM t":                                       "Invalid use of group function",
		"SELECT SUM(a + AVG(b)) FROM t":                                     "Invalid use of group function",
		"SELECT a FROM t WHERE (SELECT SUM(SUM(a)) FROM t) > 0":             "Invalid use of group function",
		"SELECT a FROM t GROUP BY a HAVING COUNT(MAX(a)) > 0":               "Invalid use of group function",
		"SELECT a FROM t ORDER BY MAX(SUM(a))":                              "Invalid use of group function",
		"SELECT AVG(SUM(a) OVER ()) FROM t":                                 "You cannot use the window function 'sum' in this context.'",
		"SELECT a FROM t GROUP BY a HAVING SUM(a) OVER () > 0":              "You cannot use the window function 'sum' in this context.'",
		"SELECT a FROM t GROUP BY RANK() OVER ()":                           "You cannot use the window function 'rank' in this context.'",
		"SELECT SUM(RANK() OVER ()) OVER () FROM t":                         "You cannot use the window function 'rank' in this context.'",
		"SELECT RANK() OVER (ORDER BY RANK() OVER ()) FROM t":               "specification of window '<unnamed window>'",
		"SELECT RANK() OVER w FROM t WINDOW w AS (ORDER BY RANK() OVER ())": "specification of window 'w'",
	} {
		if _, err := Parse(sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	for _, sql := range []string{
		"SELECT SUM(SUM(a)) OVER () FROM t GROUP BY a",
		"SELECT a, RANK() OVER (ORDER BY SUM(b)) FROM t GROUP BY a",
		"SELECT a FROM t GROUP BY a ORDER BY RANK() OVER ()",
		"SELECT SUM(a), (SELECT MAX(b) FROM u) FROM t",
		"SELECT a FROM t GROUP BY a HAVING (SELECT SUM(a)) > 0",
		"SELECT LEAD(SUM(a)) OVER (ORDER BY a) FROM t GROUP BY a",
		"SELECT CASE WHEN SUM(a) > 0 THEN MAX(b) END FROM t",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}
