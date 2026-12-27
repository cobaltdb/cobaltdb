package engine

import (
	"strings"
	"testing"
)

// GROUPING() takes several arguments (a bit mask), sorts in ORDER BY and
// is 0 inside an aggregate; it is 1111 outside WITH ROLLUP or in WHERE
// and 3602 for an argument outside GROUP BY. GROUP BY naming an
// aggregate or window select item is 1056. As in MySQL 8.4.
func TestGroupingAndGroupOnAggregate(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t1 (a INT, b INT)",
		"INSERT INTO t1 VALUES (1, 1), (2, 2), (2, 3)")
	for q, want := range map[string]string{
		"SELECT a, b, GROUPING(a, b) FROM t1 GROUP BY a, b WITH ROLLUP":                                 "1,1,0 1,<nil>,1 2,2,0 2,3,0 2,<nil>,1 <nil>,<nil>,3",
		"SELECT a, SUM(GROUPING(a)) FROM t1 GROUP BY a WITH ROLLUP":                                     "1,0 2,0 <nil>,0",
		"SELECT a, COUNT(*) FROM t1 GROUP BY a WITH ROLLUP ORDER BY GROUPING(a) DESC, a":                "<nil>,3 1,1 2,2",
		"SELECT a, b FROM t1 GROUP BY a, b WITH ROLLUP ORDER BY GROUPING(a, b), a DESC, b DESC LIMIT 4": "2,3 2,2 1,1 2,<nil>",
		"SELECT COUNT(*) AS a FROM t1 GROUP BY a ORDER BY a":                                            "1 2",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT GROUPING(a) FROM t1 GROUP BY a":                         "Invalid use of group function",
		"SELECT a FROM t1 WHERE GROUPING(a) = 0 GROUP BY a WITH ROLLUP": "Invalid use of group function",
		"SELECT a, (SELECT GROUPING(a)) FROM t1 GROUP BY a WITH ROLLUP": "Invalid use of group function",
		"SELECT a, GROUPING(a, b) FROM t1 GROUP BY a WITH ROLLUP":       "Argument #2 of GROUPING function is not in GROUP BY",
		"SELECT COUNT(*) AS c FROM t1 GROUP BY c":                       "Can't group on 'c'",
		"SELECT a, COUNT(*) FROM t1 GROUP BY 2":                         "Can't group on 'COUNT(*)'",
		"SELECT RANK() OVER () AS r FROM t1 GROUP BY r":                 "Can't group on 'r'",
		"SELECT MAX(a) m FROM t1 GROUP BY m + 1":                        "Can't group on '???'",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", q, err, want)
		}
	}
}
