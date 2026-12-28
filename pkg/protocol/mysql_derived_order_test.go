package protocol

import "testing"

// A derived table's, view's or CTE's ORDER BY (without LIMIT) holds only
// where MySQL's outer query takes it over: a block without grouping,
// aggregates, DISTINCT, HAVING or ORDER BY reading it alone. Otherwise
// the rows come in table order. A materialized derived query (GROUP BY,
// DISTINCT) keeps its order. Results are MySQL 8.4's.
func TestMySQLDerivedOrderIgnored(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ft3 (id INT, v INT, c VARCHAR(5))")
	exec("INSERT INTO ft3 WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 20) SELECT n, n % 3, CONCAT('c', n) FROM r")
	exec("CREATE TABLE ft4 (k INT)")
	exec("INSERT INTO ft4 VALUES (1), (2)")
	exec("CREATE VIEW fv AS SELECT c, v FROM ft3 ORDER BY c DESC")
	all := "c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11,c12,c13,c14,c15,c16,c17,c18,c19,c20"
	for _, c := range []struct{ q, want string }{
		{"SELECT GROUP_CONCAT(c) FROM (SELECT MIN(c) c, v FROM ft3 GROUP BY v ORDER BY v DESC) t", "c11,c1,c12"},
		{"SELECT GROUP_CONCAT(v) FROM (SELECT DISTINCT v FROM ft3 ORDER BY v DESC) t", "2,1,0"},
		{"SELECT t.c, ft4.k FROM (SELECT c FROM ft3 WHERE id < 4 ORDER BY c DESC) t JOIN ft4 ORDER BY ft4.k", "c1|1;c2|1;c3|1;c1|2;c2|2;c3|2"},
		{"SELECT t.c FROM ft4 JOIN (SELECT c FROM ft3 WHERE id < 4 ORDER BY c DESC) t WHERE ft4.k = 1", "c1;c2;c3"},
		{"SELECT c FROM (SELECT c, v FROM ft3 ORDER BY c DESC) t WHERE v = 1", "c7;c4;c19;c16;c13;c10;c1"},
		{"SELECT x FROM (SELECT DISTINCT v AS x FROM (SELECT v, c FROM ft3 ORDER BY c DESC) a) b", "1;2;0"},
		{"SELECT GROUP_CONCAT(c) FROM fv", all},
		{"SELECT c FROM fv WHERE v = 2", "c8;c5;c20;c2;c17;c14;c11"},
		{"SELECT c FROM fv ORDER BY v LIMIT 4", "c12;c9;c3;c6"},
		{"SELECT GROUP_CONCAT(c) FROM (WITH w AS (SELECT c FROM ft3 ORDER BY c DESC) SELECT c FROM w) z", all},
		{"WITH w AS (SELECT c FROM ft3 ORDER BY c DESC) SELECT GROUP_CONCAT(c) FROM w", all},
		{"WITH w AS (SELECT c, v FROM ft3 ORDER BY c DESC) SELECT c FROM w WHERE v = 0", "c9;c6;c3;c18;c15;c12"},
		{"SELECT (SELECT GROUP_CONCAT(c) FROM (SELECT c FROM ft3 WHERE id < 5 ORDER BY c DESC) q)", "c1,c2,c3,c4"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}
