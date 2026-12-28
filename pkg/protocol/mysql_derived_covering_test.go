package protocol

import "testing"

// A merged derived table or view reads only the columns its outer query
// reads, so a covering index serves it (and gives its order), while the
// columns of an ORDER BY MySQL drops still count as read; a view inside
// a derived table ignores its ORDER BY when the outermost block does; a
// materialized derived result meets a sort-based grouping in the order
// MySQL's filesort by the group key leaves it. Results are MySQL 8.4's.
func TestMySQLDerivedCoveringAndGroupSort(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE da (id INT PRIMARY KEY, g INT, s VARCHAR(8), x INT, KEY kg (g))")
	exec("CREATE TABLE db (id INT PRIMARY KEY, aid INT, y INT)")
	exec("INSERT INTO da VALUES (1, 1, 's18', 29), (2, 1, 's11', 33), (3, 3, 's20', 32), (4, 0, 's19', -5), (5, 3, 's8', 30), (6, 1, 's6', 40), (7, 3, 's17', 48), (8, 4, 's15', 20), (9, 1, 's7', 35), (10, 1, 's27', 28), (11, 3, 's23', -5), (12, 0, 's5', 43), (13, 4, 's1', 14), (14, 0, 's26', 50), (15, 2, 's15', 33), (16, 3, 's22', 45), (17, 3, 's12', 41), (18, 4, 's14', 3), (19, 2, 's3', -3), (20, 1, 's15', 8), (21, 2, 's30', 38), (22, 3, 's24', 35), (23, 2, 's13', 27), (24, 3, 's18', 17), (25, 4, 's18', 21)")
	exec("INSERT INTO db VALUES (1, 19, 3), (2, 11, 0), (3, 9, 9), (4, 22, 2), (5, 23, 5), (6, 18, 9), (7, 19, 1), (8, 23, 3), (9, 21, 9), (10, 9, 4), (11, 4, 1), (12, 16, 7), (13, 3, 5), (14, 3, 6), (15, 5, 0)")
	exec("CREATE VIEW dv1 AS SELECT id, g, s, x FROM da ORDER BY x DESC, id")
	exec("CREATE VIEW dv2 AS SELECT id, g, s, x FROM da WHERE g > 0 ORDER BY s, id DESC")
	for _, c := range []struct{ q, want string }{
		{"SELECT GROUP_CONCAT(id) FROM (SELECT id, g, s, x FROM da ORDER BY id DESC) t", "4,12,14,1,2,6,9,10,20,15,19,21,23,3,5,7,11,16,17,22,24,8,13,18,25"},
		{"SELECT GROUP_CONCAT(id) FROM (SELECT id, g, s, x FROM da) t", "4,12,14,1,2,6,9,10,20,15,19,21,23,3,5,7,11,16,17,22,24,8,13,18,25"},
		{"SELECT GROUP_CONCAT(id) FROM (SELECT * FROM da) t", "4,12,14,1,2,6,9,10,20,15,19,21,23,3,5,7,11,16,17,22,24,8,13,18,25"},
		{"SELECT GROUP_CONCAT(id) FROM dv1 t", "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25"},
		{"SELECT GROUP_CONCAT(id) FROM dv2 t", "1,2,3,5,6,7,8,9,10,11,13,15,16,17,18,19,20,21,22,23,24,25"},
		{"SELECT COUNT(*), GROUP_CONCAT(id) FROM (SELECT id, g, s, x FROM da ORDER BY id DESC) t WHERE g > 1", "16|15,19,21,23,3,5,7,11,16,17,22,24,8,13,18,25"},
		{"SELECT GROUP_CONCAT(id) FROM (SELECT id, NULL AS g FROM da) t", "4,12,14,1,2,6,9,10,20,15,19,21,23,3,5,7,11,16,17,22,24,8,13,18,25"},
		{"SELECT g, GROUP_CONCAT(id) FROM (SELECT id, g, s, x FROM dv1 WHERE x > 10) t GROUP BY g ORDER BY g", "0|12,14;1|1,2,6,9,10;2|15,21,23;3|3,5,7,16,17,22,24;4|8,13,25"},
		{"SELECT (SELECT GROUP_CONCAT(id) FROM (SELECT id, g, s, x FROM dv1) t WHERE t.g = da.g) FROM da WHERE id < 6 ORDER BY id", "1,2,6,9,10,20;1,2,6,9,10,20;3,5,7,11,16,17,22,24;4,12,14;3,5,7,11,16,17,22,24"},
		{"SELECT g, GROUP_CONCAT(id) FROM (SELECT DISTINCT id, g, s, x FROM da ORDER BY g DESC, x, id) t GROUP BY g ORDER BY g", "0|14,12,4;1|6,9,2,1,10,20;2|19,21,15,23;3|7,16,17,22,3,5,24,11;4|18,25,8,13"},
		{"SELECT g, GROUP_CONCAT(id) FROM (SELECT DISTINCT id, g, s, x FROM da ORDER BY g DESC, x, id) t GROUP BY g", "0|14,12,4;1|6,9,2,1,10,20;2|19,21,15,23;3|7,16,17,22,3,5,24,11;4|18,25,8,13"},
		{"SELECT g, GROUP_CONCAT(id) FROM (SELECT DISTINCT id, g, s, x FROM da ORDER BY g DESC, x, id) t GROUP BY g ORDER BY g DESC", "4|13,8,25,18;3|11,24,5,3,22,17,16,7;2|19,21,15,23;1|20,10,1,2,9,6;0|4,12,14"},
		{"SELECT g, GROUP_CONCAT(id) FROM (SELECT id, g, s, x FROM da ORDER BY g DESC, x, id LIMIT 99) t GROUP BY g ORDER BY g", "0|14,12,4;1|6,9,2,1,10,20;2|19,21,15,23;3|7,16,17,22,3,5,24,11;4|18,25,8,13"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}
