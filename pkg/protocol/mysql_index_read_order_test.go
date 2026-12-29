package protocol

import "testing"

// Rows read through a secondary index's range come in the index's order,
// and EXPLAIN shows MySQL's Extra and filtered for the conditions left
// over. Results are MySQL 8.4's (statistics fresh: ANALYZE TABLE).
func TestMySQLIndexReadOrder(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE iq (id INT PRIMARY KEY, a INT, b INT, f DOUBLE, s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, KEY ka (a, b), KEY ks (s))")
	exec("INSERT INTO iq VALUES (1, 3, 1, 0.1, 'b'), (2, 2, 1, 0.2, 'A'), (3, 1, 2, 0.3, 'a'), (4, 9, 9, 9, 'x'), (5, 8, 8, 8, 'y'), " +
		"(6, 7, 7, 7, 'z'), (7, 6, 6, 6, 'w'), (8, 5, 5, 5, 'v'), (9, 4, 4, 4, 'u'), (10, 1, 1, 1, 'ab')")
	// A key of this name on another table: EXPLAIN shows the table's own.
	exec("CREATE TABLE iq2 (id INT PRIMARY KEY, s INT, KEY ks (s))")
	// A DESC key part is read in its own order, the rest ascending.
	exec("CREATE TABLE iq3 (id INT PRIMARY KEY, c INT, d INT, e INT, KEY kc (c DESC, d))")
	exec("INSERT INTO iq3 VALUES (1, 0, 5, 1), (2, 1, NULL, 2), (3, 1, 2, 3), (4, 0, 1, 4), (5, 1, 2, 5), " +
		"(6, 2, 0, 6), (7, 3, 0, 7), (8, 4, 0, 8), (9, 5, 0, 9), (10, 6, 0, 10)")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM iq WHERE a IN (3, 2, 1)", "10;3;2;1"},
		{"SELECT id FROM iq WHERE a = 1", "10;3"},
		{"SELECT e FROM iq3 WHERE c IN (0, 1)", "2;3;5;4;1"},
		{"SELECT id FROM iq WHERE s IN ('b', 'a', 'A')", "2;3;1"},
		{"SELECT id FROM iq WHERE s LIKE 'a%'", "2;3;10"},
		{"SELECT id FROM iq WHERE a IN (3, 2, 1) LIMIT 2", "10;3"},
		{"SELECT SUM(f) FROM iq WHERE a IN (3, 2) OR a = 1 AND b = 2", "0.6"},
		{"SELECT SUM(f) FROM iq WHERE a IN (3, 2, 1) AND b > 1 OR a IN (3, 2)", "0.6"},
		{"SELECT SUM(f) FROM iq WHERE a IN (1, 2, 3) AND id < 4", "0.6000000000000001"},
		{"SELECT SUM(f), COUNT(*) FROM iq WHERE a IN (3, 2) OR a = 1 AND b = 2", "0.6|3"},
		{"SELECT SUM(f) FROM iq IGNORE INDEX (ka) WHERE a IN (3, 2) OR a = 1 AND b = 2", "0.6000000000000001"},
		{"SELECT SUM(f) FROM iq USE INDEX (PRIMARY) WHERE a IN (3, 2) OR a = 1 AND b = 2", "0.6000000000000001"},
		{"SELECT SUM(f) FROM iq FORCE INDEX (ka) WHERE a IN (3, 2) OR a = 1 AND b = 2", "0.6"},
		{"EXPLAIN SELECT id, f FROM iq WHERE a = 1 AND f > 0.5", "1|SIMPLE|iq||ref|ka|ka|5|const|2|33.33|Using where"},
		{"EXPLAIN SELECT id, f FROM iq WHERE a = 1 AND b + 1 > 2", "1|SIMPLE|iq||ref|ka|ka|5|const|2|100.00|Using index condition"},
		{"EXPLAIN SELECT id, f FROM iq WHERE a = 1 AND f = 1 AND f > 0", "1|SIMPLE|iq||ref|ka|ka|5|const|2|10.00|Using where"},
		{"EXPLAIN SELECT id, f FROM iq WHERE a = 1 AND NOT (f = 1)", "1|SIMPLE|iq||ref|ka|ka|5|const|2|90.00|Using where"},
		{"EXPLAIN SELECT id, f FROM iq WHERE a = 1 AND f IN (1, 2, 3, 4, 5, 6, 7)", "1|SIMPLE|iq||ref|ka|ka|5|const|2|50.00|Using where"},
		{"EXPLAIN SELECT id, f FROM iq WHERE s LIKE 'x%'", "1|SIMPLE|iq||range|ks|ks|43||1|100.00|Using index condition"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}

// A sort over rows read through a secondary index's range meets them in
// the index's order, and MySQL's filesort (a bounded queue with LIMIT)
// leaves ties as that order gives them; an UPDATE or DELETE ... ORDER BY
// ... LIMIT picks its rows the same way. Results are MySQL 8.4's.
func TestMySQLIndexReadFilesortTies(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE fsi (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5), KEY kb (b))")
	exec("INSERT INTO fsi VALUES (1, NULL, 3, 'yz'), (2, NULL, 4, NULL), (3, 12, 3, NULL), (4, NULL, 1, 'X'), (5, NULL, 2, 'x'), (6, NULL, 4, NULL), (7, NULL, NULL, 'x'), (8, NULL, 4, 'x'), (10, 30, 1, NULL)")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM fsi WHERE b BETWEEN 1 AND 4 ORDER BY a LIMIT 1", "4"},
		{"SELECT id FROM fsi WHERE b BETWEEN 1 AND 4 ORDER BY a LIMIT 3", "2;4;1"},
		{"SELECT id FROM fsi WHERE b BETWEEN 1 AND 4 ORDER BY a", "4;5;1;2;6;8;3;10"},
		{"SELECT id FROM fsi WHERE b IN (1, 3, 4) ORDER BY a, c", "2;6;4;8;1;3;10"},
		{"SELECT id FROM fsi WHERE b IN (4, 1) ORDER BY a DESC LIMIT 2", "10;4"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
	exec("DELETE FROM fsi WHERE b BETWEEN 1 AND 4 ORDER BY a LIMIT 1")
	if got, want := rowsOf("SELECT id FROM fsi ORDER BY id"), "1;2;3;5;6;7;8;10"; got != want {
		t.Errorf("after DELETE: got %q, want %q", got, want)
	}
}
