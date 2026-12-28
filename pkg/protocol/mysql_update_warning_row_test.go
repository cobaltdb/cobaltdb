package protocol

import "testing"

// An UPDATE's warnings name a row by the rows MySQL read, matched or not
// (a primary key range reads the rows in its range only), not by the
// rows matched. Results are MySQL 8.4's.
func TestMySQLUpdateWarningRowsCountRowsRead(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ur (id INT PRIMARY KEY, a INT, b VARCHAR(3), c INT, KEY kc (c))")
	exec("INSERT INTO ur VALUES (1, 1, 'a', 1), (2, 5, 'b', 2), (3, 2, 'c', 1), (4, 7, 'd', 2), (5, 9, 'e', 3), (6, 3, 'f', 1), (7, 8, 'g', 2)")
	exec("SET SESSION sql_mode = ''")
	for _, c := range []struct{ q, want string }{
		{"UPDATE ur SET a = 'x' WHERE a > 8", "Warning|1366|Incorrect integer value: 'x' for column 'a' at row 5"},
		{"UPDATE ur SET a = 'x' WHERE id > 3 AND a > 6", "Warning|1366|Incorrect integer value: 'x' for column 'a' at row 1;Warning|1366|Incorrect integer value: 'x' for column 'a' at row 4"},
		{"UPDATE ur SET b = 'abcdef' WHERE id BETWEEN 2 AND 6 AND c <> 2", "Warning|1265|Data truncated for column 'b' at row 2;Warning|1265|Data truncated for column 'b' at row 4;Warning|1265|Data truncated for column 'b' at row 5"},
		{"UPDATE ur SET b = 'abcdef' WHERE c = 1 AND id > 2", "Warning|1265|Data truncated for column 'b' at row 1;Warning|1265|Data truncated for column 'b' at row 2"},
		{"UPDATE ur SET b = 'abcdef' WHERE id < 3 OR id = 7", "Warning|1265|Data truncated for column 'b' at row 1;Warning|1265|Data truncated for column 'b' at row 2;Warning|1265|Data truncated for column 'b' at row 3"},
	} {
		exec(c.q)
		if got := rowsOf("SHOW WARNINGS"); got != c.want {
			t.Errorf("%s: warnings %q, want %q", c.q, got, c.want)
		}
	}
}
