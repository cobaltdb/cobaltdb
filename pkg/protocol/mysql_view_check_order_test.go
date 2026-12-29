package protocol

import "testing"

// MySQL checks a view's CHECK OPTION for each row just before writing
// it, so an earlier row's duplicate key or refused value is the error,
// while a row failing both its check and a key fails the check. Results
// are MySQL 8.4's.
func TestMySQLViewCheckOptionRowOrder(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE ct1 (id INT PRIMARY KEY, a TINYINT, b VARCHAR(4), u INT, UNIQUE KEY ku (u))")
	exec("INSERT INTO ct1 VALUES (1, 1, 'x', 100), (2, 2, 'y', 200)")
	exec("CREATE VIEW cv1 AS SELECT id, a, b, u FROM ct1 WHERE a < 5 WITH CHECK OPTION")
	exec("CREATE VIEW cv2 AS SELECT id, a, b, u FROM cv1 WHERE b <> 'zz' WITH LOCAL CHECK OPTION")
	for _, c := range []struct {
		q    string
		code int
	}{
		{"INSERT INTO cv1 VALUES (10, 1, 'p', 1), (10, 2, 'q', 2), (11, 9, 'r', 3)", 1062},
		{"INSERT INTO cv1 VALUES (12, 1, 'p', 100), (13, 9, 'q', 4)", 1062},
		{"INSERT INTO cv1 VALUES (14, 1, 'p', 7), (15, 9, 'q', 7)", 1369},
		{"INSERT INTO cv1 VALUES (16, 9, 'p', 8), (1, 1, 'q', 9)", 1369},
		{"INSERT INTO cv1 VALUES (17, 1, 'abcdef', 10), (18, 9, 'q', 11)", 1406},
		{"INSERT INTO cv1 VALUES (19, 1, 'ab', 12), (20, 300, 'q', 13)", 1264},
		{"INSERT INTO cv1 (id, a, b) VALUES (21, 1, 'a'), (22, 1, 'b'), (2, 9, 'c')", 1369},
		{"INSERT INTO cv2 VALUES (23, 1, 'p', 14), (23, 1, 'zz', 15)", 1369},
		{"INSERT INTO cv2 VALUES (24, 1, 'p', 200), (25, 7, 'q', 16)", 1062},
		{"INSERT INTO cv1 SELECT id + 30, a + 3, b, u + 1 FROM ct1", 1369},
		{"INSERT INTO cv1 SELECT id + 40, a * 4, b, u FROM ct1 ORDER BY id DESC", 1369},
		{"INSERT INTO cv1 VALUES (26, 1, 'p', NULL), (27, 1, 'q', NULL), (28, 8, 'r', NULL)", 1369},
	} {
		fails(c.q, c.code)
	}
	if got, want := rowsOf("SELECT id, a, b, u FROM ct1 ORDER BY id"), "1|1|x|100;2|2|y|200"; got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
}
