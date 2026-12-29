package engine

import "testing"

// UPDATE/DELETE ... LIMIT and UPDATE IGNORE pick their rows in the order
// the change reads them: through the table in key order without a WHERE
// on an index, through the WHERE's index range otherwise, never in the
// order of a covering index scan, which a SELECT of the key columns alone
// follows (MySQL 8.4's answers).
func TestDataChangeRowPickOrder(t *testing.T) {
	setup := []string{
		"CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY ua (a), KEY kb (b))",
		"INSERT INTO t VALUES (1, 13, 5), (2, 11, 1), (3, 2, 5), (9, 4, 1), (10, 20, 3)",
	}
	for _, c := range []struct{ stmt, want string }{
		{"UPDATE t SET a = a + 100 LIMIT 2", "1,113,5 2,111,1 3,2,5 9,4,1 10,20,3"},
		{"DELETE FROM t LIMIT 2", "3,2,5 9,4,1 10,20,3"},
		// Row by row in key order: id 1 frees 13 for id 2, id 3 meets id
		// 9's 4 and is skipped, id 9 then takes 6.
		{"UPDATE IGNORE t SET a = a + 2", "1,15,5 2,13,1 3,2,5 9,6,1 10,22,3"},
		{"UPDATE t SET b = b + 10 WHERE b < 6 LIMIT 2", "1,13,5 2,11,11 3,2,5 9,4,11 10,20,3"},
		{"DELETE FROM t WHERE b < 6 LIMIT 2", "1,13,5 3,2,5 10,20,3"},
		// The range of kb's b (ties by id), here for UPDATE IGNORE too.
		{"UPDATE IGNORE t SET a = a + 1 WHERE b BETWEEN 1 AND 4", "1,13,5 2,12,1 3,2,5 9,5,1 10,21,3"},
		{"DELETE FROM t WHERE b = 5 OR b < 2 LIMIT 1", "1,13,5 3,2,5 9,4,1 10,20,3"},
		// NOT (a < 3) is ua's range a >= 3: 4, 11 (meets 13), 13, 20.
		{"UPDATE IGNORE t SET a = a + 2 WHERE NOT (a < 3)", "1,15,5 2,11,1 3,2,5 9,6,1 10,22,3"},
		// b + 0 bounds no index, and id leads the primary key: key order.
		{"DELETE FROM t WHERE b + 0 > 1 LIMIT 1", "2,11,1 3,2,5 9,4,1 10,20,3"},
		{"UPDATE t SET a = 0 WHERE id > 1 AND b > 0 LIMIT 1", "1,13,5 2,0,1 3,2,5 9,4,1 10,20,3"},
	} {
		db, ctx := mysqlWriteSession(t)
		execAll(t, db, ctx, setup...)
		execAll(t, db, ctx, c.stmt)
		if got := queryRowsText(t, db, ctx, "SELECT id, a, b FROM t ORDER BY id"); got != c.want {
			t.Errorf("%s: got %q, want %q", c.stmt, got, c.want)
		}
	}
}
