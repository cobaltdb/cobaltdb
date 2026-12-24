package engine

import (
	"strings"
	"testing"
)

// An UPDATE without ORDER BY checks unique keys as MySQL 8.4 writes its
// rows, one by one in scan order: the 1062 names the first row whose key
// an earlier row of the statement took or a later row still holds.
func TestUpdateUniqueKeysInScanOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, tc := range []struct{ rows, where, want string }{
		// Row 7 takes the 3 row 5 took; row 10's 1 is row 6's, which the
		// statement does not update.
		{"(1, 10, NULL), (2, NULL, 2), (3, NULL, 1), (4, NULL, 2), (5, 4, 3), (6, 1, 1), (7, 6, 3), (8, 7, 4), (10, 12, 1)", "a + b > 4", "'3'"},
		// Row 1's 4 is still row 5's, which the statement reaches later.
		{"(1, 11, 4), (2, NULL, 2), (3, NULL, 1), (4, NULL, NULL), (5, 4, NULL), (6, 5, 2), (7, 6, 1), (8, 8, 1)", "1", "'4'"},
	} {
		for _, q := range []string{"DROP TABLE IF EXISTS t", "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY ua (a))", "INSERT INTO t VALUES " + tc.rows, "BEGIN"} {
			if _, err := db.Exec(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		_, err := db.Exec(ctx, "UPDATE t SET a = b, b = a WHERE "+tc.where)
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "ua") {
			t.Errorf("WHERE %s: got %v, want a duplicate %s in ua", tc.where, err, tc.want)
		}
		if _, err := db.Exec(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
}
