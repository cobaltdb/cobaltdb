package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A GROUP BY whose WHERE gives no key range (an OR with a side naming no
// key column, a LIKE starting with a wildcard) is read by a table scan
// and sorted by the group key, as MySQL does whatever the costs: the
// filesort's tie order picks MIN's spelling under a case-insensitive
// collation. Values are MySQL 8.4's.
func TestGroupByOrWhereFollowsFilesort(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	session := engine.NewSession()
	session.SetSequentialUpdateSet(true) // a MySQL protocol session
	sess := engine.WithSession(context.Background(), session)
	mustExec(t, db, sess, "CREATE TABLE gq (id INT PRIMARY KEY, g INT, s VARCHAR(10), d DECIMAL(8,2), f DOUBLE, t DATETIME, u INT UNSIGNED, KEY kg (g), KEY ks (s)) COLLATE utf8mb4_0900_ai_ci")
	mustExec(t, db, sess, "INSERT INTO gq VALUES (1, -1, 'A', 3.33, -1e3, '2024-02-29 12:30:00', NULL), (2, NULL, 'a ', 0.00, 7, '2023-12-31 23:59:59', 7), (3, 1, 'A', 10.10, 0.5, '2023-12-31 23:59:59', 7), (4, 0, '', 0.00, 0.5, '2023-12-31 23:59:59', 0), (5, NULL, 'Z', 0.00, NULL, '2024-02-29 12:30:00', 0), (6, NULL, 'b', 10.10, 7, '2024-01-01 00:00:00', NULL), (7, NULL, '10', -2.25, NULL, '2024-02-29 12:30:00', 4294967295), (8, 0, 'a ', -2.25, 2.25, '2023-12-31 23:59:59', 7), (9, 3, 'Z', 1.50, 0.5, NULL, NULL), (10, -1, 'Z', 0.00, NULL, '2024-01-01 00:00:00', 0), (11, 2, 'a ', 1.50, NULL, '2023-12-31 23:59:59', 0), (12, 2, '10', 0.00, 1e-3, NULL, 0), (13, 3, 'a', 10.10, 2.25, '2023-12-31 23:59:59', 0), (14, 0, 'ab', -2.25, 2.25, '2024-02-29 12:30:00', 0), (15, 3, '10', 1.50, 7, '2023-12-31 23:59:59', 4294967295), (16, 1, 'a', 0.00, 1e-3, NULL, NULL), (17, -1, 'a', NULL, 7, '2023-12-31 23:59:59', 7), (18, -1, 'Z', -2.25, 2.25, '2024-01-01 00:00:00', NULL), (19, 0, 'a ', NULL, 0.5, NULL, NULL), (20, -1, 'ab', 10.10, 0.5, NULL, 7)")
	for _, where := range []string{"gq.s LIKE '_' OR gq.id > 0", "NOT (gq.t <=> -1) OR gq.s LIKE '_'", "gq.s LIKE '%' OR gq.s IS NULL"} {
		got := rowsToStr(t, db, sess, "SELECT gq.u, MIN(gq.s), COUNT(DISTINCT gq.s) FROM gq WHERE "+where+" GROUP BY gq.u ORDER BY gq.u")
		if want := "NULL|A|4;0||6;7|a|3;4294967295|10|1"; got != want {
			t.Errorf("WHERE %s:\n got  %s\n want %s", where, got, want)
		}
	}
}
