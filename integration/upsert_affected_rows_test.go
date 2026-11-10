package integration

import "testing"

// MySQL counts an INSERT ... ON DUPLICATE KEY UPDATE row as 1 when
// inserted, 2 when the update changed it and 0 when it left it as it was
// (1 with CLIENT_FOUND_ROWS). The engine reported 2 for an unchanged row,
// so clients without CLIENT_FOUND_ROWS (the mysql client, PHP's mysqli)
// read "updated" for a no-op.
func TestUpsertAffectedRows(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, n INT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 1)")
	for _, c := range []struct {
		sql            string
		found, changed int64
	}{
		{"INSERT INTO t VALUES (1, 1) ON DUPLICATE KEY UPDATE n = n", 1, 0},
		{"INSERT INTO t VALUES (1, 5) ON DUPLICATE KEY UPDATE n = VALUES(n)", 2, 2},
		{"INSERT INTO t VALUES (1, 5) ON DUPLICATE KEY UPDATE n = VALUES(n)", 1, 0},
		{"INSERT INTO t VALUES (1, 0), (2, 0), (3, 0) ON DUPLICATE KEY UPDATE n = 7", 4, 4},
		{"INSERT INTO t VALUES (1, 0), (4, 0) ON DUPLICATE KEY UPDATE n = 7", 2, 1},
	} {
		res, err := db.Exec(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if res.RowsAffected != c.found || res.ChangedRows() != c.changed {
			t.Errorf("%s: found %d changed %d, want %d and %d", c.sql, res.RowsAffected, res.ChangedRows(), c.found, c.changed)
		}
	}
}
