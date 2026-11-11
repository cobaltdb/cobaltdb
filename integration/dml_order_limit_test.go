package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDMLOrderAndLimitRows pins two UPDATE/DELETE behaviors, on an
// in-memory and on a disk database (where every statement runs in an
// implicit transaction). Expected results are MySQL 8.4's.
//
//   - LIMIT on a table without a primary key whose WHERE an index serves:
//     the rows were matched by a counting predicate that the index path's
//     read-recording probe consulted first, using up every row's turn, so
//     on disk `UPDATE t1 SET b = 99 WHERE a = 1 LIMIT 1` changed no row.
//   - ORDER BY without LIMIT sets the order rows are written in:
//     `UPDATE t SET id = id + 1 ORDER BY id DESC` and the same over a
//     UNIQUE column failed with a duplicate key (rows were written in
//     table order, and a UNIQUE value another row of the statement still
//     held was refused while scanning). DELETE ... ORDER BY likewise
//     deletes in that order, so children referencing a parent through a
//     self-referencing foreign key can go first.
func TestDMLOrderAndLimitRows(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = filepath.Join(t.TempDir(), "x.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			for _, s := range []string{
				"CREATE TABLE k (a INT NOT NULL, b INT NOT NULL, KEY (a))",
				"INSERT INTO k VALUES (1,1),(1,2),(1,3),(3,1),(2,1)",
				"UPDATE k SET b = 99 WHERE a = 1 ORDER BY b LIMIT 1",
				"UPDATE k SET b = 98 WHERE a = 1 ORDER BY b DESC LIMIT 1",
				"DELETE FROM k WHERE a = 1 ORDER BY b LIMIT 1",
				"CREATE TABLE p (id INT PRIMARY KEY, v INT)",
				"INSERT INTO p VALUES (1,10),(2,20),(3,30)",
				"UPDATE p SET id = id + 1 ORDER BY id DESC",
				"CREATE TABLE u (id INT PRIMARY KEY, pos INT, UNIQUE KEY (pos))",
				"INSERT INTO u VALUES (1,1),(2,2),(3,3)",
				"UPDATE u SET pos = pos + 1 WHERE pos >= 2 ORDER BY pos DESC",
				"CREATE TABLE tr (id INT PRIMARY KEY, parent INT, FOREIGN KEY (parent) REFERENCES tr (id))",
				"INSERT INTO tr VALUES (1, NULL), (2, 1), (3, 2), (4, 3)",
				"DELETE FROM tr WHERE id >= 2 ORDER BY id DESC LIMIT 2",
			} {
				mustExec(t, db, ctx, s)
			}
			if _, err := db.Exec(ctx, "UPDATE u SET pos = pos + 1 WHERE pos >= 2"); err == nil {
				t.Errorf("UPDATE u in table order: want a duplicate key error (MySQL 1062)")
			}
			if _, err := db.Exec(ctx, "DELETE FROM tr"); err == nil {
				t.Errorf("DELETE FROM tr in key order: want a foreign key error (MySQL 1451)")
			}
			mustExec(t, db, ctx, "DELETE FROM tr ORDER BY id DESC")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"keyless limit", "SELECT a, b FROM k ORDER BY a, b", "1|3;1|98;2|1;3|1"},
				{"pk shift", "SELECT * FROM p ORDER BY id", "2|10;3|20;4|30"},
				{"unique shift", "SELECT * FROM u ORDER BY id", "1|1;2|3;3|4"},
				{"tree deleted", "SELECT COUNT(*) FROM tr", "0"},
			})
		})
	}
}
