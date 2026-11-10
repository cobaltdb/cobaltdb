package integration

import "testing"

// An index named like a table (an unnamed UNIQUE on column zz of table zz,
// CREATE INDEX k ON k (...)) shared the table's entry in the
// transaction's tree cache: COMMIT wrote the index entries into the table
// tree, and every later read of the table failed with "failed to decode
// row". Seen running MySQL's mysql-test/t/insert (table t2 with
// UNIQUE(t2)).
func TestIndexNamedLikeItsTable(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE zz (id INT PRIMARY KEY, zz VARCHAR(50), UNIQUE(zz))")
	mustExec(t, db, ctx, "CREATE TABLE k (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "CREATE INDEX k ON k (v)")
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "INSERT INTO zz VALUES (1, 'a'), (2, 'b')")
	mustExec(t, db, ctx, "INSERT INTO k VALUES (1, 10), (2, 20)")
	mustExec(t, db, ctx, "UPDATE k SET v = 30 WHERE id = 1")
	mustExec(t, db, ctx, "COMMIT")
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "UPDATE zz SET zz = 'c' WHERE id = 1")
	mustExec(t, db, ctx, "DELETE FROM zz WHERE id = 2")
	mustExec(t, db, ctx, "COMMIT")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows", "SELECT id, zz FROM zz ORDER BY id", "1|c"},
		{"index lookup", "SELECT id FROM zz WHERE zz = 'c'", "1"},
		{"other table", "SELECT id, v FROM k ORDER BY id", "1|30;2|20"},
		{"other index", "SELECT id FROM k WHERE v = 30", "1"},
	})
	if _, err := db.Exec(ctx, "INSERT INTO zz VALUES (3, 'c')"); err == nil {
		t.Fatal("the unique index named like its table did not reject a duplicate")
	}
}
