package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Multi-table DELETE and UPDATE (MySQL's DELETE t FROM t JOIN ..., DELETE
// FROM t USING ..., UPDATE t JOIN ... SET) had their own row handling:
//   - the parser folded every ON condition into WHERE, so DELETE ... LEFT
//     JOIN c ... WHERE c.id IS NULL (removing orphans) deleted nothing;
//   - target rows were read from the table tree, so rows the transaction
//     had inserted or updated were not deleted or updated;
//   - DELETE wrote the tree directly, so ROLLBACK lost the deleted rows;
//   - only the first primary-key column identified a row, so composite
//     keys were never deleted or updated;
//   - UPDATE skipped UNIQUE and CHECK validation.
//
// The joins now only find the target rows; the single-table paths change
// them. Expected results are MySQL 8.4's.
func TestMultiTableDeleteAndUpdate(t *testing.T) {
	for _, disk := range []bool{false, true} {
		path := ":memory:"
		if disk {
			path = filepath.Join(t.TempDir(), "mt.db")
		}
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		run := func(stmts ...string) {
			t.Helper()
			for _, s := range stmts {
				mustExec(t, db, ctx, s)
			}
		}
		expect := func(q, want string) {
			t.Helper()
			if got := rowsToStr(t, db, ctx, q); got != want {
				t.Errorf("disk=%v %s = %q, want %q", disk, q, got, want)
			}
		}
		run("CREATE TABLE c (id INT PRIMARY KEY, name VARCHAR(10))",
			"CREATE TABLE o (id INT PRIMARY KEY, cid INT, note VARCHAR(10), u INT UNIQUE, CHECK (note <> 'bad'))",
			"INSERT INTO c VALUES (1, 'a'), (2, 'b')",
			"INSERT INTO o VALUES (10, 1, 'n10', 10), (11, 3, 'n11', 11), (12, NULL, 'n12', 12), (13, 2, 'n13', 13)")

		run("DELETE o FROM o LEFT JOIN c ON c.id = o.cid WHERE c.id IS NULL")
		expect("SELECT id FROM o ORDER BY id", "10;13")

		run("BEGIN", "INSERT INTO o VALUES (20, 9, 'n20', 20)", "UPDATE o SET cid = 8 WHERE id = 13",
			"DELETE FROM o USING o LEFT JOIN c ON c.id = o.cid WHERE c.id IS NULL")
		expect("SELECT id FROM o ORDER BY id", "10")
		run("ROLLBACK")
		expect("SELECT id, cid FROM o ORDER BY id", "10|1;13|2")

		run("BEGIN", "INSERT INTO o VALUES (20, 1, 'n20', 20)", "INSERT INTO c VALUES (3, 'c')",
			"UPDATE o SET cid = 3 WHERE id = 13", "UPDATE o JOIN c ON c.id = o.cid SET o.note = c.name")
		expect("SELECT id, cid, note FROM o ORDER BY id", "10|1|a;13|3|c;20|1|a")
		run("ROLLBACK")
		expect("SELECT id, cid, note FROM o ORDER BY id", "10|1|n10;13|2|n13")

		run("CREATE TABLE p (a INT, b INT, v VARCHAR(10), PRIMARY KEY (a, b))",
			"INSERT INTO p VALUES (1, 1, ''), (1, 2, ''), (2, 1, '')",
			"UPDATE p JOIN c ON c.id = p.b SET p.v = c.name WHERE p.a = 1")
		expect("SELECT a, b, v FROM p ORDER BY a, b", "1|1|a;1|2|b;2|1|")
		run("DELETE p FROM p JOIN c ON c.id = p.b WHERE p.a = 1 AND c.id = 2")
		expect("SELECT a, b FROM p ORDER BY a, b", "1|1;2|1")

		for _, bad := range []string{
			"UPDATE o JOIN c ON c.id = o.cid SET o.u = 7", // two rows, one UNIQUE value
			"UPDATE o JOIN c ON c.id = o.cid SET o.note = 'bad' WHERE o.id = 10",
		} {
			if _, err := db.Exec(ctx, bad); err == nil {
				t.Errorf("disk=%v %s: accepted", disk, bad)
			}
		}
		expect("SELECT id, note FROM o ORDER BY id", "10|n10;13|n13")
		_ = db.Close()
	}
}
