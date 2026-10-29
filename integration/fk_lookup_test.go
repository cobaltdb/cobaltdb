package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestForeignKeyLookups: a child INSERT checked its parent by scanning the
// whole parent table, and a parent DELETE/UPDATE found its children by
// scanning the whole child table even when an index covered the foreign
// key. Parents are now found by primary key and children through an index
// on the foreign key columns; these cases pin that the lookups see the
// same rows the scans did (pending writes, tombstones, composite keys,
// values of another type), on disk (implicit transactions) and in memory.
func TestForeignKeyLookups(t *testing.T) {
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "fk.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			testForeignKeyLookups(t, db, ctx)
		})
	}
}

func testForeignKeyLookups(t *testing.T, db *engine.DB, ctx context.Context) {
	for _, s := range []string{
		"CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)",
		"CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE)",
		"CREATE INDEX c_pid ON c (pid)",
		"CREATE TABLE r (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))", // RESTRICT, no index
		"CREATE TABLE n (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON DELETE SET NULL)",
		"CREATE UNIQUE INDEX n_pid ON n (pid)",
		"CREATE TABLE cp (a INTEGER, b TEXT, PRIMARY KEY (a, b))",
		"CREATE TABLE cc (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, FOREIGN KEY (a, b) REFERENCES cp (a, b) ON DELETE CASCADE)",
		"CREATE INDEX cc_ab ON cc (a, b)",
		"INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
		"INSERT INTO c VALUES (10, 1), (11, 1), (12, 2), (13, NULL)",
		"INSERT INTO r VALUES (20, 3)",
		"INSERT INTO n VALUES (30, 4)",
		"INSERT INTO cp VALUES (1, 'x'), (1, 'y')",
		"INSERT INTO cc VALUES (40, 1, 'x'), (41, 1, 'y')",
		"INSERT INTO c VALUES (14, '2')", // text value for an INTEGER parent key
	} {
		mustExec(t, db, ctx, s)
	}
	for _, s := range []string{
		"INSERT INTO c VALUES (15, 99)",
		"INSERT INTO cc VALUES (42, 1, 'z')",
		"INSERT INTO cc VALUES (42, 2, 'x')",
		"DELETE FROM p WHERE id = 3",
		"UPDATE c SET pid = 98 WHERE id = 10",
	} {
		if _, err := db.Exec(ctx, s); err == nil {
			t.Errorf("%s: foreign key violation not detected", s)
		}
	}

	// A parent inserted in the same transaction is found; one deleted in it
	// is not; a child inserted in it is cascaded.
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "INSERT INTO p VALUES (5, 'e')")
	mustExec(t, db, ctx, "INSERT INTO c VALUES (16, 5)")
	mustExec(t, db, ctx, "DELETE FROM p WHERE id = 5")
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (17, 5)"); err == nil {
		t.Error("child of a parent deleted in the transaction was accepted")
	}
	mustExec(t, db, ctx, "ROLLBACK")

	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "INSERT INTO c VALUES (18, 2)")
	mustExec(t, db, ctx, "DELETE FROM c WHERE id = 12")
	mustExec(t, db, ctx, "UPDATE p SET id = 20 WHERE id = 2") // cascades to 14 and 18, not 12
	mustExec(t, db, ctx, "COMMIT")
	mustExec(t, db, ctx, "DELETE FROM p WHERE id = 1") // cascades to 10 and 11
	mustExec(t, db, ctx, "DELETE FROM p WHERE id = 4") // SET NULL through a unique index
	mustExec(t, db, ctx, "DELETE FROM cp WHERE b = 'x'")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"cascaded children", "SELECT id, pid FROM c ORDER BY id", "13|NULL;14|20;18|20"},
		{"set null", "SELECT id, pid FROM n", "30|NULL"},
		{"composite cascade", "SELECT id FROM cc", "41"},
		{"parents", "SELECT id FROM p ORDER BY id", "3;20"},
	})
}
