package engine

import (
	"context"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A foreign key got no index: every parent DELETE/UPDATE read the whole
// child table, and `WHERE parent_id = ?` scanned it. InnoDB creates one
// when no index starts with the key's columns, and ORMs written for MySQL
// (Prisma, Laravel, TypeORM, Sequelize) rely on it. Names follow MySQL
// 8.4: the constraint's name, or the first column of an unnamed key.
func TestForeignKeyGetsIndex(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "fk.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY ab (a, b))",
		"CREATE TABLE c1 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p(id))",
		"CREATE TABLE c2 (id INT PRIMARY KEY, qid INT, CONSTRAINT fk_named FOREIGN KEY (qid) REFERENCES p(id))",
		"CREATE TABLE c3 (id INT PRIMARY KEY, rid INT, KEY my_idx (rid), FOREIGN KEY (rid) REFERENCES p(id))",
		"CREATE TABLE c4 (id INT PRIMARY KEY, x INT, y INT, FOREIGN KEY (x, y) REFERENCES p(a, b))",
		"CREATE TABLE c6 (id INT PRIMARY KEY, sid INT)",
		"ALTER TABLE c6 ADD CONSTRAINT fk6 FOREIGN KEY (sid) REFERENCES p(id)",
		"CREATE TABLE c7 (tid INT, id INT, PRIMARY KEY (tid, id), FOREIGN KEY (tid) REFERENCES p(id))",
	} {
		mustExec(t, db, q)
	}
	want := map[string]string{
		"c1": "pid(pid)",
		"c2": "fk_named(qid)",
		"c3": "my_idx(rid)",
		"c4": "x(x,y)",
		"c6": "fk6(sid)",
		"c7": "",
	}
	for table, w := range want {
		var got []string
		for _, idx := range db.catalog.GetTableIndexes(table) {
			got = append(got, idx.Name+"("+strings.Join(idx.Columns, ",")+")")
		}
		sort.Strings(got)
		if strings.Join(got, " ") != w {
			t.Errorf("%s indexes: %v, want %q", table, got, w)
		}
	}

	// The index serves child lookups and the parent's reference checks.
	mustExec(t, db, "INSERT INTO p VALUES (1, 1, 1), (2, 2, 2)")
	mustExec(t, db, "INSERT INTO c1 VALUES (10, 1), (11, 2), (12, 2)")
	before, _ := db.catalog.ScanCounts()
	if got := scalar(t, db, "SELECT COUNT(*) FROM c1 WHERE pid = 2"); got != "2" {
		t.Fatalf("children of 2: %s", got)
	}
	if after, _ := db.catalog.ScanCounts(); after != before {
		t.Error("WHERE pid = ? read the whole child table")
	}

	// MySQL refuses to drop an index a foreign key needs (1553).
	for _, q := range []string{"ALTER TABLE c1 DROP INDEX pid", "DROP INDEX my_idx ON c3"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "needed in a foreign key constraint") {
			t.Errorf("%s: %v, want a refusal", q, err)
		}
	}
	// With another index serving the key, it can go.
	mustExec(t, db, "CREATE INDEX c3_other ON c3 (rid, id)")
	mustExec(t, db, "DROP INDEX my_idx ON c3")

	// An implicit index gives way to the user's, as in MySQL: a dump's
	// CREATE INDEX of the same name (written after the CREATE TABLE that
	// made it again) replaces it instead of failing, and an index that
	// serves the key makes it go.
	mustExec(t, db, "CREATE INDEX pid ON c1 (pid)")
	mustExec(t, db, "CREATE INDEX c2_both ON c2 (qid, id)")
	for table, w := range map[string]string{"c1": "pid(pid)", "c2": "c2_both(qid,id)"} {
		var got []string
		for _, idx := range db.catalog.GetTableIndexes(table) {
			got = append(got, idx.Name+"("+strings.Join(idx.Columns, ",")+")")
		}
		if strings.Join(got, " ") != w {
			t.Errorf("%s indexes after a user index: %v, want %q", table, got, w)
		}
	}

	// A database from before this change: the child table's foreign key
	// has no index. Opening it adds one.
	if err := db.catalog.CreateTable(&query.CreateTableStmt{
		Table: "legacy",
		Columns: []*query.ColumnDef{
			{Name: "id", Type: query.TokenInteger, PrimaryKey: true},
			{Name: "owner", Type: query.TokenInteger},
		},
		ForeignKeys: []*query.ForeignKeyDef{{Columns: []string{"owner"}, ReferencedTable: "p", ReferencedColumns: []string{"id"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if needs := db.catalog.ForeignKeysWithoutIndex("legacy"); len(needs) != 1 {
		t.Fatalf("legacy table: %v, want one foreign key without an index", needs)
	}
	if err := db.persistSchema(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	if needs := db.catalog.ForeignKeysWithoutIndex("legacy"); len(needs) != 0 {
		t.Fatalf("after reopening: foreign keys without an index: %v", needs)
	}
	var names []string
	for _, idx := range db.catalog.GetTableIndexes("legacy") {
		names = append(names, idx.Name)
	}
	if strings.Join(names, ",") != "owner" {
		t.Errorf("legacy indexes after reopening: %v, want [owner]", names)
	}
}

// InnoDB keeps a generated foreign key index after DROP FOREIGN KEY, but
// drops it once another key covers it, and a new constraint gets its own
// generated index instead of reusing one: after DROP FOREIGN KEY fk_post /
// ADD CONSTRAINT fk_post2, SHOW CREATE TABLE showed KEY `fk_post` (MySQL:
// `fk_post2`), and CREATE INDEX on the column kept the stale one beside
// it. Names are MySQL 8.4's.
func TestGeneratedForeignKeyIndexGivesWay(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (id INT PRIMARY KEY, pid INT, CONSTRAINT fk_post FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE c DROP FOREIGN KEY fk_post",
		"ALTER TABLE c ADD CONSTRAINT fk_post2 FOREIGN KEY (pid) REFERENCES p (id)",
		"CREATE TABLE c2 (id INT PRIMARY KEY, pid INT, CONSTRAINT f1 FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE c2 ADD CONSTRAINT f2 FOREIGN KEY (pid) REFERENCES p (id)",
		"CREATE TABLE d (id INT PRIMARY KEY, pid INT, CONSTRAINT g1 FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE d DROP FOREIGN KEY g1",
		"CREATE INDEX mine ON d (pid)",
		"CREATE TABLE e (id INT PRIMARY KEY, pid INT, CONSTRAINT h1 FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE e DROP FOREIGN KEY h1",
		"ALTER TABLE e ADD FOREIGN KEY (pid) REFERENCES p (id)",
		"CREATE TABLE k (id INT PRIMARY KEY, pid INT, KEY own (pid), CONSTRAINT k1 FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE k ADD CONSTRAINT k2 FOREIGN KEY (pid) REFERENCES p (id)",
		// A second unnamed key on the column keeps the index named after
		// it (Sequelize's sync alter); a taken name falls back to the column's.
		"CREATE TABLE u (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE u ADD FOREIGN KEY (pid) REFERENCES p (id) ON DELETE CASCADE",
		"CREATE TABLE v (id INT PRIMARY KEY, pid INT, KEY taken (id), CONSTRAINT v1 FOREIGN KEY (pid) REFERENCES p (id))",
		"ALTER TABLE v ADD CONSTRAINT taken FOREIGN KEY (pid) REFERENCES p (id)",
	} {
		mustExec(t, db, q)
	}
	for table, w := range map[string]string{"c": "fk_post2(pid)", "c2": "f2(pid)", "d": "mine(pid)", "e": "pid(pid)", "k": "own(pid)", "u": "pid(pid)", "v": "pid(pid) taken(id)"} {
		var got []string
		for _, idx := range db.catalog.GetTableIndexes(table) {
			got = append(got, idx.DisplayName()+"("+strings.Join(idx.Columns, ",")+")")
		}
		sort.Strings(got)
		if strings.Join(got, " ") != w {
			t.Errorf("%s indexes: %v, want %q", table, got, w)
		}
	}
	// The remaining index still guards the keys: it cannot be dropped.
	if _, err := db.Exec(context.Background(), "DROP INDEX f2 ON c2"); err == nil {
		t.Error("DROP INDEX of the only index two foreign keys use succeeded")
	}
}

// A self-referencing or cyclic ON DELETE CASCADE reaches the row being
// deleted and deletes it first; with an index on the key (every foreign
// key has one now) the statement then failed with "failed to delete from
// index ...: key not found" on the direct path.
func TestCyclicCascadeDeleteWithIndex(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"memory", "disk-autocommit", "disk-transaction"} {
		for _, rows := range []string{"(1, 1)", "(1, 2), (2, 1)"} {
			t.Run(mode+" "+rows, func(t *testing.T) {
				var db *DB
				var err error
				if mode == "memory" {
					db = openRegressionDB(t)
				} else if db, err = Open(filepath.Join(t.TempDir(), "c.db"), DefaultOptions()); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = db.Close() }()
				mustExec(t, db, "CREATE TABLE cyc (id INTEGER PRIMARY KEY, parent_id INTEGER)")
				mustExec(t, db, "INSERT INTO cyc VALUES "+rows)
				mustExec(t, db, "ALTER TABLE cyc ADD CONSTRAINT cyc_parent FOREIGN KEY (parent_id) REFERENCES cyc(id) ON DELETE CASCADE")
				if mode == "disk-transaction" {
					tx, err := db.Begin(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := tx.Exec(ctx, "DELETE FROM cyc WHERE id = 1"); err != nil {
						t.Fatal(err)
					}
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
				} else if _, err := db.Exec(ctx, "DELETE FROM cyc WHERE id = 1"); err != nil {
					t.Fatal(err)
				}
				if got := scalar(t, db, "SELECT COUNT(*) FROM cyc"); got != "0" {
					t.Fatalf("%s rows left", got)
				}
				if got := scalar(t, db, "SELECT COUNT(*) FROM cyc WHERE parent_id = 1"); got != "0" {
					t.Fatalf("index still finds %s rows", got)
				}
			})
		}
	}
}
