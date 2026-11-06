package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A column-level UNIQUE without a name (`email VARCHAR(255) UNIQUE`, what
// every ORM emits) had no index: each INSERT, UPDATE and COMMIT checked it
// by reading and decoding the whole table (loading 40,000 rows took 7
// minutes; each later INSERT 46 ms), `WHERE email = ?` scanned the table,
// and `ALTER TABLE ... DROP INDEX email` - how ORMs drop the constraint -
// failed with "index not found". It is now a unique index named after the
// column, as in MySQL.
func TestUniqueColumnIsAnIndex(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "uq.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, "CREATE TABLE users (id INTEGER PRIMARY KEY, email VARCHAR(255) UNIQUE, name TEXT)")
	mustExec(t, db, "INSERT INTO users VALUES (1, 'a@x', 'a'), (2, 'b@x', 'b')")

	if cols := db.catalog.UniqueColumnsWithoutIndex("users"); len(cols) != 0 {
		t.Fatalf("UNIQUE columns without an index: %v", cols)
	}
	before, _ := db.catalog.ScanCounts()
	if got := scalar(t, db, "SELECT id FROM users WHERE email = 'b@x'"); got != "2" {
		t.Fatalf("lookup: %s", got)
	}
	if after, _ := db.catalog.ScanCounts(); after != before {
		t.Errorf("WHERE email = ? read the whole table")
	}
	_, err = db.Exec(ctx, "INSERT INTO users VALUES (3, 'a@x', 'dup')")
	if err == nil || !strings.Contains(err.Error(), "UNIQUE") {
		t.Fatalf("duplicate email: %v", err)
	}
	var dup *catalog.DuplicateKeyError
	if !errors.As(err, &dup) || dup.MySQLMessage() != "Duplicate entry 'a@x' for key 'users.email'" {
		t.Errorf("duplicate message: %v", err)
	}
	// An UPDATE onto a taken value fails too.
	if _, err := db.Exec(ctx, "UPDATE users SET email = 'a@x' WHERE id = 2"); err == nil {
		t.Fatal("UPDATE to a duplicate email succeeded")
	}

	// ADD COLUMN ... UNIQUE gets its index; one whose DEFAULT collides on
	// the existing rows is refused and leaves no column behind.
	mustExec(t, db, "ALTER TABLE users ADD COLUMN handle VARCHAR(40) UNIQUE")
	if cols := db.catalog.UniqueColumnsWithoutIndex("users"); len(cols) != 0 {
		t.Fatalf("after ADD COLUMN: UNIQUE columns without an index: %v", cols)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE users ADD COLUMN code VARCHAR(4) NOT NULL DEFAULT 'x' UNIQUE"); err == nil {
		t.Fatal("ADD COLUMN UNIQUE with a colliding DEFAULT succeeded")
	}
	if _, err := db.Exec(ctx, "SELECT code FROM users"); err == nil {
		t.Fatal("the refused column was left behind")
	}
	// MODIFY adding UNIQUE.
	mustExec(t, db, "ALTER TABLE users MODIFY name TEXT UNIQUE")
	if cols := db.catalog.UniqueColumnsWithoutIndex("users"); len(cols) != 0 {
		t.Fatalf("after MODIFY: UNIQUE columns without an index: %v", cols)
	}

	// DROP INDEX removes the constraint, as in MySQL.
	mustExec(t, db, "ALTER TABLE users DROP INDEX email")
	mustExec(t, db, "INSERT INTO users (id, email, name) VALUES (3, 'a@x', 'c')")
	if got := scalar(t, db, "SELECT COUNT(*) FROM users WHERE email = 'a@x'"); got != "2" {
		t.Fatalf("after DROP INDEX: %s rows with the email", got)
	}

	// A database from before this change: the table was created with the
	// column flag only. Opening it gives the column its index.
	if err := db.catalog.CreateTable(&query.CreateTableStmt{Table: "legacy", Columns: []*query.ColumnDef{
		{Name: "id", Type: query.TokenInteger, PrimaryKey: true},
		{Name: "tag", Type: query.TokenText, Unique: true},
	}}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "INSERT INTO legacy VALUES (1, 't1'), (2, 't2')")
	if cols := db.catalog.UniqueColumnsWithoutIndex("legacy"); len(cols) != 1 {
		t.Fatalf("legacy table: %v, want one unindexed UNIQUE column", cols)
	}
	if err := db.persistSchema(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if cols := db.catalog.UniqueColumnsWithoutIndex("legacy"); len(cols) != 0 {
		t.Fatalf("after reopening: UNIQUE columns without an index: %v", cols)
	}
	if _, err := db.Exec(ctx, "INSERT INTO legacy VALUES (3, 't1')"); err == nil {
		t.Fatal("after reopening: duplicate tag accepted")
	}
	if got := scalar(t, db, "SELECT id FROM legacy WHERE tag = 't2'"); got != "2" {
		t.Fatalf("after reopening: lookup %s", got)
	}
}

// ON UPDATE CASCADE of a self-referencing key reaches the row being
// updated. With a unique index on the column the update failed: directly
// with "failed to delete from index ...: key not found" (the cascade had
// moved the row's index entry), buffered with a duplicate of the row's own
// new value. Every UNIQUE column has an index now, so this was hit by
// `code TEXT UNIQUE REFERENCES t(code) ON UPDATE CASCADE`.
func TestSelfReferencingCascadeWithUniqueIndex(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"memory", "disk-autocommit", "disk-transaction"} {
		t.Run(mode, func(t *testing.T) {
			var db *DB
			var err error
			if mode == "memory" {
				db = openRegressionDB(t)
			} else if db, err = Open(filepath.Join(t.TempDir(), "c.db"), DefaultOptions()); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mustExec(t, db, "CREATE TABLE s (id INTEGER PRIMARY KEY, code TEXT UNIQUE, FOREIGN KEY (code) REFERENCES s(code) ON UPDATE CASCADE)")
			mustExec(t, db, "INSERT INTO s VALUES (1, NULL)")
			mustExec(t, db, "UPDATE s SET code = 'A' WHERE id = 1")
			if mode == "disk-transaction" {
				tx, err := db.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, "UPDATE s SET code = 'B' WHERE id = 1"); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			} else if _, err := db.Exec(ctx, "UPDATE s SET code = 'B' WHERE id = 1"); err != nil {
				t.Fatal(err)
			}
			if got := scalar(t, db, "SELECT COUNT(*) FROM s WHERE code = 'B'"); got != "1" {
				t.Fatalf("rows found through the index for the new code: %s", got)
			}
			if got := scalar(t, db, "SELECT COUNT(*) FROM s WHERE code = 'A'"); got != "0" {
				t.Fatalf("rows found for the old code: %s", got)
			}
		})
	}
}

// A row refused by its second unique index left its first index's entry
// behind on the direct path (in-memory databases): outside a transaction
// the added entries were not tracked, so the cleanup removed none, and
// the first column's value was refused from then on. Every UNIQUE column
// is an index now, so `u1 TEXT UNIQUE, u2 TEXT UNIQUE` hit it.
func TestRefusedRowLeavesNoIndexEntry(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"memory", "disk"} {
		for _, ddl := range []string{
			"CREATE TABLE m (id INTEGER PRIMARY KEY, u1 TEXT UNIQUE, u2 TEXT UNIQUE)",
			"CREATE TABLE m (id INTEGER PRIMARY KEY, u1 TEXT, u2 TEXT, UNIQUE KEY k1 (u1), UNIQUE KEY k2 (u2))",
		} {
			t.Run(mode+"/"+ddl[strings.Index(ddl, "u1"):strings.Index(ddl, "u1")+8], func(t *testing.T) {
				var db *DB
				var err error
				if mode == "memory" {
					db = openRegressionDB(t)
				} else if db, err = Open(filepath.Join(t.TempDir(), "l.db"), DefaultOptions()); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = db.Close() }()
				mustExec(t, db, ddl)
				mustExec(t, db, "INSERT INTO m VALUES (1, 'x', 'p')")
				if _, err := db.Exec(ctx, "INSERT INTO m VALUES (4, 'z', 'p')"); err == nil {
					t.Fatal("duplicate u2 accepted")
				}
				if _, err := db.Exec(ctx, "INSERT IGNORE INTO m VALUES (5, 'w', 'p')"); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Exec(ctx, "INSERT INTO m VALUES (6, 'z', 'r')"); err != nil {
					t.Fatalf("the refused row's u1 is still taken: %v", err)
				}
				if _, err := db.Exec(ctx, "INSERT INTO m VALUES (7, 'w', 's')"); err != nil {
					t.Fatalf("the ignored row's u1 is still taken: %v", err)
				}
				if got := scalar(t, db, "SELECT COUNT(*) FROM m"); got != "3" {
					t.Fatalf("%s rows, want 3", got)
				}
			})
		}
	}
}
