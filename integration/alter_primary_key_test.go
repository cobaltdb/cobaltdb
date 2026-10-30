package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ALTER TABLE ADD PRIMARY KEY failed ("changing the primary key ... is not
// supported") and DROP PRIMARY KEY did not parse, so migrations that add
// the key after creating a table (or move it) stopped. Rows are keyed by
// their primary key, so both rewrite every row under its new key.
func TestAlterTablePrimaryKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pk.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE a (x INT, y VARCHAR(10), v INT)")
	mustExec(t, db, ctx, "CREATE INDEX a_v ON a (v)")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (1, 'p', 10), (2, 'q', 20), (NULL, 'r', 30)")
	fails := func(sql, want string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: got %v, want an error containing %q", sql, err, want)
		}
	}
	fails("ALTER TABLE a ADD PRIMARY KEY (x)", "NULL")
	mustExec(t, db, ctx, "UPDATE a SET x = 2 WHERE y = 'r'")
	fails("ALTER TABLE a ADD PRIMARY KEY (x)", "duplicate entry")
	mustExec(t, db, ctx, "UPDATE a SET x = 3 WHERE y = 'r'")
	mustExec(t, db, ctx, "ALTER TABLE a ADD CONSTRAINT pk_a PRIMARY KEY (x)")
	fails("ALTER TABLE a ADD PRIMARY KEY (y)", "multiple primary key")
	fails("INSERT INTO a VALUES (3, 'dup', 40)", "duplicate")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"pk lookup", "SELECT y FROM a WHERE x = 3", "r"},
		{"index after rekey", "SELECT x FROM a WHERE v = 20", "2"},
	})
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE a"); !strings.Contains(got, "PRIMARY KEY (`x`)") || !strings.Contains(got, "`x` int NOT NULL") {
		t.Fatalf("SHOW CREATE TABLE: %s", got)
	}

	// A rolled-back DROP PRIMARY KEY restores the key.
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "ALTER TABLE a DROP PRIMARY KEY")
	mustExec(t, db, ctx, "ROLLBACK")
	fails("INSERT INTO a VALUES (3, 'dup', 40)", "duplicate")

	// The new key survives a reopen; so does a dropped one.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	fails("INSERT INTO a VALUES (3, 'dup', 40)", "duplicate")
	mustExec(t, db, ctx, "ALTER TABLE a DROP PRIMARY KEY")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (3, 'dup', 40)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "INSERT INTO a VALUES (5, 'n', 50)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows kept", "SELECT COUNT(*), COUNT(DISTINCT x), SUM(v) FROM a", "5|4|150"},
		{"index after drop", "SELECT y FROM a WHERE v = 40", "dup"},
	})

	// AUTO_INCREMENT must stay a key, as in MySQL.
	mustExec(t, db, ctx, "CREATE TABLE ai (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
	fails("ALTER TABLE ai DROP PRIMARY KEY", "auto column")
	fails("ALTER TABLE a DROP PRIMARY KEY", "check that column/key exists")

	// A case-insensitive key gets its folded index.
	mustExec(t, db, ctx, "CREATE TABLE ci (name VARCHAR(10) COLLATE utf8mb4_general_ci, n INT)")
	mustExec(t, db, ctx, "INSERT INTO ci VALUES ('Bob', 1), ('bob', 2)")
	fails("ALTER TABLE ci ADD PRIMARY KEY (name)", "duplicate")
	mustExec(t, db, ctx, "DELETE FROM ci WHERE n = 2")
	mustExec(t, db, ctx, "ALTER TABLE ci ADD PRIMARY KEY (name)")
	fails("INSERT INTO ci VALUES ('BOB', 3)", "duplicate")
	mustExec(t, db, ctx, "ALTER TABLE ci DROP PRIMARY KEY")
	mustExec(t, db, ctx, "INSERT INTO ci VALUES ('BOB', 3)")
}

// Another transaction's buffered writes are keyed by the old key, so the
// key cannot change under them.
func TestAlterPrimaryKeyRefusedWithPendingWrites(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "pk.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE a (x INT, v INT)")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO a VALUES (1, 1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE a ADD PRIMARY KEY (x)"); err == nil || !strings.Contains(err.Error(), "uncommitted writes") {
		t.Fatalf("ALTER with a pending write: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "ALTER TABLE a ADD PRIMARY KEY (x)")
	if got := rowsToStr(t, db, ctx, "SELECT v FROM a WHERE x = 1"); got != "1" {
		t.Fatalf("row after ALTER: %s", got)
	}
}

// MySQL refuses DROP PRIMARY KEY while a foreign key needs the key as its
// index (error 1553); it used to be dropped, leaving the constraint to
// scan the parent table.
func TestDropPrimaryKeyNeededByForeignKey(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE fkp (id INT PRIMARY KEY)",
		"CREATE TABLE fkc (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fkp(id))",
		"CREATE TABLE fkq (id INT PRIMARY KEY)",
		"CREATE TABLE fkd (id INT PRIMARY KEY, qid INT REFERENCES fkq)",
		"CREATE TABLE own (pid INT PRIMARY KEY, FOREIGN KEY (pid) REFERENCES fkp(id))",
		"CREATE TABLE fkp2 (id INT PRIMARY KEY)",
		"CREATE UNIQUE INDEX fkp2_id ON fkp2 (id)",
		"CREATE TABLE fkc2 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES fkp2(id))",
	} {
		mustExec(t, db, ctx, sql)
	}
	for _, table := range []string{"fkp", "fkq", "own"} {
		if _, err := db.Exec(ctx, "ALTER TABLE "+table+" DROP PRIMARY KEY"); err == nil ||
			!strings.Contains(err.Error(), "needed in a foreign key constraint") {
			t.Errorf("DROP PRIMARY KEY of %s: %v", table, err)
		}
	}
	// Another index serves the foreign key: allowed, as in MySQL.
	mustExec(t, db, ctx, "ALTER TABLE fkp2 DROP PRIMARY KEY")
	mustExec(t, db, ctx, "ALTER TABLE fkc DROP PRIMARY KEY")
}
