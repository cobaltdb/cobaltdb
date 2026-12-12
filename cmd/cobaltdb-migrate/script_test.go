package main

import (
	"database/sql"
	"reflect"
	"testing"
)

func TestSplitSQLStatements(t *testing.T) {
	script := `-- create tables; with a semicolon in a comment
CREATE TABLE a (id INTEGER PRIMARY KEY, note TEXT);
/* block; comment */
INSERT INTO a VALUES (1, 'semi;colon ''quoted''');
INSERT INTO a VALUES (2, "dq;uote");

-- trailing comment only`
	got := splitSQLStatements(script)
	want := []string{
		"-- create tables; with a semicolon in a comment\nCREATE TABLE a (id INTEGER PRIMARY KEY, note TEXT)",
		"/* block; comment */\nINSERT INTO a VALUES (1, 'semi;colon ''quoted''')",
		`INSERT INTO a VALUES (2, "dq;uote")`,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("splitSQLStatements:\n got %q\nwant %q", got, want)
	}
}

// Multi-statement migration files used to fail with "unexpected token after
// statement": the whole file was sent as one Exec.
func TestMultiStatementMigrationApplies(t *testing.T) {
	db, err := sql.Open("cobaltdb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if err := ensureMigrationsTable(db); err != nil {
		t.Fatal(err)
	}
	m := Migration{Version: 1, Name: "init", UpSQL: "CREATE TABLE a (id INTEGER PRIMARY KEY);\nINSERT INTO a VALUES (1);\nINSERT INTO a VALUES (2);"}
	if err := applyMigration(db, m); err != nil {
		t.Fatalf("applyMigration: %v", err)
	}
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM a").Scan(&n); err != nil || n != 2 {
		t.Fatalf("rows after migration = %d (err %v), want 2", n, err)
	}

	// Applying the same version again (a second migrator) fails on the
	// version record and rolls its statements back.
	again := Migration{Version: 1, Name: "init", UpSQL: "INSERT INTO a VALUES (3);"}
	if err := applyMigration(db, again); err == nil {
		t.Fatal("re-applying an applied version succeeded")
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM a").Scan(&n); err != nil || n != 2 {
		t.Fatalf("rows after rejected re-apply = %d (err %v), want 2", n, err)
	}
}

// The old default DSN ("host=localhost port=4200") with the embedded driver
// silently created ./cobaltdb instead of reaching a server.
func TestValidateConnectionFlags(t *testing.T) {
	cases := []struct {
		driver, dsn string
		ok          bool
	}{
		{"mysql", "root:pw@tcp(127.0.0.1:3307)/cobaltdb", true},
		{"cobaltdb", "database=/tmp/app.db", true},
		{"mysql", "", false},
		{"cobaltdb", "host=localhost port=4200", false},
		{"cobaltdb", "cobaltdb://localhost:4200/db", false},
		{"postgres", "x", false},
	}
	for _, tc := range cases {
		if err := validateConnectionFlags(tc.driver, tc.dsn); (err == nil) != tc.ok {
			t.Errorf("validateConnectionFlags(%q, %q) error = %v, want ok=%v", tc.driver, tc.dsn, err, tc.ok)
		}
	}
}

func TestSplitSQLStatementsHashComments(t *testing.T) {
	script := `
# MySQL comment; with semicolon inside
CREATE TABLE t1 (id INT);
# trailing comment only;
`
	stmts := splitSQLStatements(script)
	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d: %#v", len(stmts), stmts)
	}
}
