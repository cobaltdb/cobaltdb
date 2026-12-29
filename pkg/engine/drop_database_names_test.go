package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// TestDropDatabaseForgetsName: DROP DATABASE of a name other than the
// session's forgets it (SHOW DATABASES, after a reopen too), counts the
// tables and views dropped, and the IF EXISTS / IF NOT EXISTS forms note
// 1008 / 1007 as MySQL does.
func TestDropDatabaseForgetsName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "names.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx, "CREATE DATABASE zq1", "CREATE DATABASE zq9",
		"CREATE TABLE a (i INT)", "CREATE TABLE b (i INT)", "CREATE VIEW v AS SELECT 1")
	r, err := db.Exec(ctx, "CREATE DATABASE IF NOT EXISTS zq1")
	if err != nil || r.RowsAffected != 1 {
		t.Fatalf("CREATE DATABASE IF NOT EXISTS: %v %v", r, err)
	}
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "Note,1007,Can't create database 'zq1'; database exists" {
		t.Errorf("1007 note: %s", got)
	}
	if r, err = db.Exec(ctx, "DROP DATABASE zq1"); err != nil || r.RowsAffected != 3 {
		t.Fatalf("DROP DATABASE: %v %v", r, err)
	}
	if _, err = db.Exec(ctx, "DROP DATABASE IF EXISTS zq1"); err != nil {
		t.Fatal(err)
	}
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != "Note,1008,Can't drop database 'zq1'; database doesn't exist" {
		t.Errorf("1008 note: %s", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx = WithSession(context.Background(), NewSession())
	if got := queryRowsText(t, db, ctx, "SHOW DATABASES LIKE 'zq%'"); got != "zq9" {
		t.Errorf("after reopen: %s", got)
	}
	if _, err := db.Exec(ctx, "DROP DATABASE zq1"); err == nil {
		t.Error("DROP DATABASE of a forgotten name: no error")
	}
}
