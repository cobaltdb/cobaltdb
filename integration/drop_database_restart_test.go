package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// DROP DATABASE acts only on a name clients used for the database, and
// those names were kept in memory: after a restart `DROP DATABASE IF
// EXISTS app; CREATE DATABASE app` (test and install scripts) dropped
// nothing, and the next CREATE TABLE failed with "table already exists".
// The names are now kept in the catalog.
func TestDropDatabaseAfterRestart(t *testing.T) {
	path := t.TempDir() + "/dd.db"
	open := func() (*engine.DB, context.Context) {
		t.Helper()
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		return db, engine.WithSession(context.Background(), engine.NewSession())
	}
	db, ctx := open()
	for _, s := range []string{"CREATE DATABASE app", "USE app", "CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t VALUES (1)"} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, ctx = open()
	defer db.Close()
	for _, s := range []string{"DROP DATABASE IF EXISTS app", "CREATE DATABASE app", "USE app", "CREATE TABLE t (id INT PRIMARY KEY)"} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("after restart, %s: %v", s, err)
		}
	}
	// A name never used is still no way to empty the database.
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "DROP DATABASE IF EXISTS other"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	var n int
	rows.Next()
	if err := rows.Scan(&n); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if n != 1 {
		t.Errorf("rows after DROP DATABASE IF EXISTS other = %d, want 1", n)
	}
}
