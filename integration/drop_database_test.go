package integration

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// DROP DATABASE did not parse, so EF Core's EnsureDeleted (and test suites
// that recreate their schema) failed. It now drops every object of the
// session's database; other names do not exist.
func TestDropDatabaseDropsSessionDatabaseObjects(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess := engine.NewSession()
	sess.SetSystemVariable("database", "app")
	ctx := engine.WithSession(context.Background(), sess)
	for _, sql := range []string{
		"CREATE TABLE parent (id INT PRIMARY KEY)",
		"CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id))",
		"INSERT INTO parent VALUES (1)",
		"INSERT INTO child VALUES (1, 1)",
		"CREATE INDEX child_pid ON child (pid)",
		"CREATE VIEW v AS SELECT id FROM child",
		"CREATE TRIGGER trg AFTER INSERT ON parent FOR EACH ROW BEGIN INSERT INTO child VALUES (NEW.id, NEW.id); END",
		"CREATE EVENT ev ON SCHEDULE EVERY 1 DAY STARTS CURRENT_TIMESTAMP + INTERVAL 1 DAY DO DELETE FROM child",
	} {
		mustExec(t, db, ctx, sql)
	}

	if _, err := db.Exec(ctx, "DROP DATABASE other"); !errors.Is(err, engine.ErrDatabaseNotFound) {
		t.Fatalf("DROP DATABASE of another name: %v", err)
	}
	mustExec(t, db, ctx, "DROP SCHEMA IF EXISTS other")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM child"); got != "1" {
		t.Fatalf("other database's drop touched the data: %s", got)
	}

	mustExec(t, db, ctx, "DROP DATABASE `APP`")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'app'"); got != "0" {
		t.Fatalf("objects left after DROP DATABASE: %s", got)
	}
	// Events go with the database, as in MySQL (they were kept).
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.EVENTS"); got != "0" {
		t.Fatalf("events left after DROP DATABASE: %s", got)
	}
	// The names are free again, and the drop survives a reopen.
	mustExec(t, db, ctx, "CREATE DATABASE app")
	mustExec(t, db, ctx, "CREATE TABLE parent (id INT PRIMARY KEY, name TEXT)")
	mustExec(t, db, ctx, "CREATE INDEX child_pid ON parent (name)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, ctx, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'app' ORDER BY 1"); got != "parent" {
		t.Fatalf("tables after reopen: %s", got)
	}
	mustExec(t, db, ctx, "INSERT INTO parent VALUES (1, 'a')")
}

func TestDropDatabaseWithoutSessionUsesDefaultName(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
	if _, err := db.Exec(ctx, "DROP DATABASE app"); !errors.Is(err, engine.ErrDatabaseNotFound) {
		t.Fatalf("DROP DATABASE app without a session: %v", err)
	}
	mustExec(t, db, ctx, "DROP DATABASE "+rowsToStr(t, db, ctx, "SELECT DATABASE()"))
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM t"); !strings.HasPrefix(got, "ERR:") {
		t.Fatal("table t survived DROP DATABASE")
	}
}

func TestAlterDatabaseIsAccepted(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, sql := range []string{
		"ALTER DATABASE CHARACTER SET utf8mb4",
		"ALTER DATABASE `app` CHARACTER SET = utf8mb4 COLLATE utf8mb4_0900_ai_ci",
		"ALTER SCHEMA app DEFAULT CHARSET latin1",
	} {
		mustExec(t, db, ctx, sql)
	}
	// A name a client used (USE, CREATE DATABASE) can be dropped from any
	// session.
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY)")
	mustExec(t, db, engine.WithSession(ctx, engine.NewSession()), "USE shop")
	mustExec(t, db, engine.WithSession(ctx, engine.NewSession()), "DROP DATABASE shop")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM t"); !strings.HasPrefix(got, "ERR:") {
		t.Fatalf("table t survived DROP DATABASE: %s", got)
	}
}
