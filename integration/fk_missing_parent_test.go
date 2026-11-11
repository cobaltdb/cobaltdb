package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestForeignKeyMissingParentTable pins MySQL's handling of a foreign key
// whose parent table does not exist: with FOREIGN_KEY_CHECKS=1, CREATE
// TABLE and ALTER TABLE ADD FOREIGN KEY fail with 1824 ("Failed to open
// the referenced table"); with checks off both are accepted (dumps create
// tables in any order). CREATE TABLE accepted it always, and ALTER TABLE
// refused it even with checks off.
func TestForeignKeyMissingParentTable(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, b INT)")
	for _, s := range []string{
		"CREATE TABLE x (a INT, FOREIGN KEY (a) REFERENCES nosuch (a))",
		"ALTER TABLE c ADD FOREIGN KEY (b) REFERENCES nosuch (a)",
	} {
		_, err := db.Exec(ctx, s)
		if err == nil || !strings.Contains(err.Error(), "Failed to open the referenced table 'nosuch'") {
			t.Errorf("%s: got %v, want 1824", s, err)
		}
	}
	for _, s := range []string{
		"SET FOREIGN_KEY_CHECKS = 0",
		"CREATE TABLE y (a INT, FOREIGN KEY (a) REFERENCES p (a))",
		"ALTER TABLE c ADD FOREIGN KEY (b) REFERENCES p (a)",
		"CREATE TABLE p (a INT PRIMARY KEY)",
		"SET FOREIGN_KEY_CHECKS = 1",
		"INSERT INTO p VALUES (1)",
		"INSERT INTO y VALUES (1)",
	} {
		mustExec(t, db, ctx, s)
	}
	if _, err := db.Exec(ctx, "INSERT INTO y VALUES (2)"); err == nil {
		t.Errorf("INSERT INTO y VALUES (2): want a foreign key error once p exists")
	}
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (1, 3)"); err == nil {
		t.Errorf("INSERT INTO c VALUES (1, 3): want a foreign key error once p exists")
	}
}
