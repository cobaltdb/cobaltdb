package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestEnumNotNullImplicitDefault pins MySQL 8.4: a NOT NULL ENUM declared
// without DEFAULT defaults to its first member, in strict mode too (an
// INSERT leaving it out failed with 1364), for SET col = DEFAULT, with
// INSERT triggers and in the rows ALTER TABLE ADD COLUMN fills; a NOT NULL
// SET without DEFAULT is still 1364.
func TestEnumNotNullImplicitDefault(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE e1 (id INT PRIMARY KEY, e ENUM('x','y') NOT NULL)")
	mustExec(t, db, ctx, "INSERT INTO e1 (id) VALUES (1)")
	mustExec(t, db, ctx, "INSERT INTO e1 VALUES (2, 'y')")
	mustExec(t, db, ctx, "UPDATE e1 SET e = DEFAULT WHERE id = 2")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, e FROM e1 ORDER BY id"), "1|x;2|x"; got != want {
		t.Errorf("ENUM implicit default = %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE e2 (id INT, e ENUM('p','q') NOT NULL)")
	mustExec(t, db, ctx, "CREATE TRIGGER e2t BEFORE INSERT ON e2 FOR EACH ROW SET NEW.id = NEW.id * 10")
	mustExec(t, db, ctx, "INSERT INTO e2 (id) VALUES (1)")
	mustExec(t, db, ctx, "ALTER TABLE e2 ADD COLUMN f ENUM('m','n') NOT NULL")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, e, f FROM e2"), "10|p|m"; got != want {
		t.Errorf("trigger/ADD COLUMN ENUM default = %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE e3 (id INT, s SET('a','b') NOT NULL)")
	if _, err := db.Exec(ctx, "INSERT INTO e3 (id) VALUES (1)"); err == nil || !strings.Contains(err.Error(), "doesn't have a default value") {
		t.Errorf("SET NOT NULL without default: %v, want 1364", err)
	}
}
