package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestInsertValuesDefaultCall pins MySQL 8.4: DEFAULT(col) inside an
// INSERT ... VALUES expression is col's default (it failed with "unknown
// function: DEFAULT"), next to the bare DEFAULT keyword.
func TestInsertValuesDefaultCall(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE ins (id INT AUTO_INCREMENT PRIMARY KEY, a INT DEFAULT 5, b VARCHAR(10) DEFAULT 'x')")
	mustExec(t, db, ctx, "INSERT INTO ins (a, b) VALUES (DEFAULT, DEFAULT), (1, CONCAT(DEFAULT(b), 'y')), (DEFAULT(a) + 1, 'z')")
	if got, want := rowsToStr(t, db, ctx, "SELECT a, b FROM ins ORDER BY id"), "5|x;1|xy;6|z"; got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
}
