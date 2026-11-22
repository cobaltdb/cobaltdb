package integration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAutoIncrementAtBigintMax pins MySQL 8.4 at the end of a BIGINT
// AUTO_INCREMENT range: 9223372036854775807 is generated (it was refused
// as out of range: the value went through a float64), the next insert is a
// duplicate of it (1062), and a BIGINT UNSIGNED counter past the int64
// range fails with 1467 instead of starting over at 1.
func TestAutoIncrementAtBigintMax(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE a (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (9223372036854775806, 1)")
	mustExec(t, db, ctx, "INSERT INTO a (v) VALUES (2)")
	if _, err := db.Exec(ctx, "INSERT INTO a (v) VALUES (3)"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Errorf("third insert: %v, want a duplicate key error", err)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, v FROM a ORDER BY v"), "9223372036854775806|1;9223372036854775807|2"; got != want {
		t.Errorf("a = %q, want %q", got, want)
	}

	mustExec(t, db, ctx, "CREATE TABLE u (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO u VALUES (18446744073709551614, 1)")
	if _, err := db.Exec(ctx, "INSERT INTO u (v) VALUES (2)"); !errors.Is(err, catalog.ErrAutoIncrementExhausted) {
		t.Errorf("unsigned insert: %v, want ErrAutoIncrementExhausted", err)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, v FROM u"), "18446744073709551614|1"; got != want {
		t.Errorf("u = %q, want %q", got, want)
	}
}
