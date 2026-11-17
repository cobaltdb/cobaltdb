package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSessionLockAndConnectionCollation pins MySQL 8.4's results:
// IS_USED_LOCK inside IS [NOT] NULL is evaluated (it failed with
// "FUNCTION is_used_lock does not exist"), and SET NAMES cs COLLATE c
// makes @@collation_connection read c.
func TestSessionLockAndConnectionCollation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	q := "SELECT GET_LOCK('lk', 0), IS_USED_LOCK('lk') IS NOT NULL, IS_USED_LOCK('free') IS NULL, RELEASE_LOCK('lk')"
	if got := rowsToStr(t, db, ctx, q); got != "1|true|true|1" {
		t.Errorf("%s = %s", q, got)
	}
	mustExec(t, db, ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci")
	if got := rowsToStr(t, db, ctx, "SELECT @@collation_connection, @@character_set_connection"); got != "utf8mb4_unicode_ci|utf8mb4" {
		t.Errorf("after SET NAMES ... COLLATE: %s", got)
	}
}
