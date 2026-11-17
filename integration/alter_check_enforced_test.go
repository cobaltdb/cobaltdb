package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterCheckEnforced pins MySQL 8.4's ALTER TABLE ... ALTER CHECK
// name [NOT] ENFORCED, which failed to parse ("expected SET DEFAULT or
// DROP DEFAULT after ALTER COLUMN CHECK"): NOT ENFORCED stops checking
// the constraint (named or generated t_chk_N; ALTER CONSTRAINT too), and
// ENFORCED keeps it.
func TestAlterCheckEnforced(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE d1 (id INT PRIMARY KEY, a INT, b VARCHAR(5), CHECK (a >= 0), CONSTRAINT ck_b CHECK (b <> ''))")
	mustExec(t, db, ctx, "ALTER TABLE d1 ALTER CHECK ck_b ENFORCED")
	if _, err := db.Exec(ctx, "INSERT INTO d1 VALUES (1, 0, '')"); err == nil || !strings.Contains(err.Error(), "ck_b") {
		t.Fatalf("ENFORCED check not checked: %v", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE d1 ALTER CHECK d1_chk_1 NOT ENFORCED")
	mustExec(t, db, ctx, "ALTER TABLE d1 ALTER CONSTRAINT ck_b NOT ENFORCED")
	mustExec(t, db, ctx, "INSERT INTO d1 VALUES (2, -5, '')")
	if got := rowsToStr(t, db, ctx, "SELECT id, a FROM d1"); got != "2|-5" {
		t.Errorf("rows = %s", got)
	}
}
