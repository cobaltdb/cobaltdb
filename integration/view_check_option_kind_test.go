package integration

import (
	"context"
	"testing"
)

// TestViewCheckOptionKindAndDropTriggerIfExists pins MySQL 8.4's results:
// information_schema.VIEWS.CHECK_OPTION is CASCADED for WITH [CASCADED]
// CHECK OPTION and LOCAL for WITH LOCAL CHECK OPTION (it was always NONE),
// and DROP TRIGGER IF EXISTS of a missing trigger succeeds (it failed).
func TestViewCheckOptionKindAndDropTriggerIfExists(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE vt (a INT)",
		"CREATE VIEW v9 AS SELECT a FROM vt WHERE a < 5 WITH CHECK OPTION",
		"CREATE VIEW v10 AS SELECT a FROM vt WHERE a < 5 WITH LOCAL CHECK OPTION",
		"CREATE VIEW v11 AS SELECT a FROM vt WITH CASCADED CHECK OPTION",
		"CREATE VIEW v12 AS SELECT a FROM vt",
	} {
		mustExec(t, db, ctx, q)
	}
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, CHECK_OPTION FROM information_schema.VIEWS ORDER BY TABLE_NAME"); got != "v10|LOCAL;v11|CASCADED;v12|NONE;v9|CASCADED" {
		t.Fatalf("CHECK_OPTION = %s", got)
	}
	mustExec(t, db, ctx, "DROP TRIGGER IF EXISTS nosuch")
	if _, err := db.Exec(ctx, "DROP TRIGGER nosuch"); err == nil {
		t.Fatal("DROP TRIGGER of a missing trigger succeeded")
	}
}
