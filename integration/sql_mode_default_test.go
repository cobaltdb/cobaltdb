package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSQLModeDefaultRestoresStrict pins SET sql_mode = DEFAULT and SET
// SESSION sql_mode = @@GLOBAL.sql_mode restoring the server's strict mode:
// DEFAULT evaluated to NULL and @@GLOBAL.sql_mode read the session's
// value, so both left the session non-strict and bad values were stored
// silently. SET time_zone = DEFAULT was refused (1298).
func TestSQLModeDefaultRestoresStrict(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE sm (id INT PRIMARY KEY, t TINYINT)")
	for _, restore := range []string{"SET sql_mode = DEFAULT", "SET SESSION sql_mode = @@GLOBAL.sql_mode"} {
		mustExec(t, db, ctx, "SET sql_mode = ''")
		if got := rowsToStr(t, db, ctx, "SELECT @@GLOBAL.sql_mode"); got != "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION" {
			t.Errorf("@@GLOBAL.sql_mode in a non-strict session = %q", got)
		}
		mustExec(t, db, ctx, restore)
		if got := rowsToStr(t, db, ctx, "SELECT @@sql_mode"); got != "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION" {
			t.Errorf("%s: @@sql_mode = %q", restore, got)
		}
		if _, err := db.Exec(ctx, "INSERT INTO sm VALUES (1, 300)"); err == nil {
			t.Errorf("%s: an out-of-range value was stored (session not strict)", restore)
			mustExec(t, db, ctx, "DELETE FROM sm")
		}
	}
	mustExec(t, db, ctx, "SET time_zone = '+03:00'")
	mustExec(t, db, ctx, "SET time_zone = DEFAULT")
	if got := rowsToStr(t, db, ctx, "SELECT @@time_zone"); got != "SYSTEM" {
		t.Errorf("@@time_zone after DEFAULT = %q", got)
	}
}
