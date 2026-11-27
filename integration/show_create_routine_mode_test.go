package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestShowCreateRoutineSQLMode pins SHOW CREATE FUNCTION/PROCEDURE's
// sql_mode column: the mode routines run under, as information_schema
// and SHOW CREATE TRIGGER report it. It was empty, and mysqldump
// --routines writes an empty `SET sql_mode` before each routine from it, so a
// dump restored into MySQL created non-strict routines.
func TestShowCreateRoutineSQLMode(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE FUNCTION f1(x INT) RETURNS INT DETERMINISTIC RETURN x + 1")
	mustExec(t, db, ctx, "CREATE PROCEDURE p1() SELECT 1")
	for _, q := range []string{"SHOW CREATE FUNCTION f1", "SHOW CREATE PROCEDURE p1"} {
		got := rowsToStr(t, db, ctx, q)
		if parts := strings.Split(got, "|"); len(parts) < 2 || parts[1] != "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION" {
			t.Errorf("%s = %s", q, got)
		}
	}
}
