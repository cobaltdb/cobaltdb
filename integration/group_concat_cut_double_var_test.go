package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGroupConcatCutRowAndDoubleVariables pins MySQL 8.4: the GROUP_CONCAT
// cut warning names the row whose value passed group_concat_max_len
// ("Row 6 was cut", it was always "Row 1"), and a user variable holding a
// DOUBLE stays a DOUBLE (SET @f = 1e3; @f / 3 is 333.3333333333333, it was
// read back as the integer 1000 and divided as a DECIMAL).
func TestGroupConcatCutRowAndDoubleVariables(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE g (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "INSERT INTO g VALUES (1),(2),(3),(4),(5),(6),(7)")
	mustExec(t, db, ctx, "SET SESSION group_concat_max_len = 10")
	if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM g"); got != "1,2,3,4,5," {
		t.Errorf("GROUP_CONCAT = %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != "Warning|1260|Row 6 was cut by GROUP_CONCAT()" && got != "Warning|1105|Row 6 was cut by GROUP_CONCAT()" {
		t.Errorf("warnings = %q", got)
	}
	mustExec(t, db, ctx, "SET @f = 1e3, @g = 0.1e0 + 0.2e0, @d = 2.5")
	if got := rowsToStr(t, db, ctx, "SELECT @f / 3, @g * 10, @d / 2"); got != "333.3333333333333|3.0000000000000004|1.25" {
		t.Errorf("variables = %q", got)
	}
}
