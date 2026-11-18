package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestLenientWriteWarnings pins MySQL's warnings for values a
// non-strict write converts: '12abc' into an INT and text into a FLOAT
// are 1265 "Data truncated" (they were 1366), an impossible date is 1264
// "Out of range value" and text that is no date 1265 (both were 1292),
// and a NOT NULL column without a default left out of the INSERT is 1364
// (no warning was recorded).
func TestLenientWriteWarnings(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "CREATE TABLE n (id INT PRIMARY KEY AUTO_INCREMENT, i INT NOT NULL, d DATE, dt DATETIME, f FLOAT)")
	mustExec(t, db, ctx, "INSERT INTO n (i, d, dt, f) VALUES ('12abc', '2024-02-30', 'garbage', 'x')")
	got := rowsToStr(t, db, ctx, "SHOW WARNINGS")
	for _, want := range []string{
		"Warning|1265|Data truncated for column 'i' at row 1",
		"Warning|1264|Out of range value for column 'd' at row 1",
		"Warning|1265|Data truncated for column 'dt' at row 1",
		"Warning|1265|Data truncated for column 'f' at row 1",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW WARNINGS lacks %q:\n%s", want, got)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO n (d) VALUES ('2024-01-01')")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != "Warning|1364|Field 'i' doesn't have a default value" {
		t.Errorf("omitted NOT NULL column: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT i, d, dt, f FROM n ORDER BY id"); got != "12|0000-00-00|0000-00-00 00:00:00|0;0|2024-01-01|NULL|NULL" {
		t.Errorf("rows = %s", got)
	}
}
