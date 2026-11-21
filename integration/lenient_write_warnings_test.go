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

	// TIME: an unreadable value is 1265 and keeps the time it starts
	// with ('12abc' is 00:00:12), one written in full but out of range is
	// 1264; too many bits for BIT(n) is 1264 (they were 1292 and 1265).
	mustExec(t, db, ctx, "CREATE TABLE tw (id INT PRIMARY KEY, g TIME, h BIT(2), t TIME)")
	mustExec(t, db, ctx, "INSERT INTO tw VALUES (1, '12abc', 7, '-900:00:00')")
	if got, want := rowsToStr(t, db, ctx, "SHOW WARNINGS"), "Warning|1265|Data truncated for column 'g' at row 1;"+
		"Warning|1264|Out of range value for column 'h' at row 1;Warning|1264|Out of range value for column 't' at row 1"; got != want {
		t.Errorf("TIME/BIT warnings:\n got %s\nwant %s", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT g, h + 0, t FROM tw"), "00:00:12|3|-838:59:59"; got != want {
		t.Errorf("TIME/BIT values = %s, want %s", got, want)
	}
}
