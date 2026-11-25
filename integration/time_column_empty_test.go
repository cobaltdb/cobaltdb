package integration

import (
	"strings"
	"testing"
)

// A TIME column stores ” (what PHP forms send for an empty time) and a
// number with an exponent as 00:00:00 and refuses a date without a time,
// as MySQL 8.4 does in strict mode.
func TestTimeColumnEmptyAndDateOnlyText(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE tq (id INT PRIMARY KEY, t TIME)")
	mustExec(t, db, ctx, "INSERT INTO tq VALUES (1, ''), (2, ' '), (3, '1e3'), (4, '2024-02-29 10:00:00'), (5, '10:30')")
	mustExec(t, db, ctx, "UPDATE tq SET t = '' WHERE id = 5")
	if got := rowsToStr(t, db, ctx, "SELECT t FROM tq ORDER BY id"); got != "00:00:00;00:00:00;00:00:00;10:00:00;00:00:00" {
		t.Fatalf("got %q", got)
	}
	for _, v := range []string{"'2024-02-29'", "'x'", "'12e'"} {
		if _, err := db.Exec(ctx, "INSERT INTO tq VALUES (9, "+v+")"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "incorrect time value") {
			t.Fatalf("%s: %v", v, err)
		}
	}
}
