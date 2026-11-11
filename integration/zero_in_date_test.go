package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestZeroInDateKeptInNonStrictSession pins MySQL's dates with a zero
// month or day: a session without strict mode stores '2012-00-00' and
// '2012-05-00' as written (they were stored as 0000-00-00, losing the
// year and month), a strict session refuses them (1292), and INSERT IGNORE
// in a strict session stores the zero date. Results are MySQL 8.4's.
func TestZeroInDateKeptInNonStrictSession(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE zd (id INT PRIMARY KEY, dt DATETIME, d DATE)")
	if _, err := db.Exec(ctx, "INSERT INTO zd VALUES (1, '2012-00-00 00:00:00', '2012-05-00')"); err == nil || !strings.Contains(err.Error(), "2012-00-00") {
		t.Fatalf("strict insert: err = %v, want an incorrect datetime value", err)
	}
	mustExec(t, db, ctx, "INSERT IGNORE INTO zd VALUES (2, '2012-00-00 00:00:00', '2012-05-00')")
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO zd VALUES (3, '12-00-00', '2012-00-10'), (4, '2012-05-00 10:00:00', '2012-05-00')")
	mustExec(t, db, ctx, "INSERT INTO zd VALUES (5, '2012-02-30 00:00:00', '2012-13-00')")
	want := "2|0000-00-00 00:00:00|0000-00-00;3|2012-00-00 00:00:00|2012-00-10;4|2012-05-00 10:00:00|2012-05-00;5|0000-00-00 00:00:00|0000-00-00"
	if got := rowsToStr(t, db, ctx, "SELECT id, dt, d FROM zd ORDER BY id"); got != want {
		t.Fatalf("zd:\n got %s\nwant %s", got, want)
	}
}
