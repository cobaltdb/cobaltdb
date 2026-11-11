package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSetTimestampFixesSessionClock pins MySQL's SET timestamp: NOW()
// and the other statement-time functions (UNIX_TIMESTAMP(), CURRENT_DATE,
// UTC_TIMESTAMP(), column defaults) return that time until SET timestamp
// = DEFAULT (or 0); fractions are kept. mysqlbinlog replays rely on it.
// SET timestamp was accepted and ignored.
func TestSetTimestampFixesSessionClock(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "SET time_zone = '+00:00'")
	mustExec(t, db, ctx, "SET timestamp = 1558818549")
	if got, want := rowsToStr(t, db, ctx, "SELECT NOW(), UNIX_TIMESTAMP(), CURRENT_DATE, UTC_TIMESTAMP()"),
		"2019-05-25 21:09:09|1558818549|2019-05-25|2019-05-25 21:09:09"; got != want {
		t.Fatalf("fixed clock = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE t1 (i INT, d DATETIME DEFAULT CURRENT_TIMESTAMP)")
	mustExec(t, db, ctx, "INSERT INTO t1 (i) VALUES (1)")
	if got := rowsToStr(t, db, ctx, "SELECT d FROM t1"); got != "2019-05-25 21:09:09" {
		t.Fatalf("default = %s", got)
	}
	mustExec(t, db, ctx, "SET timestamp = 1558818549.25")
	if got := rowsToStr(t, db, ctx, "SELECT NOW(6)"); got != "2019-05-25 21:09:09.250000" {
		t.Fatalf("NOW(6) = %s", got)
	}
	mustExec(t, db, ctx, "SET timestamp = DEFAULT")
	if got := rowsToStr(t, db, ctx, "SELECT YEAR(NOW()) > 2020"); got != "true" && got != "1" {
		t.Fatalf("after DEFAULT YEAR(NOW()) > 2020 = %s", got)
	}
}
