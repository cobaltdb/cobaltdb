package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CREATE EVENT failed to parse (dumps made with mysqldump --events did not
// load and scheduled cleanups could not be defined). Events now run on the
// scheduler: recurring ones every interval, one-time ones once (then
// dropped, or disabled with ON COMPLETION PRESERVE); ALTER EVENT ...
// DISABLE stops them; they survive a reopen.
func TestScheduledEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ev.db")
	ctx := context.Background()
	db, err := engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE tick (id INT AUTO_INCREMENT PRIMARY KEY, at DATETIME)",
		"CREATE TABLE once (n INT)",
		"CREATE EVENT e_tick ON SCHEDULE EVERY 1 SECOND DO INSERT INTO tick (at) VALUES (NOW())",
		"CREATE EVENT e_once ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 SECOND DO BEGIN DECLARE x INT DEFAULT 41; INSERT INTO once VALUES (x + 1); END",
		"CREATE EVENT e_keep ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 SECOND ON COMPLETION PRESERVE DO INSERT INTO once VALUES (7)",
		"CREATE EVENT IF NOT EXISTS e_keep ON SCHEDULE EVERY 1 DAY DO DELETE FROM once",
		"CREATE EVENT e_later ON SCHEDULE EVERY 1 DAY STARTS CURRENT_TIMESTAMP + INTERVAL 1 DAY DISABLE COMMENT 'nightly' DO DELETE FROM tick",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "CREATE EVENT e_tick ON SCHEDULE EVERY 1 DAY DO DELETE FROM tick"); err == nil ||
		!strings.Contains(err.Error(), "already exists") {
		t.Errorf("duplicate event: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := rowsToStr(t, db, ctx, "SELECT (SELECT COUNT(*) FROM tick) >= 2, (SELECT GROUP_CONCAT(n ORDER BY n) FROM once)")
		if got == "true|7,42" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("events did not run: %s", got)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if got := rowsToStr(t, db, ctx, "SELECT EVENT_NAME, EVENT_TYPE, STATUS FROM information_schema.EVENTS ORDER BY EVENT_NAME"); got !=
		"e_keep|ONE TIME|DISABLED;e_later|RECURRING|DISABLED;e_tick|RECURRING|ENABLED" {
		t.Errorf("EVENTS = %s", got)
	}
	if _, err := db.Exec(ctx, "ALTER EVENT e_tick DISABLE"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond) // a run in progress finishes
	before := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM tick")
	time.Sleep(2200 * time.Millisecond)
	if after := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM tick"); after != before {
		t.Errorf("a disabled event ran: %s -> %s", before, after)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := rowsToStr(t, db, ctx, "SELECT EVENT_NAME, STATUS, EVENT_COMMENT FROM information_schema.EVENTS WHERE EVENT_NAME = 'e_later'"); got != "e_later|DISABLED|nightly" {
		t.Errorf("after reopen: %s", got)
	}
	if _, err := db.Exec(ctx, "DROP EVENT e_later"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "DROP EVENT e_later"); err == nil || !strings.Contains(err.Error(), "Unknown event") {
		t.Errorf("dropping a missing event: %v", err)
	}
	if _, err := db.Exec(ctx, "DROP EVENT IF EXISTS e_later"); err != nil {
		t.Error(err)
	}
}

// Aggregates inside predicates of the select list (COUNT(*) BETWEEN 2 AND
// 6, SUM(x) IS NULL, COUNT(*) IN (...), MAX(s) LIKE ...) failed with
// "invalid use of star expression".
func TestAggregateInsidePredicates(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{"CREATE TABLE t (id INT PRIMARY KEY, g INT)", "INSERT INTO t VALUES (1, 1), (2, 1), (3, 2)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT COUNT(*) BETWEEN 2 AND 6, COUNT(*) IN (3, 4), SUM(id) IS NULL, MAX(id) LIKE '3' FROM t", "true|true|false|true"},
		{"SELECT g, COUNT(*) BETWEEN 2 AND 6 FROM t GROUP BY g ORDER BY g", "1|true;2|false"},
		{"SELECT COUNT(*) NOT BETWEEN 2 AND 6 FROM t x JOIN t y ON y.id = x.id", "false"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
}

// SLEEP(n) was an unknown function.
func TestSleepFunction(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	start := time.Now()
	if got := rowsToStr(t, db, ctx, "SELECT SLEEP(0.2)"); got != "0" {
		t.Errorf("SLEEP(0.2) = %s", got)
	}
	if time.Since(start) < 150*time.Millisecond {
		t.Error("SLEEP returned early")
	}
}
