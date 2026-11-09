package engine

import (
	"context"
	"testing"
	"time"
)

// The scheduler wrote back the copy of an event it read before running
// the body, so an ALTER EVENT made while the body ran was undone: an event
// disabled meanwhile was enabled again and kept running
// (TestScheduledEvents saw a disabled event run under load). The body
// here disables its own event, which is an ALTER made during the run.
func TestEventRunKeepsConcurrentAlter(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE tick (n INT)",
		"CREATE EVENT e ON SCHEDULE EVERY 1 SECOND STARTS '2099-01-01 00:00:00' DO BEGIN INSERT INTO tick VALUES (1); ALTER EVENT e DISABLE COMMENT 'off'; END",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	start := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= 3; i++ {
		db.runDueEvents(start.Add(time.Duration(i) * time.Second))
	}
	ev, ok := db.catalog.Event("e")
	if !ok {
		t.Fatal("event e is gone")
	}
	if !ev.Disabled || ev.Comment != "off" {
		t.Errorf("event after its body altered it: Disabled=%v Comment=%q, want true, \"off\"", ev.Disabled, ev.Comment)
	}
	if ev.LastExecuted != "2099-01-01 00:00:01" {
		t.Errorf("LastExecuted = %q, want the run's time", ev.LastExecuted)
	}
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM tick")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n int64
	for rows.Next() {
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
	if n != 1 {
		t.Errorf("the event ran %d times, want 1", n)
	}
}
