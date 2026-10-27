package engine

import (
	"context"
	"errors"
	"testing"
)

// TestExplicitCommitRollsBackOnFlushFailure pins the failed-COMMIT contract
// for explicit transactions: when the commit window's FlushTableTrees fails,
// COMMIT must return the error AND roll the transaction back. Pre-fix, the
// transaction stayed active — every later BEGIN failed "transaction already in
// progress" (the wedge behind the 628,791-error cascade in the 2026-09-19
// round-7 log) and later statements ran inside the zombie transaction with
// phantom buffered rows. The failure used to be provoked with a table past the
// btree's ~4 MiB format cap; that cap is gone, so it is injected instead.
func TestExplicitCommitRollsBackOnFlushFailure(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	mustExec(t, db, "CREATE TABLE big (id INTEGER PRIMARY KEY, payload TEXT)")

	// Control: a healthy transaction round-trip.
	mustExec(t, db, "BEGIN")
	mustExec(t, db, "INSERT INTO big VALUES (1, 'small')")
	mustExec(t, db, "COMMIT")

	injected := errors.New("injected flush failure")
	orig := commitFlushTableTrees
	commitFlushTableTrees = func(*DB) error { return injected }
	defer func() { commitFlushTableTrees = orig }()

	for _, probe := range []int{2, 3} {
		mustExec(t, db, "BEGIN")
		if _, err := db.Exec(ctx, "INSERT INTO big VALUES (?, 'probe')", probe); err != nil {
			t.Fatalf("probe INSERT %d: %v", probe, err)
		}
		if _, err := db.Exec(ctx, "COMMIT"); !errors.Is(err, injected) {
			t.Fatalf("probe %d: expected the injected flush error from COMMIT, got: %v", probe, err)
		}
		if _, err := db.Exec(ctx, "BEGIN"); err != nil {
			t.Fatalf("probe %d: failed COMMIT left the transaction wedged; BEGIN: %v", probe, err)
		}
		mustExec(t, db, "ROLLBACK")
	}
	commitFlushTableTrees = orig

	// The rolled-back probe writes must be gone; the control row remains.
	var n int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM big").Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected only the control row after failed commits, got %d rows", n)
	}
}
