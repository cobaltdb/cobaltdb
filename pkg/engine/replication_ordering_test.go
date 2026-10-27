package engine

import (
	"context"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

// Pending replication statements used to live in one shared buffer, so an
// unrelated transaction's BEGIN/ROLLBACK erased another transaction's pending
// statements: its COMMIT succeeded but nothing reached the replication log.
// Buffers are now keyed by transaction.
func TestReplicationPendingStatementsArePerTransaction(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mgr := replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
	db.replicationMgr = mgr
	defer func() { db.replicationMgr = nil }()
	exec := func(sql string) error { _, e := db.Exec(ctx, sql); return e }
	if err := exec("CREATE TABLE repl_owner (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	base := mgr.GetStatus().CurrentMaster

	inserted := make(chan error, 1)
	releaseCommit := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for _, sql := range []string{"BEGIN", "INSERT INTO repl_owner VALUES (1)"} {
			if e := exec(sql); e != nil {
				inserted <- e
				return
			}
		}
		inserted <- nil
		<-releaseCommit
		done <- exec("COMMIT")
	}()
	if err := <-inserted; err != nil {
		t.Fatal(err)
	}
	// An independent, empty transaction on another goroutine.
	for _, sql := range []string{"BEGIN", "ROLLBACK"} {
		if err := exec(sql); err != nil {
			t.Fatal(err)
		}
	}
	close(releaseCommit)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := mgr.GetStatus().CurrentMaster - base; got != 1 {
		t.Fatalf("committed transaction produced %d replication entries, want 1", got)
	}
}

// Two autocommit writers could commit in one order and append to the
// replication log in the other (A commits, B commits and appends, A appends),
// so replaying the log left the replica with a different final value than the
// master. Commit and append are now one ordered unit.
func TestReplicationLogFollowsCommitOrder(t *testing.T) {
	ctx := context.Background()
	opts := DefaultOptions()
	opts.Scheduler.EnableScheduler = false
	opts.Maintenance.EnableAutoCheckpoint = false
	opts.Maintenance.EnableAutoVacuum = false
	db, err := Open(filepath.Join(t.TempDir(), "master.db"), opts)
	if err != nil {
		t.Fatal(err)
	}
	mgr := replication.NewManager(&replication.Config{Role: replication.RoleMaster, Mode: replication.ModeAsync})
	db.replicationMgr = mgr
	defer func() {
		db.replicationMgr = nil
		_ = db.Close()
	}()
	exec := func(sql string) error { _, e := db.Exec(ctx, sql); return e }
	for _, s := range []string{"CREATE TABLE commit_order (id INTEGER PRIMARY KEY, v INTEGER)", "INSERT INTO commit_order VALUES (1, 0)"} {
		if err := exec(s); err != nil {
			t.Fatal(err)
		}
	}

	// Pause writer A inside its capture window (after its commit, before its
	// log append), then start writer B.
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	replCapturePanicHook = func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
	}
	defer func() { replCapturePanicHook = nil }()
	doneA := make(chan error, 1)
	go func() { doneA <- exec("UPDATE commit_order SET v = 1 WHERE id = 1") }()
	<-entered
	doneB := make(chan error, 1)
	go func() { doneB <- exec("UPDATE commit_order SET v = 2 WHERE id = 1") }()
	select {
	case err := <-doneB:
		t.Fatalf("writer B completed while A's commit was not yet logged (err=%v); log order can diverge from commit order", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	if err := <-doneB; err != nil {
		t.Fatal(err)
	}

	var master int
	if err := db.QueryRow(ctx, "SELECT v FROM commit_order").Scan(&master); err != nil {
		t.Fatal(err)
	}
	// Replay the retained log on a fresh database. No transport is running and
	// both writers are done, so reading the buffer is race-free.
	retained := reflect.ValueOf(mgr).Elem().FieldByName("walBuffer")
	replica, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	for i := 0; i < retained.Len(); i++ {
		raw := retained.Index(i).Elem().FieldByName("Data").Bytes()
		p, err := replication.DecodeStatementPayload(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := replica.Exec(ctx, p.SQL, p.Args...); err != nil {
			t.Fatal(err)
		}
	}
	var actual int
	if err := replica.QueryRow(ctx, "SELECT v FROM commit_order").Scan(&actual); err != nil {
		t.Fatal(err)
	}
	if actual != master {
		t.Fatalf("replica replaying the log ends at v=%d, master has v=%d", actual, master)
	}
}
