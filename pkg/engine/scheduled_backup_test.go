package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/scheduler"
)

// TestScheduledBackupsRunAndArePruned: the only scheduled backup the Docker
// setup offered was a sidecar that tarred the live data volume, which is
// not crash-consistent. Backup.Interval takes hot backups through the
// backup manager on a schedule; MaxBackups prunes old ones.
func TestScheduledBackupsRunAndArePruned(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(filepath.Join(dir, "sched.db"), &Options{
		Backup:    BackupConfig{Dir: filepath.Join(dir, "backups"), Interval: 150 * time.Millisecond, MaxBackups: 2},
		Scheduler: SchedulerConfig{TickInterval: 20 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
	mustExec(t, db, "INSERT INTO t VALUES (1)")

	deadline := time.Now().Add(10 * time.Second)
	for {
		if job, ok := db.GetScheduler().Get("auto-backup"); ok && job.RunCount >= 4 {
			if job.FailCount > 0 {
				t.Fatalf("scheduled backup failed: %s", job.LastError)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("scheduled backups did not run")
		}
		time.Sleep(20 * time.Millisecond)
	}
	backups := db.ListBackups()
	if len(backups) == 0 || len(backups) > 2 {
		t.Fatalf("%d backups kept, want 1..2 (MaxBackups=2)", len(backups))
	}
	restored := filepath.Join(dir, "restored.db")
	if err := db.GetBackupManager().Restore(context.Background(), backups[0].ID, restored); err != nil {
		t.Fatalf("restore scheduled backup: %v", err)
	}
	r, err := Open(restored, nil)
	if err != nil {
		t.Fatalf("open restored backup: %v", err)
	}
	defer r.Close()
	var n int
	if err := r.QueryRow(context.Background(), "SELECT COUNT(*) FROM t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("restored backup: COUNT = %d, %v; want 1", n, err)
	}
}

// TestCloseDuringScheduledBackup: Close held db.mu while it waited for the
// scheduler's in-flight jobs, and a running scheduled backup needs db.mu to
// begin and end the hot backup (EndHotBackup), so Close hung forever when
// it raced a backup. The job here is held until Close has started.
func TestCloseDuringScheduledBackup(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "sched.db"), &Options{
		Scheduler: SchedulerConfig{TickInterval: 10 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := db.GetScheduler().Register(&scheduler.Job{
		ID:       "backup-like",
		Type:     scheduler.JobTypeCustom,
		Interval: time.Hour,
		Enabled:  true,
		Fn: func(ctx context.Context) error {
			close(started)
			<-release
			// What a hot backup does last.
			_ = db.EndHotBackup()
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Trigger runs the job on the calling goroutine.
	go func() { _ = db.GetScheduler().Trigger("backup-like") }()
	<-started
	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	time.Sleep(100 * time.Millisecond) // let Close reach the scheduler stop
	close(release)
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("Close hung while a scheduled backup was running")
	}
}
