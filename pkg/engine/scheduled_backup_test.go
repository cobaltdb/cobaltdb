package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"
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
