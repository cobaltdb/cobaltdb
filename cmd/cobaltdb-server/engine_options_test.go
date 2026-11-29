package main

import (
	"testing"
	"time"
)

// The server built its engine options from scratch, which left the
// scheduler, auto-checkpoint, auto-vacuum and auto-analyze off: the WAL
// grew until shutdown. They start from the engine's defaults now.
func TestServerEngineOptionsKeepMaintenanceOn(t *testing.T) {
	opts := serverEngineOptions(2048, false, 50, 5*time.Second, 30*time.Second, []string{"/srv/csv"})
	if !opts.Scheduler.EnableScheduler || !opts.Maintenance.EnableAutoCheckpoint || !opts.Maintenance.EnableAutoVacuum {
		t.Errorf("maintenance off: scheduler %v, checkpoint %v, vacuum %v",
			opts.Scheduler.EnableScheduler, opts.Maintenance.EnableAutoCheckpoint, opts.Maintenance.EnableAutoVacuum)
	}
	if opts.Maintenance.CheckpointInterval <= 0 {
		t.Errorf("checkpoint interval %v", opts.Maintenance.CheckpointInterval)
	}
	if opts.CoreStorage.CacheSize != 2048 || opts.ConnectionPool.MaxConnections != 50 ||
		opts.ConnectionPool.QueryTimeout != 30*time.Second || len(opts.Security.FDWAllowedDirs) != 1 ||
		opts.CoreStorage.WALEnabled == nil || !*opts.CoreStorage.WALEnabled {
		t.Errorf("flags not applied: %+v", opts)
	}
	// Without -query-timeout statements are not cut, as in MySQL (the
	// engine's 60 s default is for embedded callers).
	if opts := serverEngineOptions(2048, false, 50, 5*time.Second, 0, nil); opts.ConnectionPool.QueryTimeout >= 0 {
		t.Errorf("default statement timeout %v, want none (negative)", opts.ConnectionPool.QueryTimeout)
	}
}
