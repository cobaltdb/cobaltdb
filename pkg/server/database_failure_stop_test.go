package server

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// A running server stops once its database fails, so a process
// supervisor restarts it, unless KeepRunningOnDatabaseFailure is set.
func TestServerStopsWhenDatabaseFails(t *testing.T) {
	old := databaseWatchInterval
	databaseWatchInterval = 5 * time.Millisecond
	defer func() { databaseWatchInterval = old }()

	start := func(keep bool) (*ProductionServer, *atomic.Bool) {
		lc := DefaultLifecycleConfig()
		lc.DrainTimeout = time.Millisecond
		ps := NewProductionServer(nil, &ProductionConfig{Lifecycle: lc, KeepRunningOnDatabaseFailure: keep})
		var failed atomic.Bool
		ps.dbHealth = func() error {
			if failed.Load() {
				return errors.New("the write-ahead log failed, restart the server")
			}
			return nil
		}
		if err := ps.Start(); err != nil {
			t.Fatal(err)
		}
		return ps, &failed
	}

	ps, failed := start(false)
	time.Sleep(30 * time.Millisecond)
	if !ps.Lifecycle.IsRunning() {
		t.Fatal("stopped while the database was healthy")
	}
	failed.Store(true)
	stopped := make(chan struct{})
	go func() { ps.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the server kept running after its database failed")
	}

	ps, failed = start(true)
	defer func() { _ = ps.Stop(); _ = ps.Lifecycle.Stop() }()
	failed.Store(true)
	time.Sleep(50 * time.Millisecond)
	if !ps.Lifecycle.IsRunning() {
		t.Fatal("stopped with KeepRunningOnDatabaseFailure")
	}
}
