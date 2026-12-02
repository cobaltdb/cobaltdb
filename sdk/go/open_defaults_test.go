package cobaltdb

import (
	"path/filepath"
	"testing"
)

// Open starts from engine.DefaultOptions(): an engine.Options built from
// scratch left the scheduler (checkpoints, autovacuum) off, so a disk
// database opened through the SDK never checkpointed its WAL.
func TestOpenKeepsEngineBackgroundJobs(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database = filepath.Join(t.TempDir(), "sdk.db")
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.DB.GetScheduler() == nil {
		t.Fatal("SDK-opened database runs no job scheduler")
	}
}
