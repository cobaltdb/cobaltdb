package engine

import (
	"path/filepath"
	"testing"
)

// A brand-new database wrote its meta page straight to disk while the root
// catalog tree page stayed in the buffer pool until the first checkpoint or
// Close. A process that died right after Open (a container whose server
// failed to start, an OOM kill) left a file whose meta page pointed at a page
// that was never written, and every later open failed with "failed to read
// page 1: EOF" — the database was permanently unopenable.
func TestNewDatabaseSurvivesCrashRightAfterCreate(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fresh.db")
	db, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer db.Close()

	crashPath := filepath.Join(dir, "crash.db")
	copyDBFilesForCrashImage(t, dbPath, crashPath)

	recovered, err := Open(crashPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open a database whose process died right after creating it: %v", err)
	}
	defer recovered.Close()
	assertScalar(t, recovered, "SELECT 1", int64(1))
}
