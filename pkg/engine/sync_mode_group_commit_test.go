package engine

import (
	"path/filepath"
	"testing"
)

// SyncNormal used the WAL's 5 ms ticker, so a lone client's every write
// waited for it; it now uses leader-based group commit.
func TestSyncNormalUsesAdaptiveGroupCommit(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "gc.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.wal == nil || !db.wal.AdaptiveGroupCommit() {
		t.Fatal("SyncNormal database does not use adaptive group commit")
	}
}
