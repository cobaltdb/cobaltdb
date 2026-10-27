package engine

import (
	"path/filepath"
	"testing"
)

// SyncOff was the zero value of SyncMode, and option normalization treated
// zero as "unset", so selecting SyncOff silently ran with SyncNormal.
func TestSyncModeSelectionIsPreserved(t *testing.T) {
	for _, mode := range []SyncMode{SyncOff, SyncNormal, SyncFull} {
		db, err := Open(filepath.Join(t.TempDir(), "s.db"), &Options{CoreStorage: CoreStorage{SyncMode: mode}})
		if err != nil {
			t.Fatalf("open with %v: %v", mode, err)
		}
		if got := db.options.CoreStorage.SyncMode; got != mode {
			t.Errorf("requested sync mode %v, database runs with %v", mode, got)
		}
		_ = db.Close()
	}
	if (Options{}).CoreStorage.SyncMode != SyncNormal {
		t.Error("the zero SyncMode must be the default, SyncNormal")
	}
}
