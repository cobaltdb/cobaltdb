package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A WAL past CheckpointWALBytes is checkpointed (truncated) before the
// interval is due, so heavy writes cannot grow it without bound.
func TestCheckpointWhenWALIsLarge(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.db")
	db, err := Open(path, &Options{Maintenance: MaintenanceConfig{CheckpointWALBytes: 64 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	pad := strings.Repeat("x", 500)
	for i := 0; i < 400; i++ {
		mustExec(t, db, fmt.Sprintf("INSERT INTO t VALUES (%d, '%s')", i, pad))
	}
	size := func() int64 {
		info, err := os.Stat(path + ".wal")
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	before := size()
	if before <= 64<<10 {
		t.Fatalf("WAL only %d bytes; the test needs more writes", before)
	}
	if err := db.checkpointIfWALLarger(db.walCheckpointBytes()); err != nil {
		t.Fatal(err)
	}
	if after := size(); after >= before/2 {
		t.Errorf("WAL %d bytes before, %d after: not checkpointed", before, after)
	}
	if err := db.checkpointIfWALLarger(db.walCheckpointBytes()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow(t.Context(), "SELECT COUNT(*) FROM t").Scan(&n); err != nil || n != 400 {
		t.Errorf("rows %d, %v", n, err)
	}
	disabled := &DB{options: &Options{Maintenance: MaintenanceConfig{CheckpointWALBytes: -1}}}
	if disabled.walCheckpointBytes() != 0 {
		t.Error("a negative CheckpointWALBytes should disable the size checkpoint")
	}
}
