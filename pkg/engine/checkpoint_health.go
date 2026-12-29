package engine

import (
	"fmt"
	"time"
)

// checkpointFailure is a run of failed checkpoints: when it began, how
// many failed, and the latest error.
type checkpointFailure struct {
	since time.Time
	count int
	err   error
}

// noteCheckpoint records a checkpoint's outcome. While checkpoints fail
// the WAL is never cut, so it grows until one succeeds or the disk fills;
// the database still serves, so this is a warning, not a health failure.
func (db *DB) noteCheckpoint(err error) {
	if err == nil {
		db.checkpointFail.Store(nil)
		return
	}
	next := &checkpointFailure{since: time.Now(), count: 1, err: err}
	if prev := db.checkpointFail.Load(); prev != nil {
		next.since, next.count = prev.since, prev.count+1
	}
	db.checkpointFail.Store(next)
}

// CheckpointWarning describes the checkpoints that failed since the last
// one that succeeded, or is "" when the last one succeeded. The health
// endpoint reports it: a server whose checkpoints fail (a full disk, a
// damaged page) answers queries while its WAL grows without bound.
func (db *DB) CheckpointWarning() string {
	f := db.checkpointFail.Load()
	if f == nil {
		return ""
	}
	return fmt.Sprintf("%d checkpoint(s) failed since %s, the WAL grows until one succeeds: %v",
		f.count, f.since.UTC().Format(time.RFC3339), f.err)
}
