package engine

import (
	"context"
	"fmt"
	"time"
)

// hotBackupDDLWait bounds how long schema DDL waits for a hot backup to
// finish copying the database file before it fails with
// ErrHotBackupInProgress (sent as 1205, like MySQL's DDL waiting on LOCK
// INSTANCE FOR BACKUP). A variable so tests can shorten it.
var hotBackupDDLWait = 5 * time.Minute

// waitForHotBackup makes schema DDL wait while a hot backup copies the file,
// as MySQL's backup lock makes DDL wait, instead of failing it at once. The
// wait ends early with the statement's context (KILL QUERY, a closed
// connection). persistSchema itself takes backupMu, so a backup that begins
// after this check makes the DDL's persist wait, never fail.
func (db *DB) waitForHotBackup(ctx context.Context) error {
	if !db.hotBackupActive.Load() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.NewTimer(hotBackupDDLWait)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for db.hotBackupActive.Load() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the hot backup to finish: %w", ctx.Err())
		case <-deadline.C:
			return ErrHotBackupInProgress
		case <-tick.C:
		}
	}
	return nil
}
