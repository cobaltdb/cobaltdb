package integration

import "testing"

// TestGapLocksMatchMySQL replays MySQL 8.4's answers to gap and next-key
// lock scenarios (testdata/gap_locks.txt): REPEATABLE READ and
// SERIALIZABLE locking reads, UPDATEs and DELETEs hold back inserts into
// the primary key ranges they read, READ COMMITTED does not, and
// autocommitted locking reads wait for the rows they meet.
func TestGapLocksMatchMySQL(t *testing.T) {
	runMySQLTranscript(t, "testdata/gap_locks.txt")
}
