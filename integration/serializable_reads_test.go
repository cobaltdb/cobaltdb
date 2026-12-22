package integration

import "testing"

// SERIALIZABLE transactions read as InnoDB's: every plain SELECT of an
// explicit transaction (or with autocommit off) is a locking read FOR
// SHARE of current rows, its subqueries, derived tables, CTEs, set
// operation branches and aggregates included, so another transaction's
// write to a row it read waits (1205 here, after a one-second timeout)
// and its read of a row another transaction wrote waits; an autocommitted
// SELECT is a consistent read and locks nothing. The transcript holds
// MySQL 8.4.13's answers.
func TestSerializableReadsMatchMySQL(t *testing.T) {
	runMySQLTranscript(t, "testdata/serializable_reads.txt")
}
