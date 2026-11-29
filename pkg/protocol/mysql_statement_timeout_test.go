package protocol

import "testing"

// A MySQL statement had a fixed 30 s deadline (queryContext), so every
// longer LOAD DATA, ALTER TABLE, bulk UPDATE or dump failed with 3024.
// MySQL bounds no statement by default: the context is only cancellable
// (KILL QUERY).
func TestStatementContextHasNoDeadline(t *testing.T) {
	c := &MySQLClient{}
	ctx, cancel := c.queryContext()
	if _, has := ctx.Deadline(); has {
		t.Fatal("a MySQL statement context has a deadline")
	}
	c.activity.cancelRunning() // KILL QUERY
	if ctx.Err() == nil {
		t.Fatal("KILL QUERY did not cancel the statement")
	}
	cancel()
}
