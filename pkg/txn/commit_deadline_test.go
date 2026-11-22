package txn

import (
	"context"
	"errors"
	"testing"
	"time"
)

// lateTimerCtx is a context whose deadline has passed but whose timer has
// not fired yet, as a loaded runtime leaves context.WithTimeout for a
// while: Err() is still nil.
type lateTimerCtx struct {
	context.Context
	deadline time.Time
}

func (c lateTimerCtx) Deadline() (time.Time, bool) { return c.deadline, true }

// TestCommitPastDeadlineBeforeTimerFires pins that Commit refuses a
// transaction whose deadline has passed even when the context's timer has
// not fired: the expired transaction committed (a flaky
// TestCommitDistinguishesCancellationFromTimeout under load).
func TestCommitPastDeadlineBeforeTimerFires(t *testing.T) {
	mgr := NewManager(nil)
	ctx := lateTimerCtx{Context: context.Background(), deadline: time.Now().Add(-time.Second)}
	txn := mgr.BeginWithContext(ctx, nil)
	txn.SetWrite("t", "k", []byte("v"))
	if err := txn.Commit(); !errors.Is(err, ErrTxnTimeout) {
		t.Fatalf("commit past deadline: want ErrTxnTimeout, got %v", err)
	}
}
