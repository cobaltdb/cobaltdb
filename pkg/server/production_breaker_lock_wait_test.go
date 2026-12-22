package server

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBreakerIgnoresLockContention: lock waits that time out, deadlocks
// and NOWAIT refusals are contention between clients, not an unhealthy
// backend; counting them opened the breaker after five contended
// statements and refused every statement of the class with 1040.
func TestBreakerIgnoresLockContention(t *testing.T) {
	for _, err := range []error{
		catalog.ErrLockWaitTimeout,
		fmt.Errorf("statement failed: %w", catalog.ErrLockWaitTimeout),
		fmt.Errorf("%w (%w)", catalog.ErrLockWaitTimeout, context.DeadlineExceeded),
		engine.ErrTableLockWaitTimeout,
		catalog.ErrDeadlock,
		catalog.ErrLockNowait,
	} {
		if isCircuitBreakerFailure(err) {
			t.Errorf("%v counted as a backend failure", err)
		}
	}
	if !isCircuitBreakerFailure(context.DeadlineExceeded) {
		t.Error("a deadline is still a backend failure")
	}
}
