package catalog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// Query cancellation.
//
// Catalog query execution takes no context parameter, so a timed-out or
// canceled query used to run to completion (a cartesian join kept going for
// seconds and could exhaust memory) and then return success. The engine binds
// the query's context to the executing goroutine for the duration of a query
// (the same goroutine-keyed pattern as the CTE overlay); scan and join loops
// poll it and stop early. Loops that cannot return an error just stop, so the
// engine must re-check the context afterwards and never publish a partial
// result as success.

// queryCtxStore maps goroutine ID -> the context.Context of the query running
// on it. The zero value is ready to use.
type queryCtxStore struct {
	m sync.Map
}

// BindQueryContext makes ctx the cancellation context for queries run on the
// calling goroutine until the returned function is called (typically
// deferred). Nested binds restore the outer context.
func (c *Catalog) BindQueryContext(ctx context.Context) func() {
	if ctx == nil || ctx.Done() == nil {
		return func() {}
	}
	gid := goroutineID()
	prev, had := c.queryCtx.m.Load(gid)
	c.queryCtx.m.Store(gid, ctx)
	return func() {
		if had {
			c.queryCtx.m.Store(gid, prev)
			return
		}
		c.queryCtx.m.Delete(gid)
	}
}

// ErrQueryTooLarge reports a join that materialized more intermediate rows
// than the configured limit (SetMaxIntermediateRows). Joined rows are held
// in memory, so a runaway join (a forgotten join condition) used to grow
// until the process ran out of memory: 9 million rows took about 2 GB.
var ErrQueryTooLarge = errors.New("query too large: a join produced more intermediate rows than the configured limit")

// SetMaxIntermediateRows limits the rows one join step may materialize; 0
// means unlimited.
func (c *Catalog) SetMaxIntermediateRows(n int64) {
	atomic.StoreInt64(&c.maxIntermediateRows, n)
}

// cancelCheck polls a query context cheaply from a hot loop and counts
// the rows a join materializes against the intermediate-row limit.
type cancelCheck struct {
	ctx   context.Context // nil: no context bound
	n     uint32
	rows  int64
	limit int64
}

// cancelCheckEvery is how many polls pass between context checks.
const cancelCheckEvery = 256

// newCancelCheck returns a checker for the calling goroutine's bound query
// context, or nil (never canceled) when none is bound.
func (c *Catalog) newCancelCheck() *cancelCheck {
	limit := atomic.LoadInt64(&c.maxIntermediateRows)
	v, ok := c.queryCtx.m.Load(goroutineID())
	if !ok {
		if limit <= 0 {
			return nil
		}
		return &cancelCheck{limit: limit}
	}
	return &cancelCheck{ctx: v.(context.Context), limit: limit}
}

// addRow counts one row a join step materialized and fails once the step
// passes the intermediate-row limit.
func (cc *cancelCheck) addRow() error {
	if cc == nil || cc.limit <= 0 {
		return nil
	}
	cc.rows++
	if cc.rows > cc.limit {
		return fmt.Errorf("%w (%d)", ErrQueryTooLarge, cc.limit)
	}
	return nil
}

// canceled reports, every cancelCheckEvery calls, whether the query was
// canceled or timed out.
func (cc *cancelCheck) canceled() bool {
	if cc == nil {
		return false
	}
	cc.n++
	if cc.ctx == nil || cc.n%cancelCheckEvery != 0 {
		return false
	}
	return cc.ctx.Err() != nil
}

// err returns the cancellation error to surface from a loop that stopped.
func (cc *cancelCheck) err() error {
	if cc == nil || cc.ctx == nil || cc.ctx.Err() == nil {
		return nil
	}
	return fmt.Errorf("query canceled: %w", cc.ctx.Err())
}
