package catalog

import (
	"context"
	"fmt"
	"sync"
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

// cancelCheck polls a query context cheaply from a hot loop.
type cancelCheck struct {
	ctx context.Context
	n   uint32
}

// cancelCheckEvery is how many polls pass between context checks.
const cancelCheckEvery = 256

// newCancelCheck returns a checker for the calling goroutine's bound query
// context, or nil (never canceled) when none is bound.
func (c *Catalog) newCancelCheck() *cancelCheck {
	v, ok := c.queryCtx.m.Load(goroutineID())
	if !ok {
		return nil
	}
	return &cancelCheck{ctx: v.(context.Context)}
}

// canceled reports, every cancelCheckEvery calls, whether the query was
// canceled or timed out.
func (cc *cancelCheck) canceled() bool {
	if cc == nil {
		return false
	}
	cc.n++
	if cc.n%cancelCheckEvery != 0 {
		return false
	}
	return cc.ctx.Err() != nil
}

// err returns the cancellation error to surface from a loop that stopped.
func (cc *cancelCheck) err() error {
	if cc == nil || cc.ctx.Err() == nil {
		return nil
	}
	return fmt.Errorf("query canceled: %w", cc.ctx.Err())
}
