package catalog

import (
	"errors"
	"sync/atomic"
)

// Column DDL (ADD/DROP/MODIFY COLUMN, FIRST/AFTER) rewrites every row of
// its table. It used to do that under the exclusive catalog lock, which
// stopped every statement on every table for the whole rewrite (about a
// second per 200,000 rows). It now validates and rewrites the rows under
// the shared lock and takes the exclusive one only to publish the new
// definition (runColumnDDL):
//
//   - forUpdateMu is held exclusively by the caller, so no DML statement
//     and no commit runs, and the table's applyGuard is active, so a read
//     of the table (DB.consistentRead) waits for the DDL to end;
//   - every other schema change needs the exclusive catalog lock, so none
//     runs while the rows are rewritten;
//   - between releasing the shared lock and taking the exclusive one,
//     another schema change may slip in. The publish step then sees the
//     schema version moved (errColumnDDLRedo): the body puts its rows back,
//     as it does after any failure, and runs again under the exclusive
//     lock.

// errColumnDDLRedo tells a column DDL body that a schema change ran
// between its shared and exclusive phases; runColumnDDL runs it again.
var errColumnDDLRedo = errors.New("catalog: schema changed during column DDL")

// columnDDLPhase is the lock state of a column DDL body.
type columnDDLPhase struct {
	c         *Catalog
	exclusive bool   // c.mu is held exclusively (else shared)
	ver       uint64 // schema version when the shared phase began
}

// columnDDLRedos counts column DDL bodies run again under the exclusive
// lock (tests read it).
var columnDDLRedos atomic.Int64

// columnDDLSharedHook, set by tests only, runs at the end of the shared
// phase, the rows written and the shared lock still held.
var columnDDLSharedHook func()

// columnDDLPublishHook, set by tests only, runs between the shared and
// the exclusive phase, holding no catalog lock.
var columnDDLPublishHook func()

// publish ends the shared phase: from its return the body holds the
// exclusive lock and may change catalog state. It returns
// errColumnDDLRedo when another schema change ran meanwhile; the body
// must then undo its row writes and return it.
func (p *columnDDLPhase) publish() error {
	if p.exclusive {
		return nil
	}
	if columnDDLSharedHook != nil {
		columnDDLSharedHook()
	}
	p.c.mu.RUnlock()
	if columnDDLPublishHook != nil {
		columnDDLPublishHook()
	}
	p.c.mu.Lock()
	p.exclusive = true
	if p.c.schemaVersion.Load() != p.ver {
		return errColumnDDLRedo
	}
	return nil
}

// runColumnDDL runs body as described above. The caller holds
// forUpdateMu exclusively and has marked the table's applyGuard.
func (c *Catalog) runColumnDDL(body func(p *columnDDLPhase) error) error {
	// Statements holding the catalog lock (a join reading the table holds
	// it for its whole run) finish before any row is rewritten; later
	// reads of the table wait at its applyGuard.
	c.mu.Lock()
	c.mu.Unlock() //nolint:staticcheck // an empty critical section: a barrier
	c.mu.RLock()
	p := &columnDDLPhase{c: c, ver: c.schemaVersion.Load()}
	defer func() {
		if p.exclusive {
			c.mu.Unlock()
		} else {
			c.mu.RUnlock()
		}
	}()
	defer c.invalidateSchemaCache()
	err := body(p)
	if err == errColumnDDLRedo { //nolint:errorlint // the body's own sentinel; a wrapped one means its undo failed
		columnDDLRedos.Add(1)
		err = body(p) // under the exclusive lock: publish is a no-op
	}
	return err
}
