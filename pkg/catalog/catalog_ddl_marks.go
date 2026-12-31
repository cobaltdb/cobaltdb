package catalog

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A long DDL statement (column DDL, ADD/DROP PRIMARY KEY, CREATE INDEX,
// CHECK TABLE) must keep DML statements and commits off its table while it
// reads or rewrites the table's rows. It used to hold forUpdateMu
// exclusively for its whole run, which stopped writes to every table.
// Now it takes forUpdateMu exclusively only to mark its table (which
// drains the statements and commits already running) and to unmark it,
// and in between every holder of forUpdateMu (DML statements, commits,
// locking reads, reads run with writes excluded, replicated commits)
// checks the marks of the tables it touches while holding forUpdateMu:
// marks change only under the exclusive lock, so the check holds for as
// long as the holder keeps forUpdateMu. A holder touching a marked table
// lets forUpdateMu go, waits for the DDL to end and tries again.
//
// Lock order: ddlMu, then the usual order (autocommitWriteMu,
// forUpdateMu, c.mu, commit locks). A wait for a mark holds none of
// forUpdateMu, c.mu or the commit locks.

// ddlMarkSet is the set of tables a DDL statement is changing.
type ddlMarkSet struct {
	n       atomic.Int32 // number of marked tables (read without mu)
	mu      sync.Mutex
	byTable map[string]chan struct{} // closed when the DDL ends
}

// touchedTables names the tables something reads or writes; all means
// any table (unknown: stored functions, catalog-level callers).
type touchedTables struct {
	all    bool
	tables []string
}

// anyTable is the touched set of callers that do not know their tables.
var anyTable = touchedTables{all: true}

// blocking returns the end channel of a DDL marking one of the tables,
// or nil.
func (m *ddlMarkSet) blocking(t touchedTables) <-chan struct{} {
	if m.n.Load() == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if t.all {
		for _, ch := range m.byTable {
			return ch
		}
		return nil
	}
	for _, name := range t.tables {
		if ch, ok := m.byTable[strings.ToLower(name)]; ok {
			return ch
		}
	}
	return nil
}

// marked reports whether table is marked.
func (m *ddlMarkSet) marked(table string) bool {
	if m.n.Load() == 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.byTable[strings.ToLower(table)]
	return ok
}

// lockForUpdateExclusive takes forUpdateMu exclusively once no DDL marks
// a table of t, and returns its unlock.
func (c *Catalog) lockForUpdateExclusive(t touchedTables) func() {
	for {
		c.forUpdateMu.Lock()
		ch := c.ddlMarks.blocking(t)
		if ch == nil {
			return c.forUpdateMu.Unlock
		}
		c.forUpdateMu.Unlock()
		<-ch
	}
}

// lockDDLExclusive is the exclusion of a short DDL statement: no other
// DDL of this kind runs and no write runs anywhere (forUpdateMu held
// exclusively for its whole run). It returns its unlock.
func (c *Catalog) lockDDLExclusive() func() {
	c.ddlMu.Lock()
	c.forUpdateMu.Lock()
	return func() {
		c.forUpdateMu.Unlock()
		c.ddlMu.Unlock()
	}
}

// beginTableDDL marks table for a long DDL statement: from its return no
// DML statement, commit or locking read touching the table runs until
// the returned end is called, while those of other tables go on. end
// records the schema change (noteSchemaChange) when changed is true.
func (c *Catalog) beginTableDDL(table string) (end func(changed bool)) {
	c.ddlMu.Lock()
	lower := strings.ToLower(table)
	ch := make(chan struct{})
	c.forUpdateMu.Lock() // drains the statements and commits running
	c.ddlMarks.mu.Lock()
	if c.ddlMarks.byTable == nil {
		c.ddlMarks.byTable = map[string]chan struct{}{}
	}
	c.ddlMarks.byTable[lower] = ch
	c.ddlMarks.n.Add(1)
	c.ddlMarks.mu.Unlock()
	c.forUpdateMu.Unlock()
	return func(changed bool) {
		c.forUpdateMu.Lock()
		if changed {
			c.noteSchemaChange(table)
		}
		c.ddlMarks.mu.Lock()
		delete(c.ddlMarks.byTable, lower)
		c.ddlMarks.n.Add(-1)
		c.ddlMarks.mu.Unlock()
		close(ch)
		c.forUpdateMu.Unlock()
		c.ddlMu.Unlock()
	}
}

// ddlWait is returned by a top-level DML statement that found a table it
// touches marked before writing anything: its public entry point waits
// for the DDL and runs it again.
type ddlWait struct{ ch <-chan struct{} }

func (w *ddlWait) Error() string { return "catalog: waiting for DDL of a table" }

// retryAfterDDL runs a DML statement, waiting out the DDL of a table it
// touches and running it again (ddlWait).
func retryAfterDDL(run func() (int64, int64, error)) (int64, int64, error) {
	for {
		n, m, err := run()
		var w *ddlWait
		if errors.As(err, &w) {
			<-w.ch
			continue
		}
		return n, m, err
	}
}

// statementDDLWaitLocked returns a ddlWait when a DDL marks a table stmt
// touches, or nil. The caller holds forUpdateMu shared (holdStatementLock)
// and c.mu shared for the rest of the statement, so neither the marks
// nor the tables, triggers, foreign keys and views the touched set is
// built from change while it runs. A nested statement (a trigger body's,
// stmtLockKey set before holdStatementLock) is covered by its outer one.
func (c *Catalog) statementDDLWaitLocked(nested bool, stmt query.Statement) error {
	if nested || c.ddlMarks.n.Load() == 0 {
		return nil
	}
	if ch := c.ddlMarks.blocking(c.statementTouchedLocked(stmt)); ch != nil {
		return &ddlWait{ch}
	}
	return nil
}

// statementTouchedLocked returns the tables a statement may read or
// write: those it names (views expanded), and for each table it may
// write the parents its foreign keys check, the children their actions
// may change (as written, recursively) and the tables its triggers touch
// (recursively). Anything it cannot bound - row-level security (policy
// expressions), stored functions (their bodies read tables), trigger
// statements other than plain DML and SELECT - makes it every table.
// Called with c.mu held.
func (c *Catalog) statementTouchedLocked(stmt query.Statement) touchedTables {
	if c.enableRLS {
		return anyTable
	}
	if m := c.storedFunctions.Load(); m != nil && len(*m) > 0 {
		return anyTable
	}
	t := touchWalk{c: c, seen: map[string]bool{}, written: map[string]bool{}}
	if !t.statement(stmt) {
		return anyTable
	}
	for len(t.queue) > 0 {
		w := t.queue[len(t.queue)-1]
		t.queue = t.queue[:len(t.queue)-1]
		if !t.expandWritten(w) {
			return anyTable
		}
	}
	out := touchedTables{tables: make([]string, 0, len(t.seen))}
	for name := range t.seen {
		out.tables = append(out.tables, name)
	}
	return out
}

// touchWalk collects statementTouchedLocked's tables.
type touchWalk struct {
	c       *Catalog
	seen    map[string]bool // lower-case names read or written
	written map[string]bool
	queue   []string // written names not expanded yet
}

// statement adds the tables stmt names; false when they are unknown.
func (t *touchWalk) statement(stmt query.Statement) bool {
	checks, adminOnly, tableless := query.RequiredTableAccess(stmt)
	if adminOnly || (len(checks) == 0 && !tableless) {
		return false
	}
	for _, ch := range checks {
		if ch.Action == "SELECT" {
			t.read(ch.Table, 0)
		} else {
			t.write(ch.Table, 0)
		}
	}
	return true
}

func (t *touchWalk) read(name string, depth int) {
	key := strings.ToLower(name)
	if depth > 16 || t.seen[key] {
		return
	}
	t.seen[key] = true
	if view, ok := t.c.viewNamed(name); ok {
		for _, base := range query.ExtractTablesFromQuery(view) {
			t.read(base, depth+1)
		}
	}
}

func (t *touchWalk) write(name string, depth int) {
	key := strings.ToLower(name)
	if depth > 16 || t.written[key] {
		return
	}
	t.seen[key] = true
	t.written[key] = true
	t.queue = append(t.queue, key)
	if view, ok := t.c.viewNamed(name); ok {
		// Written through the view (or its INSTEAD OF triggers).
		for _, base := range query.ExtractTablesFromQuery(view) {
			t.write(base, depth+1)
		}
	}
}

// expandWritten adds what a write to table name may touch besides it.
func (t *touchWalk) expandWritten(name string) bool {
	c := t.c
	if table, err := c.getTableLocked(name); err == nil && table != nil {
		for _, fk := range table.ForeignKeys {
			t.read(fk.ReferencedTable, 0)
		}
	}
	for childName, child := range c.tables {
		for _, fk := range child.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, name) {
				t.write(childName, 0)
				break
			}
		}
	}
	for _, trig := range c.triggers {
		if trig == nil || !strings.EqualFold(trig.Table, name) {
			continue
		}
		for _, body := range trig.Body {
			if !t.statement(body) {
				return false
			}
		}
	}
	return true
}

// commitTouched returns the tables a commit of ts reads or writes: the
// tables of its writes and reads and the foreign key neighbours of the
// written ones (parent rows it locked, child tables it scans again). A
// spilled transaction is every table. Called with c.mu held.
func (c *Catalog) commitTouchedLocked(ts *catalogTxnState) touchedTables {
	if ts == nil {
		return touchedTables{}
	}
	if ts.spill != nil {
		return anyTable
	}
	t := touchWalk{c: c, seen: map[string]bool{}, written: map[string]bool{}}
	table := func(tree string) string {
		name := logicalTreeName(tree)
		if _, ok := c.tables[name]; !ok {
			if idx := c.indexes[name]; idx != nil {
				return idx.TableName
			}
		}
		return name
	}
	for _, tree := range ts.writtenTreeNames() {
		name := strings.ToLower(table(tree))
		if !t.written[name] {
			t.written[name] = true
			t.seen[name] = true
			t.queue = append(t.queue, name)
		}
	}
	for key := range ts.readValues {
		t.seen[strings.ToLower(table(key.TreeName))] = true
	}
	for _, name := range t.queue {
		if table, err := c.getTableLocked(name); err == nil && table != nil {
			for _, fk := range table.ForeignKeys {
				t.seen[strings.ToLower(fk.ReferencedTable)] = true
			}
		}
		for childName, child := range c.tables {
			for _, fk := range child.ForeignKeys {
				if strings.EqualFold(fk.ReferencedTable, name) {
					t.seen[strings.ToLower(childName)] = true
					break
				}
			}
		}
	}
	out := touchedTables{tables: make([]string, 0, len(t.seen))}
	for name := range t.seen {
		out.tables = append(out.tables, name)
	}
	return out
}

// lockForCommit takes forUpdateMu shared for a commit of ts once no DDL
// marks a table it touches, and returns its unlock.
func (c *Catalog) lockForCommit(ts *catalogTxnState) func() {
	for {
		c.forUpdateMu.RLock()
		if c.ddlMarks.n.Load() == 0 {
			return c.forUpdateMu.RUnlock
		}
		c.mu.RLock()
		touched := c.commitTouchedLocked(ts)
		c.mu.RUnlock()
		ch := c.ddlMarks.blocking(touched)
		if ch == nil {
			return c.forUpdateMu.RUnlock
		}
		c.forUpdateMu.RUnlock()
		<-ch
	}
}

// lockForSelect takes the locks a SELECT runs under and returns their
// unlock: c.mu shared, and for a locking read forUpdateMu exclusively
// (writes between its read-set and result passes are kept out), taken
// once no DDL marks a table the statement touches.
func (c *Catalog) lockForSelect(stmt query.Statement, locking bool) func() {
	for {
		if locking {
			c.forUpdateMu.Lock()
		}
		c.mu.RLock()
		unlock := func() {
			c.mu.RUnlock()
			if locking {
				c.forUpdateMu.Unlock()
			}
		}
		if !locking || c.ddlMarks.n.Load() == 0 {
			return unlock
		}
		ch := c.ddlMarks.blocking(c.statementTouchedLocked(stmt))
		if ch == nil {
			return unlock
		}
		unlock()
		<-ch
	}
}
