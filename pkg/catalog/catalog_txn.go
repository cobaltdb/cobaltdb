package catalog

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/cache"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

func (c *Catalog) EnableRLS() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enableRLS = true
	if c.rlsManager == nil {
		c.rlsManager = security.NewManager()
	}
}

func (c *Catalog) GetRLSManager() *security.Manager {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.rlsManager
}

func (c *Catalog) IsRLSEnabled() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.enableRLS
}

func (c *Catalog) EnableQueryCache(maxSize int, ttl time.Duration) {
	c.enableQueryCache(cache.DefaultConfig().MaxSize, maxSize, ttl)
}

func (c *Catalog) EnableQueryCacheWithLimits(maxBytes int64, maxEntries int, ttl time.Duration) {
	defaults := cache.DefaultConfig()
	if maxBytes <= 0 {
		maxBytes = defaults.MaxSize
	}
	if maxEntries <= 0 {
		maxEntries = defaults.MaxEntries
	}
	c.enableQueryCache(maxBytes, maxEntries, ttl)
}

func (c *Catalog) enableQueryCache(maxBytes int64, maxEntries int, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A zero TTL previously meant "never expire"; default it to 5 minutes so
	// callers that only size the cache still get bounded staleness.
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	// Stop any previously-enabled cache first — overwriting it leaked its
	// background cleanup goroutine.
	if old := c.queryCache.Load(); old != nil {
		old.Close()
	}
	c.queryCache.Store(cache.New(&cache.Config{
		MaxEntries:      maxEntries,
		MaxSize:         maxBytes,
		TTL:             ttl,
		Enabled:         maxBytes > 0 && maxEntries > 0,
		CleanupInterval: 1 * time.Minute,
	}))
}

func (c *Catalog) DisableQueryCache() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.queryCache.Load(); old != nil {
		old.Close()
	}
	c.queryCache.Store(nil)
}

// GetQueryCache returns the catalog's query cache (nil if not enabled).
// The atomic load is what makes this safe from unsynchronized call sites:
// Close() disables the cache while in-flight statements read it (the proven
// data race between DisableQueryCache and invalidateQueryCache).
func (c *Catalog) GetQueryCache() *cache.Cache {
	return c.queryCache.Load()
}

func (c *Catalog) GetQueryCacheStats() (hits, misses int64, size int) {
	qc := c.queryCache.Load()
	if qc == nil {
		return 0, 0, 0
	}
	stats := qc.Stats()
	return clampUint64ToInt64(stats.Hits), clampUint64ToInt64(stats.Misses), stats.EntryCount
}

func clampUint64ToInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func (c *Catalog) invalidateQueryCache(tableName string) {
	// Bump the epoch first so a concurrent cached SELECT that finished its
	// scan before this invalidation skips its queryCache.Set (see Select).
	c.cacheEpoch.Add(1)
	// Atomic load: callers (e.g. insertBufferedLocked under autocommitWriteMu)
	// do NOT hold c.mu, so this read must not race DisableQueryCache's store.
	if qc := c.queryCache.Load(); qc != nil {
		qc.InvalidateTable(tableName)
	}
}

// invalidateQueryCacheAll drops every cached query result and bumps the
// invalidation epoch so in-flight cached SELECTs do not re-insert stale rows.
func (c *Catalog) invalidateQueryCacheAll() {
	c.cacheEpoch.Add(1)
	if qc := c.queryCache.Load(); qc != nil {
		qc.InvalidateAll()
	}
}

// resolveCacheTableDeps expands view names in a cache dependency list to the
// views' base tables (recursively) so writes to those tables invalidate cached
// results. Returns cacheable=false when a dependency cannot be resolved to
// plain tables (materialized views, foreign tables), in which case the query
// must not be cached. Caller must hold c.mu (read or write).
func (c *Catalog) resolveCacheTableDeps(tables []string) ([]string, bool) {
	resolved := make([]string, 0, len(tables))
	seen := make(map[string]bool, len(tables))
	var expand func(name string, depth int) bool
	expand = func(name string, depth int) bool {
		if depth > 16 {
			return false
		}
		key := toLowerFast(name)
		if seen[key] {
			return true
		}
		seen[key] = true
		if view, ok := c.viewNamed(name); ok {
			for _, t := range query.ExtractTablesFromQuery(view) {
				if !expand(t, depth+1) {
					return false
				}
			}
			return true
		}
		// Materialized views and foreign tables have no write-path
		// invalidation hook — results depending on them are uncacheable.
		if _, ok := c.materializedViews[name]; ok {
			return false
		}
		if c.foreignTables != nil {
			if _, ok := c.foreignTables[name]; ok {
				return false
			}
		}
		resolved = append(resolved, name)
		return true
	}
	for _, t := range tables {
		if !expand(t, 0) {
			return nil, false
		}
	}
	return resolved, true
}

func (c *Catalog) CreateRLSPolicy(policy *security.Policy) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	if !c.enableRLS {
		return errors.New("row-level security is not enabled")
	}
	if policy == nil {
		return security.ErrInvalidPolicy
	}

	if c.rlsManager == nil {
		c.rlsManager = security.NewManager()
	}
	if err := c.rlsManager.CreatePolicy(policy); err != nil {
		return err
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:        undoCreateRLSPolicy,
			rlsTableName:  policy.TableName,
			rlsPolicyName: policy.Name,
		})
	}
	return nil
}

func (c *Catalog) DropRLSPolicy(tableName, policyName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	if !c.enableRLS {
		return errors.New("row-level security is not enabled")
	}

	if c.rlsManager == nil {
		return security.ErrPolicyNotFound
	}
	dropped, err := c.rlsManager.GetPolicy(tableName, policyName)
	if err != nil {
		return err
	}
	if err := c.rlsManager.DropPolicy(tableName, policyName); err != nil {
		return err
	}
	if err := c.deleteCatalogDef("rlsp:" + strings.ToLower(tableName) + ":" + strings.ToLower(policyName)); err != nil {
		_ = c.rlsManager.CreatePolicy(dropped)
		return fmt.Errorf("failed to delete RLS policy metadata %s on %s: %w", policyName, tableName, err)
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:        undoDropRLSPolicy,
			rlsTableName:  tableName,
			rlsPolicyName: policyName,
			rlsPolicy:     dropped,
		})
	}
	return nil
}

func (c *Catalog) EnableRLSTable(tableName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	if !c.hasTableLocked(tableName) {
		return fmt.Errorf("table %s does not exist", tableName)
	}
	if c.rlsManager == nil {
		c.rlsManager = security.NewManager()
	}
	wasEnabled := c.enableRLS && c.rlsManager.IsEnabled(tableName)
	c.enableRLS = true
	c.rlsManager.EnableTable(tableName)
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:             undoEnableRLSTable,
			rlsTableName:       tableName,
			rlsTableWasEnabled: wasEnabled,
		})
	}
	return nil
}

// getCurrentTxn returns the active transaction state for the current transaction.
// If no current transaction is set, it falls back to the legacy single-transaction fields.
func (c *Catalog) getCurrentTxn() *catalogTxnState {
	return c.getGoroutineTxnState()
}

func goroutineTxnShardIdx(key uint64) int {
	return int(key & 15) // #nosec G115 - masked shard index is in [0, 15].
}

func goroutineTxnKey(gid int64) uint64 {
	if gid < 0 {
		return uint64(-(gid + 1)) + 1 // #nosec G115 - adjusted before conversion to handle MinInt64.
	}
	return uint64(gid) // #nosec G115 - negative values handled above.
}

func (c *Catalog) registerGoroutineTxn(ts *catalogTxnState) {
	key := goroutineTxnKey(goroutineID())
	shard := &c.goroutineTxnShards[goroutineTxnShardIdx(key)]
	shard.mu.Lock()
	if shard.m == nil {
		shard.m = make(map[uint64]*catalogTxnState)
	}
	shard.m[key] = ts
	shard.mu.Unlock()
}

func (c *Catalog) unregisterGoroutineTxn() {
	key := goroutineTxnKey(goroutineID())
	shard := &c.goroutineTxnShards[goroutineTxnShardIdx(key)]
	shard.mu.Lock()
	ts := shard.m[key]
	delete(shard.m, key)
	shard.mu.Unlock()
	if ts != nil && ts.readSnapshot != nil {
		ts.readSnapshot.Release()
		ts.readSnapshot = nil
	}
	if ts != nil {
		ts.snapshotOnRead = false
	}
}

func (c *Catalog) getGoroutineTxnState() *catalogTxnState {
	key := goroutineTxnKey(goroutineID())
	shard := &c.goroutineTxnShards[goroutineTxnShardIdx(key)]
	shard.mu.RLock()
	ts := shard.m[key]
	shard.mu.RUnlock()
	return ts
}

// ErrGoroutineHasTransaction is returned when a transaction cannot be bound
// to the calling goroutine because that goroutine already runs another one.
var ErrGoroutineHasTransaction = errors.New("goroutine already has a different active transaction")

// BindTransactionToCurrentGoroutine makes the active transaction txnID the
// calling goroutine's transaction. Transaction state is tracked per
// goroutine, so a transaction handle used from another goroutine (one at a
// time — handles are not safe for concurrent use, but database/sql and
// ordinary Go code hand them between goroutines) must move its state along.
// Without this, statements issued from the new goroutine ran outside the
// transaction and a later rollback did not undo them. It is a no-op when the
// transaction is already bound here, and returns false if no active
// transaction has that ID.
func (c *Catalog) BindTransactionToCurrentGoroutine(txnID uint64) (bool, error) {
	if ts := c.getGoroutineTxnState(); ts != nil {
		if ts.txnID == txnID {
			return true, nil
		}
		return false, ErrGoroutineHasTransaction
	}
	var found *catalogTxnState
	for i := range c.goroutineTxnShards {
		shard := &c.goroutineTxnShards[i]
		shard.mu.Lock()
		for k, ts := range shard.m {
			if ts != nil && ts.txnID == txnID {
				found = ts
				delete(shard.m, k)
				break
			}
		}
		shard.mu.Unlock()
		if found != nil {
			break
		}
	}
	if found == nil {
		// Also check parked transactions (e.g. database/sql driver or XA).
		c.parked.mu.Lock()
		if ts := c.parked.m[txnID]; ts != nil {
			delete(c.parked.m, txnID)
			found = ts
		}
		c.parked.mu.Unlock()
	}
	if found == nil {
		return false, nil
	}
	c.registerGoroutineTxn(found)
	return true, nil
}

// getTxnState acquires a catalogTxnState from the pool or allocates a new one.
func (c *Catalog) getTxnState() *catalogTxnState {
	if v := c.txnStatePool.Get(); v != nil {
		return v.(*catalogTxnState)
	}
	return &catalogTxnState{}
}

// putTxnState resets and returns a catalogTxnState to the pool for reuse.
func (c *Catalog) putTxnState(ts *catalogTxnState) {
	c.releaseRowLocks(ts)
	c.leaveLockHolders(ts)
	if ts.treeReader {
		ts.treeReader = false
		c.treeReclaim.leave(ts.treePhase)
	}
	ts.dropsTrees = false
	ts.stmt = statementMark{}
	ts.shareLocking = false
	ts.gapTxn = false
	ts.lockOwner = 0
	ts.txnID = 0
	ts.txnActive = false
	ts.replCapturing = false
	ts.replOps = nil
	// The pooled state keeps its slices and maps for the next transaction,
	// but not a large transaction's (a map keeps its buckets when
	// emptied), and not references to the rows they held.
	// Scratch trees of ALTER TABLE undo entries (PRIMARY KEY, MODIFY,
	// DROP COLUMN), also of entries a
	// savepoint rollback cut off (past the length).
	for i, full := 0, ts.undoLog[:cap(ts.undoLog)]; i < len(full); i++ {
		full[i].movedRows.close()
		full[i].savedValues.close()
		full[i].droppedValues.close()
	}
	ts.undoLog = reuseTxnSlice(ts.undoLog)
	ts.savepoints = ts.savepoints[:0]
	ts.managerTxn = nil
	ts.clearPending()
	ts.pendingBytes = 0
	ts.directWAL = false
	ts.writeSchemaSeq, ts.hasWriteSchemaSeq = 0, false
	ts.snapshotOnRead, ts.ownDefs = false, nil
	ts.writtenTrees.Store(nil)
	ts.fkChildScans = reuseTxnSlice(ts.fkChildScans)
	ts.readOrder = reuseTxnSlice(ts.readOrder)
	if len(ts.readValues) > maxReusedTxnEntries {
		ts.readValues = nil
	} else {
		clear(ts.readValues)
	}
	for i := range ts.rowBuf {
		ts.rowBuf[i] = nil
	}
	// Keep one arena block for the next transaction; a block that grew past
	// it (a large row) is dropped rather than held by the pool.
	if cap(ts.valueDataBuf) > rowArenaBlock {
		ts.valueDataBuf = nil
	} else {
		ts.valueDataBuf = ts.valueDataBuf[:0]
	}
	for k := range ts.treeCache {
		delete(ts.treeCache, k)
	}
	c.txnStatePool.Put(ts)
}

// maxReusedTxnEntries bounds the slices and maps a pooled transaction
// state keeps for the next transaction.
const maxReusedTxnEntries = 1024

// reuseTxnSlice empties s for the next transaction: nil when it grew past
// maxReusedTxnEntries, else cleared (no references kept) to length 0.
func reuseTxnSlice[T any](s []T) []T {
	if cap(s) > maxReusedTxnEntries {
		return nil
	}
	clear(s[:cap(s)])
	return s[:0]
}

// getCurrentTxnUndoLog returns the undo log for the current transaction.
func (c *Catalog) getCurrentTxnUndoLog() []undoEntry {
	if ts := c.getCurrentTxn(); ts != nil {
		return ts.undoLog
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.undoLog
}

// getCurrentTxnSavepoints returns the savepoints for the current transaction.
func (c *Catalog) getCurrentTxnSavepoints() []savepointEntry {
	if ts := c.getCurrentTxn(); ts != nil {
		return ts.savepoints
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.savepoints
}

// isCurrentTxnActive returns true if the current goroutine has an active
// transaction.  It resolves via the goroutine-to-txn map so it is safe under
// concurrent transactions (unlike the legacy c.txnActive bool).
func (c *Catalog) isCurrentTxnActive() bool {
	if ts := c.getCurrentTxn(); ts != nil {
		return ts.txnActive
	}
	return false
}

// getCurrentTxnID returns the ID of the current goroutine's active transaction,
// or 0 if none is active.  Safe under concurrency because it resolves via the
// goroutine-to-txn map instead of the legacy shared c.txnID field.
// CurrentTransactionID returns the ID of the calling goroutine's active
// transaction, or 0 when none is active.
func (c *Catalog) CurrentTransactionID() uint64 {
	return c.getCurrentTxnID()
}

// ManagerTransaction returns the transaction manager's transaction of the
// calling goroutine's open transaction, or nil.
func (c *Catalog) ManagerTransaction() interface{} {
	if ts := c.getCurrentTxn(); ts != nil && ts.txnActive {
		return ts.managerTxn
	}
	return nil
}

func (c *Catalog) getCurrentTxnID() uint64 {
	if ts := c.getCurrentTxn(); ts != nil {
		return ts.txnID
	}
	return 0
}

// appendUndoEntry appends an undo entry to the current transaction's undo log.
func (c *Catalog) appendUndoEntry(entry undoEntry) {
	// DROP TEMPORARY TABLE survives rollback. Bind changes to the object
	// that owned them, since a later CREATE can reuse its name. These
	// writers hold c.mu for reading or writing. Rename keeps the TableDef pointer.
	switch entry.action {
	case undoInsert, undoUpdate, undoDelete,
		undoCreateIndex, undoDropIndex, undoIndexAttributes, undoIndexOrder,
		undoAlterAddColumn, undoAlterDropColumn, undoAlterRename, undoAlterRenameColumn,
		undoAlterForeignKeys, undoAlterChecks, undoAlterModifyColumn, undoAlterPrimaryKey, undoAlterTableOptions:
		name := entry.tableName
		if entry.indexDef != nil {
			name = entry.indexDef.TableName
		}
		if table := c.tables[name]; table != nil && table.Temporary {
			entry.temporaryOwner = table
		}
	}

	if ts := c.getCurrentTxn(); ts != nil {
		ts.dropsTrees = ts.dropsTrees || entry.freesTrees
		ts.undoLog = append(ts.undoLog, entry)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.undoLog = append(c.undoLog, entry)
}

// truncateUndoLog truncates the current transaction's undo log to the given length.
func (c *Catalog) truncateUndoLog(length int) {
	if ts := c.getCurrentTxn(); ts != nil {
		ts.undoLog = ts.undoLog[:length]
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.undoLog = c.undoLog[:length]
}

// setCurrentTxnSavepoints sets the savepoints for the current transaction.
func (c *Catalog) setCurrentTxnSavepoints(sps []savepointEntry) {
	if ts := c.getCurrentTxn(); ts != nil {
		ts.savepoints = sps
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.savepoints = sps
}

func (c *Catalog) BeginTransaction(txnID uint64) {
	// Create the Manager transaction outside of c.mu.
	var managerTxn interface{}
	if mgr, ok := c.txnManager.(*txn.Manager); ok && mgr != nil {
		managerTxn = mgr.Begin(txn.DefaultOptions())
	}
	c.beginTransactionLocked(txnID, managerTxn)
}

// BeginTransactionWithTxn begins a catalog transaction using an existing
// manager transaction (e.g. one created by the engine). This avoids creating
// a redundant second transaction when the engine and catalog share the same
// txn.Manager.
func (c *Catalog) BeginTransactionWithTxn(txnID uint64, managerTxn interface{}) {
	c.beginTransactionLocked(txnID, managerTxn)
}

func (c *Catalog) beginTransactionLocked(txnID uint64, managerTxn interface{}) {
	// No c.mu needed: getTxnState() uses sync.Pool and registerGoroutineTxn
	// uses per-shard mutexes. Removing this RLock eliminates a major source
	// of contention for autocommit workloads where every statement begins a
	// new catalog transaction.
	cs := c.getTxnState()
	cs.txnID = txnID
	cs.txnActive = true
	cs.treePhase, cs.treeReader = c.treeReclaim.enter(), true
	cs.managerTxn = managerTxn
	cs.replCapturing = c.replCapture.Load() && !c.replicationCaptureSuspended()
	// Register goroutine-local txn state so concurrent writers (including autocommit)
	// each see their own transaction state via getCurrentTxn() without a second map lookup.
	c.registerGoroutineTxn(cs)
}

// pendingIdxOp is the net effect of one transaction's buffered updates on a
// single index key, used to collapse a delete+re-insert (or insert+delete) of
// the same key to its last operation before applying at commit.
type pendingIdxOp struct {
	isDelete bool
	value    []byte
}

// CommitTransaction validates, logs and applies the current transaction.
func (c *Catalog) CommitTransaction() error {
	var durable func() error
	if err := c.commitTransaction(&durable); err != nil {
		return err
	}
	// The commit is applied and its locks (commit shards, forUpdateMu) are
	// released: wait for its WAL records here, so commits touching the
	// same rows or shards do not queue behind each other's fsync. Other
	// sessions may read the rows before they are durable, as in InnoDB;
	// a commit that read them is logged after them, and a failed sync
	// fails the WAL for good (storage.ErrWALFailed), so it is never
	// durable without them.
	if durable != nil {
		if err := durable(); err != nil {
			return fmt.Errorf("%w: %w", ErrCommitNotDurable, err)
		}
	}
	return nil
}

// CommitTransactionDeferred is CommitTransaction returning before the
// commit is durable: wait (nil when nothing waits) blocks until it is and
// reports ErrCommitNotDurable like CommitTransaction. A replication master
// ships the commit and releases its ordering lock first, so concurrent
// commits share their fsyncs instead of taking turns.
func (c *Catalog) CommitTransactionDeferred() (wait func() error, err error) {
	var durable func() error
	if err := c.commitTransaction(&durable); err != nil {
		return nil, err
	}
	if durable == nil {
		return nil, nil
	}
	return func() error {
		if err := durable(); err != nil {
			return fmt.Errorf("%w: %w", ErrCommitNotDurable, err)
		}
		return nil
	}, nil
}

// ErrCommitNotDurable is returned by CommitTransaction when the commit was
// applied but its WAL records could not be made durable, or when applying
// buffered writes to trees failed after the WAL commit record was written.
// The WAL has failed (storage.ErrWALFailed) and refuses further writes; the
// database must be reopened, after which the commit will be recovered from WAL.
// The transaction is finished either way: do not roll it back.
var ErrCommitNotDurable = errors.New("commit applied but not durable")

type errPostWALApply struct {
	err error
}

func (e errPostWALApply) Error() string { return e.err.Error() }
func (e errPostWALApply) Unwrap() error { return e.err }

// failPostWALApply handles an apply failure that occurred after mt.CommitDeferred
// already appended the WALCommit record. The WAL is fail-stopped so no later
// commit or checkpoint can observe a divergent in-memory image, and the
// transaction state is finalized so callers will not attempt a bogus rollback
// of a WAL-committed transaction. Must be called with commitMu shards unlocked.
func (c *Catalog) failPostWALApply(ts *catalogTxnState, err error) error {
	if c.wal != nil {
		_ = c.wal.Fail(err)
	}
	if ts != nil {
		ts.txnActive = false
	}
	c.unregisterGoroutineTxn()
	if ts != nil {
		c.putTxnState(ts)
	}
	return fmt.Errorf("%w: %w", ErrCommitNotDurable, err)
}

// commitTransaction validates and applies the transaction; *durable
// receives the wait for its WAL records, called once all locks are
// released.
// writesTemporaryTablesOnly reports whether every write ts holds goes to
// a temporary table (a read-only transaction may commit those).
func (c *Catalog) writesTemporaryTablesOnly(ts *catalogTxnState) bool {
	if ts.spill != nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for tree := range ts.getPendingWriteMap() {
		name := tree
		if i := strings.IndexByte(name, ':'); i > 0 {
			name = name[:i]
		}
		t := c.tables[name]
		if t == nil || !t.Temporary {
			return false
		}
	}
	return true
}

// A deferred drop is undone with its undo entry at a savepoint. Recheck
// surviving entries before committing, including direct catalog callers
// that do not run the SQL engine's end-of-ALTER validation.
func (c *Catalog) validateIndexReplacements(ts *catalogTxnState) error {
	for i := range ts.undoLog {
		entry := &ts.undoLog[i]
		if !entry.deferredIndexCheck {
			continue
		}
		idx := entry.indexDef
		c.mu.RLock()
		missing := c.foreignKeyRequiresIndexLocked(idx)
		c.mu.RUnlock()
		if missing {
			return fmt.Errorf("Cannot drop index '%s': needed in a foreign key constraint", idx.DisplayName()) //nolint:staticcheck // MySQL's message (1553)
		}
	}
	return nil
}

func (c *Catalog) commitTransaction(durable *func() error) error {
	ts := c.getCurrentTxn()

	// Without a WAL, autocommit writes bypass the transaction machinery and
	// apply directly to the trees under autocommitWriteMu (see Insert/Update/
	// Delete). Take the same lock so a direct read-modify-write cannot slip
	// between this commit's validation and its apply — otherwise mixing
	// autocommit and explicit-transaction writers loses updates. With a WAL
	// the engine runs autocommit statements as implicit transactions that
	// validate here like any other, so the lock is not needed (and its
	// callers may already be inside an implicit transaction).
	if c.wal == nil {
		c.autocommitWriteMu.Lock()
		defer c.autocommitWriteMu.Unlock()
	}

	// Validate and apply outside any FOR UPDATE statement and column DDL
	// (see forUpdateMu). Taken before the commit locks: commits used to
	// take it after them, while VACUUM, CHECK TABLE and REINDEX take commit
	// locks under c.mu and column DDL takes c.mu under forUpdateMu, and the
	// three deadlocked (lock order: autocommitWriteMu, forUpdateMu, c.mu,
	// commit locks).
	defer c.lockForCommit(ts)()

	if ts != nil {
		if err := c.validateIndexReplacements(ts); err != nil {
			return err
		}
	}

	// When a txn.Manager bridge is active, commit through the Manager first.
	// This performs conflict detection and updates the version store.
	if ts != nil {
		if mt, ok := ts.managerTxn.(*txn.Transaction); ok && mt != nil {
			if mt.ReadOnly {
				mt.TemporaryWritesOnly = c.writesTemporaryTablesOnly(ts)
			}
			// Snapshot vector-index state for commit-time HNSW application
			// (buffered vector-table writes refresh HNSW at commit; option A
			// per refactor.md §1.16) BEFORE acquiring commit shards: the
			// snapshot takes Catalog.mu; the apply path must not.
			vecSnap := c.snapshotVectorIndexesForCommit(ts.writtenTreeNames())
			uniqSnap := c.snapshotUniqueChecksForCommit(ts)
			// Fast path: single-row transaction with no index updates and no
			// UNIQUE constraint to re-validate.
			// Bypass all batch-map allocations for the common case.
			if ts.spill != nil {
				// Spilled writes (catalog_pending_spill.go): applied a
				// chunk at a time.
				if err := c.commitSpilled(ts, mt, durable, vecSnap, uniqSnap); err != nil {
					var postErr errPostWALApply
					if errors.As(err, &postErr) {
						return c.failPostWALApply(ts, postErr.err)
					}
					return err
				}
			} else if ts.pendingLen() == 1 && len(ts.pendingAt(0).IndexUpdates) == 0 && uniqSnap == nil && c.readsInWriteShard(ts) {
				pw := ts.pendingAt(0)
				shard := c.commitLockIdx(pw.TreeName, pw.Key)
				c.commitMu[shard].Lock()
				if c.schemaChangedSince(ts) {
					c.commitMu[shard].Unlock()
					return fmt.Errorf("%w: the schema of a table this transaction writes changed", txn.ErrConflict)
				}
				if c.fkChildrenAppeared(ts) {
					c.commitMu[shard].Unlock()
					return fmt.Errorf("%w: a row now references a row this transaction deletes or changes", txn.ErrConflict)
				}

				// Validate reads using cached tree references (no c.mu needed).
				if err := validateReadValues(ts); err != nil {
					c.commitMu[shard].Unlock()
					return err
				}
				if err := validateWriteReads(ts); err != nil {
					c.commitMu[shard].Unlock()
					return err
				}

				tree, exists := ts.treeCache[pw.TreeName]
				if !exists || tree == nil {
					c.commitMu[shard].Unlock()
					return fmt.Errorf("partition tree %s not found", pw.TreeName)
				}

				mt.SetWriteSource(ts)
				mt.SetReadSource(ts)
				wait, err := mt.CommitDeferred()
				if err != nil {
					c.commitMu[shard].Unlock()
					return fmt.Errorf("txn manager commit: %w", err)
				}
				*durable = wait
				// One row and no index update: a single tree write, which
				// readers see whole without an apply guard.

				var putErr error
				if bt, ok := tree.(*btree.BTree); ok {
					putErr = bt.PutString(pw.Key, pw.Value)
				} else {
					putErr = tree.Put([]byte(pw.Key), pw.Value)
				}
				if putErr != nil {
					c.commitMu[shard].Unlock()
					return c.failPostWALApply(ts, fmt.Errorf("failed to apply buffered write to %s: %w", pw.TreeName, putErr))
				}
				if vecSnap != nil {
					if vecErr := c.applyCommitVectorUpdates(vecSnap, ts.pendingFrom(0)); vecErr != nil {
						c.commitMu[shard].Unlock()
						return c.failPostWALApply(ts, fmt.Errorf("failed to apply vector index update for %s: %w", pw.TreeName, vecErr))
					}
				}
				c.noteCommittedTables(ts)
				c.noteCommittedTombstones(ts)
				c.commitMu[shard].Unlock()
				ts.clearPending()
				ts.writtenTrees.Store(nil)
			} else {
				// General batch path for multi-row or index-updating transactions.
				// The maps are keyed by tree and index name: sized for the
				// number of writes, they took ~100 MB each per 1M rows.
				numPW := ts.pendingLen()
				tableKeys := make(map[string][][]byte, 4)
				tableVals := make(map[string][][]byte, 4)
				idxPuts := make(map[string][][]byte, 4)
				idxPutVals := make(map[string][][]byte, 4)
				idxDels := make(map[string][][]byte, 4)
				// Collapse repeated ops on the same index key to their net effect
				// (last op in pendingWrites order wins), so a delete+re-insert of a
				// unique key ends with the entry present and an insert+delete with it
				// absent; the same key must not land in both idxPuts and idxDels.
				idxNet := make(map[string]map[string]pendingIdxOp, 4)
				shardSet := make(map[int]struct{}, min(numPW*2, len(c.commitMu)))
				// Row writes collapse the same way: a DELETE then INSERT of
				// one key is applied as its final row only. Applying the
				// tombstone first let a concurrent statement see the row
				// missing for an instant (a DELETE that removed nothing, then
				// an INSERT failing with a duplicate key).
				rowPos := make(map[string]map[string]int, 4)
				// Writes per tree and index updates per index size the
				// lists and maps below (growing them by doubling allocated
				// each twice over).
				perTree := make(map[string]int, 4)
				perIndex := make(map[string]int, 4)
				for _, pw := range ts.pendingFrom(0) {
					perTree[pw.TreeName]++
					for _, idx := range pw.IndexUpdates {
						perIndex[idx.IndexName]++
					}
				}
				for _, pw := range ts.pendingFrom(0) {
					shardSet[c.commitLockIdx(pw.TreeName, pw.Key)] = struct{}{}
					pos := rowPos[pw.TreeName]
					if pos == nil {
						n := perTree[pw.TreeName]
						pos = make(map[string]int, n)
						rowPos[pw.TreeName] = pos
						tableKeys[pw.TreeName] = make([][]byte, 0, n)
						tableVals[pw.TreeName] = make([][]byte, 0, n)
					}
					if i, seen := pos[pw.Key]; seen {
						tableVals[pw.TreeName][i] = pw.Value
					} else {
						pos[pw.Key] = len(tableKeys[pw.TreeName])
						tableKeys[pw.TreeName] = append(tableKeys[pw.TreeName], []byte(pw.Key))
						tableVals[pw.TreeName] = append(tableVals[pw.TreeName], pw.Value)
					}
					for _, idx := range pw.IndexUpdates {
						m := idxNet[idx.IndexName]
						if m == nil {
							m = make(map[string]pendingIdxOp, perIndex[idx.IndexName])
							idxNet[idx.IndexName] = m
						}
						m[idx.Key] = pendingIdxOp{isDelete: idx.IsDelete, value: idx.Value}
						shardSet[c.commitLockIdx(idx.IndexName, idx.Key)] = struct{}{}
					}
				}
				for idxName, m := range idxNet {
					puts := 0
					for _, op := range m {
						if !op.isDelete {
							puts++
						}
					}
					if puts > 0 {
						idxPuts[idxName] = make([][]byte, 0, puts)
						idxPutVals[idxName] = make([][]byte, 0, puts)
					}
					for k, op := range m {
						if op.isDelete {
							idxDels[idxName] = append(idxDels[idxName], []byte(k))
						} else {
							idxPuts[idxName] = append(idxPuts[idxName], []byte(k))
							idxPutVals[idxName] = append(idxPutVals[idxName], op.value)
						}
					}
				}
				for wk := range ts.readValues {
					shardSet[c.commitLockIdx(wk.TreeName, wk.Key)] = struct{}{}
				}
				if uniqSnap != nil {
					for _, lk := range uniqSnap.lockKeys {
						shardSet[c.commitLockIdx(lk[0], lk[1])] = struct{}{}
					}
				}

				// Use cached tree references (no c.mu needed).
				tableTrees := make(map[string]btree.TreeStore, len(tableKeys))
				for name := range tableKeys {
					if tree, ok := ts.treeCache[name]; ok && tree != nil {
						tableTrees[name] = tree
					}
				}
				indexTrees := make(map[string]btree.TreeStore, len(idxPuts)+len(idxDels))
				for name := range idxPuts {
					if tree, ok := ts.treeCache[indexCacheKey(name)]; ok && tree != nil {
						indexTrees[name] = tree
					}
				}
				for name := range idxDels {
					if tree, ok := ts.treeCache[indexCacheKey(name)]; ok && tree != nil {
						indexTrees[name] = tree
					}
				}

				// Lock all touched shards in sorted order, validate, commit through
				// the Manager, apply writes, then unlock.
				if err := c.applyCommittedBatchWrites(ts, mt, durable, vecSnap, uniqSnap, tableKeys, tableVals, idxPuts, idxPutVals, idxDels, tableTrees, indexTrees, shardSet); err != nil {
					var postErr errPostWALApply
					if errors.As(err, &postErr) {
						return c.failPostWALApply(ts, postErr.err)
					}
					return err
				}
			}
		}
	}

	// Legacy path: write WAL commit record when no Manager handled it.
	managerHandledCommit := false
	if ts != nil && ts.managerTxn != nil {
		if _, ok := ts.managerTxn.(*txn.Transaction); ok {
			managerHandledCommit = true
		}
	}
	// Writes applied directly (partitioned DELETE, foreign-key actions, ...)
	// logged their records under the catalog transaction ID, which in an
	// autocommit statement differs from the ID the transaction manager
	// commits under: without a commit record of their own, recovery dropped
	// them and a committed write came back after a crash.
	if c.wal != nil && ts != nil && ts.txnActive && (!managerHandledCommit || ts.directWAL) {
		record := &storage.WALRecord{
			TxnID: ts.txnID,
			Type:  storage.WALCommit,
		}
		if err := c.wal.Append(record); err != nil {
			return err
		}
	}

	// The commit is applied: the trees its DROPs removed are freed once
	// no reader may hold them (catalog_dropped_tree_pages.go).
	if ts == nil {
		c.reclaimDroppedTreesOf(c.undoLog)
		c.undoLog = nil
		c.savepoints = nil
	}
	if ts != nil {
		if ts.dropsTrees { // a scan of a large DML undo log otherwise
			c.reclaimDroppedTreesOf(ts.undoLog)
		}
		ts.txnActive = false
		if ts.replCapturing {
			c.stashCommittedReplication(ts)
		}
	}
	c.unregisterGoroutineTxn()
	if ts != nil {
		c.putTxnState(ts)
	}
	return nil
}

// applyCommittedBatchWrites acquires all shards in sorted order, validates reads
// (SSI), commits through the Manager, applies the batch of table/index writes,
// and clears pending writes while holding the locks. The deferred unlock runs in
// reverse shard order. Callers hold no catalog locks on entry.
func (c *Catalog) applyCommittedBatchWrites(
	ts *catalogTxnState,
	mt *txn.Transaction,
	durable *func() error,
	vecSnap *vectorCommitSnapshot,
	uniqSnap *uniqueCommitSnapshot,
	tableKeys map[string][][]byte,
	tableVals map[string][][]byte,
	idxPuts map[string][][]byte,
	idxPutVals map[string][][]byte,
	idxDels map[string][][]byte,
	tableTrees map[string]btree.TreeStore,
	indexTrees map[string]btree.TreeStore,
	shardSet map[int]struct{},
) error {
	sortedShards := make([]int, 0, len(shardSet))
	for s := range shardSet {
		sortedShards = append(sortedShards, s)
	}
	sort.Ints(sortedShards)
	for _, s := range sortedShards {
		c.commitMu[s].Lock()
	}
	defer func() {
		for i := len(sortedShards) - 1; i >= 0; i-- {
			c.commitMu[sortedShards[i]].Unlock()
		}
	}()
	// The caller (CommitTransaction) holds forUpdateMu shared.
	if c.schemaChangedSince(ts) {
		return fmt.Errorf("%w: the schema of a table this transaction writes changed", txn.ErrConflict)
	}
	if c.fkChildrenAppeared(ts) {
		return fmt.Errorf("%w: a row now references a row this transaction deletes or changes", txn.ErrConflict)
	}

	// Validate reads and commit through the Manager while holding locks.
	if err := validateReadValues(ts); err != nil {
		return err
	}
	if err := validateWriteReads(ts); err != nil {
		return err
	}

	for name := range tableKeys {
		if _, exists := tableTrees[name]; !exists {
			return fmt.Errorf("partition tree %s not found", name)
		}
	}
	for name := range idxPuts {
		if _, exists := indexTrees[name]; !exists {
			return fmt.Errorf("index tree %s not found", name)
		}
	}
	for name := range idxDels {
		if _, exists := indexTrees[name]; !exists {
			return fmt.Errorf("index tree %s not found", name)
		}
	}

	if err := c.validateUniqueAtCommit(ts, uniqSnap, idxPuts, idxPutVals, indexTrees); err != nil {
		return err
	}

	mt.SetWriteSource(ts)
	mt.SetReadSource(ts)
	wait, err := mt.CommitDeferred()
	if err != nil {
		return fmt.Errorf("txn manager commit: %w", err)
	}
	// The caller waits for durability after the locks are released.
	*durable = wait
	// Readers see this commit whole (catalog_apply_guard.go): marked
	// after the WAL write, for the tree writes only.
	defer c.beginApplyPending(ts)()

	// Apply writes while still holding locks. Any error after mt.CommitDeferred
	// is wrapped in errPostWALApply so commitTransaction fail-stops the WAL
	// and finalizes txn state once commit shards are unlocked.
	for name, keys := range tableKeys {
		tree := tableTrees[name]
		if err := tree.PutBatch(keys, tableVals[name]); err != nil {
			return errPostWALApply{fmt.Errorf("failed to apply buffered writes to %s: %w", name, err)}
		}
	}
	for name, keys := range idxPuts {
		tree := indexTrees[name]
		if err := tree.PutBatch(keys, idxPutVals[name]); err != nil {
			return errPostWALApply{fmt.Errorf("failed to apply buffered index writes to %s: %w", name, err)}
		}
	}
	for name, keys := range idxDels {
		tree := indexTrees[name]
		if err := tree.DeleteBatch(keys); err != nil {
			return errPostWALApply{fmt.Errorf("failed to apply buffered index deletes to %s: %w", name, err)}
		}
	}
	if vecSnap != nil {
		if vecErr := c.applyCommitVectorUpdates(vecSnap, ts.pendingFrom(0)); vecErr != nil {
			return errPostWALApply{fmt.Errorf("failed to apply vector index updates: %w", vecErr)}
		}
	}
	c.noteCommittedTables(ts)
	c.noteCommittedTombstones(ts)
	ts.clearPending()
	ts.writtenTrees.Store(nil)
	return nil
}

func readCommitValidationValue(tree btree.TreeStore, treeName, key string) ([]byte, error) {
	var (
		currentValue []byte
		err          error
	)
	if bt, ok := tree.(*btree.BTree); ok {
		currentValue, err = bt.GetString(key)
	} else {
		currentValue, err = tree.Get([]byte(key))
	}
	if err == nil {
		return currentValue, nil
	}
	if errors.Is(err, btree.ErrKeyNotFound) {
		return nil, nil
	}
	return nil, fmt.Errorf("failed to validate read for %s/%s: %w", treeName, key, err)
}

// vectorCommitSnapshot captures the vector-index state needed to apply
// commit-time HNSW refreshes for buffered writes WITHOUT holding Catalog.mu
// inside the commit section (commit paths take only commitMu shards; the
// HNSW graphs and the catalog tree are internally synchronized).
type vectorCommitSnapshot struct {
	tables map[string]*vectorTableCommitState
}

type vectorTableCommitState struct {
	defs   []*VectorIndexDef
	colIdx map[*VectorIndexDef]int
	cols   int // table column count, for row decode
}

// logicalTreeName strips the partition suffix from a tree name ("pm:p0" →
// "pm"): table names cannot contain ':' (the anchored identifier regex), so
// the first colon is always the partition separator. Vector index
// definitions and table defs are keyed by the logical table name, while
// Phase-3 buffered partition writes are keyed by their partition tree.
func logicalTreeName(treeName string) string {
	if i := strings.IndexByte(treeName, ':'); i >= 0 {
		return treeName[:i]
	}
	return treeName
}

// snapshotVectorIndexesForCommit returns nil when no vector index exists at
// all (the common case: one RLock/RUnlock, no allocation). Otherwise it
// captures, per pending-write table, the vector index definitions whose
// HNSW graphs must be refreshed at commit.
func (c *Catalog) snapshotVectorIndexesForCommit(trees []string) *vectorCommitSnapshot {
	c.mu.RLock()
	if len(c.vectorIndexes) == 0 {
		c.mu.RUnlock()
		return nil
	}
	checked := make(map[string]bool, 4) // by logical table
	var snap *vectorCommitSnapshot
	for _, tree := range trees {
		logical := logicalTreeName(tree)
		if checked[logical] {
			continue
		}
		checked[logical] = true
		var defs []*VectorIndexDef
		for _, vi := range c.vectorIndexes {
			if vi.TableName == logical && vi.HNSW != nil {
				defs = append(defs, vi)
			}
		}
		if len(defs) == 0 {
			continue
		}
		table, ok := c.tables[logical]
		if !ok || table == nil {
			continue // table dropped mid-transaction; nothing to refresh
		}
		st := &vectorTableCommitState{defs: defs, colIdx: make(map[*VectorIndexDef]int, len(defs)), cols: len(table.Columns)}
		for _, vi := range defs {
			idx := table.GetColumnIndex(vi.ColumnName)
			if idx < 0 {
				continue // indexed column gone; cannot refresh
			}
			st.colIdx[vi] = idx
		}
		if len(st.colIdx) == 0 {
			continue
		}
		if snap == nil {
			snap = &vectorCommitSnapshot{tables: make(map[string]*vectorTableCommitState)}
		}
		snap.tables[logical] = st
	}
	c.mu.RUnlock()
	return snap
}

// applyCommitVectorUpdates refreshes the HNSW entry for the final
// (last-wins per key) live-row write on each vector-indexed table. The
// direct path indexed vector-table rows at statement time; with the vector
// useBuffer exemption removed, buffered vector writes refresh here, at
// commit, so concurrent transactions never observe uncommitted embeddings
// (refactor.md §1.16, option A). Tombstoned values keep the existing
// search-time filtering behavior. Must be called AFTER the row writes have
// been applied, inside the commit section; it must not take Catalog.mu.
func (c *Catalog) applyCommitVectorUpdates(snap *vectorCommitSnapshot, writes iter.Seq2[int, PendingWrite]) error {
	if snap == nil || len(snap.tables) == 0 {
		return nil
	}
	type tableKey struct{ table, key string }
	final := make(map[tableKey]PendingWrite)
	for _, w := range writes {
		final[tableKey{logicalTreeName(w.TreeName), w.Key}] = w
	}
	for tableName, st := range snap.tables {
		persist := false
		for tk, w := range final {
			if tk.table != tableName {
				continue
			}
			vrow, err := decodeVersionedRow(w.Value, st.cols)
			if err != nil {
				return fmt.Errorf("failed to decode row for vector index refresh %s/%s: %w", tableName, tk.key, err)
			}
			if vrow.Version.DeletedAt > 0 {
				// Tombstone (a buffered delete, or a Phase-2 rekey's old
				// key): remove the node so search and tree agree
				// post-commit. For buffered deletes this is the SINGLE
				// delete point (the statement-time path no longer deletes
				// eagerly — refactor.md §1.16 rollback fix); HNSW.Delete
				// returns nil on a missing key, so rekeys stay idempotent.
				for _, vi := range st.defs {
					if _, ok := st.colIdx[vi]; !ok {
						continue
					}
					if err := vi.HNSW.Delete(tk.key); err != nil {
						return fmt.Errorf("failed to refresh vector index %s for %s: %w", vi.Name, tk.key, err)
					}
					persist = true
				}
				continue
			}
			for _, vi := range st.defs {
				if _, ok := st.colIdx[vi]; !ok {
					continue
				}
				if err := vi.HNSW.Delete(tk.key); err != nil {
					return fmt.Errorf("failed to refresh vector index %s for %s: %w", vi.Name, tk.key, err)
				}
				if err := c.indexRowForVector(vi, vrow.Data, tk.key, st.colIdx[vi]); err != nil {
					return fmt.Errorf("failed to refresh vector index %s for %s: %w", vi.Name, tk.key, err)
				}
				persist = true
			}
		}
		if persist {
			for _, vi := range st.defs {
				if err := c.storeVectorIndexDef(vi); err != nil {
					return fmt.Errorf("failed to persist vector index %s: %w", vi.Name, err)
				}
			}
		}
	}
	return nil
}

func (c *Catalog) FlushTableTrees() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.flushTableTreesLocked()
}

// FlushTableAndIndexTrees flushes every table tree and every secondary-index
// tree to their pages. A WAL checkpoint must use this rather than
// FlushTableTrees: the checkpoint truncates the WAL afterwards, so any index
// tree left unflushed would lose its committed entries on a crash while the
// table rows survive — index lookups would then silently miss rows.
func (c *Catalog) FlushTableAndIndexTrees() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if err := c.flushTableTreesLocked(); err != nil {
		return err
	}
	return c.flushIndexTreesLocked()
}

// flushTableTreesLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) flushTableTreesLocked() error {
	return flushTreeStoreMapLocked("table", c.tableTrees)
}

// flushIndexTreesLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) flushIndexTreesLocked() error {
	return flushTreeStoreMapLocked("index", c.indexTrees)
}

func flushTreeStoreMapLocked(kind string, trees map[string]btree.TreeStore) error {
	type item struct {
		name string
		tree btree.TreeStore
	}
	items := make([]item, 0, len(trees))
	for name, tree := range trees {
		items = append(items, item{name, tree})
	}

	workers := runtime.GOMAXPROCS(0)
	if workers > len(items) {
		workers = len(items)
	}

	var wg sync.WaitGroup
	errChan := make(chan error, len(items))
	sem := make(chan struct{}, workers)

	for _, it := range items {
		wg.Add(1)
		sem <- struct{}{}
		go func(name string, tree btree.TreeStore) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := tree.Flush(); err != nil {
				errChan <- fmt.Errorf("failed to flush %s %s: %w", kind, name, err)
			}
		}(it.name, it.tree)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		return err
	}
	return nil
}

func (c *Catalog) RollbackTransaction() error {
	// Rollback the Manager transaction first if present.
	ts := c.getCurrentTxn()

	// A SELECT executed inside this (still-open) transaction saw its buffered
	// writes (read-your-writes) and may have cached those uncommitted rows.
	// Collect every table the transaction touched so the query cache can be
	// invalidated once the rollback completes.
	touchedTables := make(map[string]bool)
	if ts != nil {
		for _, pw := range ts.pendingFrom(0) {
			if pw.TreeName != "" {
				touchedTables[pw.TreeName] = true
			}
		}
	}
	for _, e := range c.getCurrentTxnUndoLog() {
		if e.tableName != "" {
			touchedTables[e.tableName] = true
		}
	}
	defer func() {
		for tbl := range touchedTables {
			c.invalidateQueryCache(tbl)
		}
	}()

	managerHandled := false
	if ts != nil {
		if mt, ok := ts.managerTxn.(*txn.Transaction); ok && mt != nil {
			managerHandled = true
			_ = mt.Rollback() // best-effort; continue with catalog rollback
		}
		// Discard buffered writes.
		ts.clearPending()
		ts.writtenTrees.Store(nil)
	}

	// The rollback record is advisory (recovery drops a transaction
	// without a commit record), so failing to log it must not stop the
	// rollback: returning early left the transaction open on the
	// goroutine, and every later BEGIN on the connection failed with
	// "transaction already in progress" (a failed WAL refuses appends).
	// It is logged only when the commit would have logged a record under
	// this ID (writes applied before COMMIT, or no manager transaction),
	// and it waits for no fsync: a rollback before a row lock wait queued
	// behind another commit's fsync (TestCommitDoesNotHoldLocksThroughFsync).
	var walErr error
	if c.wal != nil && ts != nil && ts.txnActive && (!managerHandled || ts.directWAL) {
		record := &storage.WALRecord{
			TxnID: ts.txnID,
			Type:  storage.WALRollback,
		}
		walErr = c.wal.AppendWithoutSync(record)
	}

	undoLog := c.getCurrentTxnUndoLog()
	if len(undoLog) > 0 {
		// Temporary row undo also resolves its owner under the catalog lock.
		needsCatalogLock := false
		for _, e := range undoLog {
			if e.temporaryOwner != nil || isDDLUndo(e.action) {
				needsCatalogLock = true
				break
			}
		}

		var rollbackErr error
		if !needsCatalogLock {
			// Snapshot tree and table-def references under a brief RLock,
			// then replay DML undos without holding the catalog lock.
			c.mu.RLock()
			tableTrees := make(map[string]btree.TreeStore, len(undoLog))
			tableDefs := make(map[string]*TableDef, len(undoLog))
			indexTrees := make(map[string]btree.TreeStore)
			for _, e := range undoLog {
				if e.tableName != "" {
					tableTrees[e.tableName] = c.tableTrees[e.tableName]
					if td, ok := c.tables[e.tableName]; ok {
						tableDefs[e.tableName] = td
					}
				}
				for _, ic := range e.indexChanges {
					indexTrees[ic.indexName] = c.indexTrees[ic.indexName]
				}
			}
			c.mu.RUnlock()

			for i := len(undoLog) - 1; i >= 0; i-- {
				entry := undoLog[i]
				if err := c.applyDMLUndoEntry(entry, tableTrees, tableDefs, "rollback"); err != nil && rollbackErr == nil {
					rollbackErr = err
				}
				rollbackErr = reverseIndexChangesWithMaps(entry, indexTrees, "rollback", rollbackErr)
			}
		} else {
			c.mu.Lock()
			rollbackErr = c.replayUndoLog(len(undoLog)-1, 0, "rollback")
			c.mu.Unlock()
		}

		if ts == nil {
			c.mu.Lock()
			c.undoLog = nil
			c.savepoints = nil
			c.mu.Unlock()
		}
		if rollbackErr != nil {
			if ts != nil {
				ts.txnActive = false
			}
			c.unregisterGoroutineTxn()
			if ts != nil {
				c.putTxnState(ts)
			}
			return errors.Join(rollbackErr, walErr)
		}
	}

	if ts == nil {
		// Legacy single-transaction path: clear shared undo state.
		c.mu.Lock()
		c.undoLog = nil
		c.savepoints = nil
		c.mu.Unlock()
	}

	if ts != nil {
		ts.txnActive = false
	}
	c.unregisterGoroutineTxn()
	if ts != nil {
		c.putTxnState(ts)
	}
	return walErr
}

// replayUndoLog replays undo log entries in reverse from startIdx down to endIdx (inclusive).
func (c *Catalog) replayUndoLog(startIdx, endIdx int, errorPrefix string) error {
	undoLog := c.getCurrentTxnUndoLog()
	if startIdx < 0 || len(undoLog) == 0 {
		return nil
	}
	var rollbackErr error
	for i := startIdx; i >= endIdx; i-- {
		entry := undoLog[i]
		if err := c.applyUndoEntry(entry, errorPrefix); err != nil && rollbackErr == nil {
			rollbackErr = err
		}
		rollbackErr = c.reverseIndexChanges(entry, errorPrefix, rollbackErr)
	}
	return rollbackErr
}

func (c *Catalog) applyUndoEntry(entry undoEntry, errorPrefix string) error {
	if owner := entry.temporaryOwner; owner != nil {
		if c.tables[owner.Name] != owner {
			return nil
		}
		// CREATE TEMPORARY TABLE survives rollback. If it reused the
		// original name, keep both tables under their current names.
		// Earlier undo records must then follow the original object.
		if entry.action == undoAlterRename {
			if c.tables[entry.oldName] != nil {
				return nil
			}
			entry.newName = owner.Name
		}
		entry.tableName = owner.Name
		if entry.indexDef != nil && entry.indexDef.TableName != owner.Name {
			def := *entry.indexDef
			def.TableName = owner.Name
			entry.indexDef = &def
		}
	}
	tree := entry.tableTree
	if tree == nil {
		tree = c.tableTrees[entry.tableName]
	}
	switch entry.action {
	case undoInsert:
		if tree != nil {
			if err := tree.Delete(entry.key); err != nil {
				return fmt.Errorf("%s undoing insert: %w", errorPrefix, err)
			}
		}
		// The insert path removed the row key from the table's vector
		// indexes immediately (applyInsertRowDirect); the undo must remove
		// them too or rolled-back rows stay searchable via HNSW.
		if c.hasVectorIndexesForTable(entry.tableName) {
			if err := c.updateVectorIndexesForDelete(entry.tableName, string(entry.key)); err != nil {
				return fmt.Errorf("%s undoing insert (vector index): %w", errorPrefix, err)
			}
		}
	case undoUpdate:
		if tree != nil {
			// If the UPDATE moved the row to a new PK key, delete the orphaned
			// new-key row before restoring the old-key row; otherwise rollback
			// leaves both rows (the duplicate-orphan corruption).
			if len(entry.newKey) > 0 && (string(entry.newKey) != string(entry.key) || entry.newKeyTree != nil) {
				delTree := tree
				if entry.newKeyTree != nil {
					delTree = entry.newKeyTree
				}
				if err := delTree.Delete(entry.newKey); err != nil {
					return fmt.Errorf("%s undoing update (new key): %w", errorPrefix, err)
				}
				// The apply also indexed the row's vector at the new key
				// (applyUpdateEntryDirect rekeys on PK change); remove that
				// HNSW entry too or the rollback leaves it dangling.
				if c.hasVectorIndexesForTable(entry.tableName) {
					if err := c.updateVectorIndexesForDelete(entry.tableName, string(entry.newKey)); err != nil {
						return fmt.Errorf("%s undoing update (vector index): %w", errorPrefix, err)
					}
				}
			}
			if err := tree.Put(entry.key, entry.oldValue); err != nil {
				return fmt.Errorf("%s undoing update: %w", errorPrefix, err)
			}
		}
		// The update path rewrote the row key's vector entries immediately
		// (applyUpdateEntryDirect); the undo must restore them with the OLD
		// row's vectors or rolled-back rows keep stale vector content.
		if c.hasVectorIndexesForTable(entry.tableName) {
			if tbl, exists := c.tables[entry.tableName]; exists {
				vrow, derr := decodeVersionedRow(entry.oldValue, len(tbl.Columns))
				if derr != nil {
					return fmt.Errorf("%s undoing update (decode old row): %w", errorPrefix, derr)
				}
				if err := c.restoreVectorIndexesForUpdate(tbl, entry.tableName, []updateEntry{{key: entry.key, oldRow: vrow.Data}}); err != nil {
					return fmt.Errorf("%s undoing update (vector index): %w", errorPrefix, err)
				}
			}
		}
	case undoDelete:
		if tree != nil {
			if err := tree.Put(entry.key, entry.oldValue); err != nil {
				return fmt.Errorf("%s undoing delete: %w", errorPrefix, err)
			}
		}
		// Mirror applyDMLUndoEntry's undoDelete: deletes and REPLACE evictions
		// on vector-indexed tables remove/relocate HNSW entries at apply time
		// (applyInsertRowDirect/applyUpdateEntryDirect), and a REPLACE's new
		// row overwrites the entry at the same key. Restoring the row must
		// re-index its ORIGINAL vector or the restored row is unsearchable.
		if c.hasVectorIndexesForTable(entry.tableName) {
			if tbl, exists := c.tables[entry.tableName]; exists {
				// oldValue is the raw tree bytes: a VersionedRow JSON object (or a
				// legacy bare array). Use the canonical row decoder.
				vrow, derr := decodeVersionedRow(entry.oldValue, len(tbl.Columns))
				if derr != nil {
					return fmt.Errorf("%s undoing delete (decode old row): %w", errorPrefix, derr)
				}
				if err := c.restoreVectorIndexesForUpdate(tbl, entry.tableName, []updateEntry{{key: entry.key, oldRow: vrow.Data}}); err != nil {
					return fmt.Errorf("%s undoing delete (vector index): %w", errorPrefix, err)
				}
			}
		}
	case undoCreateTable:
		return c.undoCreateTableEntry(entry, errorPrefix)
	case undoDropTable:
		return c.undoDropTableEntry(entry, errorPrefix)
	case undoCreateIndex:
		return c.undoCreateIndexEntry(entry, errorPrefix)
	case undoDropIndex:
		return c.undoDropIndexEntry(entry, errorPrefix)
	case undoCreateFTSIndex:
		delete(c.ftsIndexes, entry.indexName)
		c.dropFTSPostings(entry.indexName)
		if err := c.deleteCatalogDef("fts:" + entry.indexName); err != nil {
			return fmt.Errorf("%s dropping full-text index %s: %w", errorPrefix, entry.indexName, err)
		}
	case undoDropFTSIndex:
		if entry.ftsIndexDef != nil {
			cloned := cloneFTSIndexDef(entry.ftsIndexDef)
			c.ftsIndexes[entry.indexName] = cloned
			if err := c.storeFTSIndexDef(cloned); err != nil {
				return fmt.Errorf("%s restoring full-text index def %s: %w", errorPrefix, entry.indexName, err)
			}
		}
	case undoCreateVectorIndex:
		delete(c.vectorIndexes, entry.indexName)
		if c.tree != nil {
			if err := c.tree.Delete([]byte("vec:" + entry.indexName)); err != nil {
				return fmt.Errorf("%s dropping vector index %s: %w", errorPrefix, entry.indexName, err)
			}
		}
	case undoDropVectorIndex:
		if entry.vectorIndexDef != nil {
			cloned := cloneVectorIndexDef(entry.vectorIndexDef)
			c.vectorIndexes[entry.indexName] = cloned
			if err := c.storeVectorIndexDef(cloned); err != nil {
				return fmt.Errorf("%s restoring vector index def %s: %w", errorPrefix, entry.indexName, err)
			}
		}
	case undoAlterAddColumn:
		if tbl, exists := c.tables[entry.tableName]; exists {
			tbl.Columns = entry.oldColumns
			tbl.buildColumnIndexCache()
			// Restore the pre-backfill row bytes; the backfill wrote the new
			// column's default directly to the tree, so restoring only the schema
			// would leave stale trailing values that corrupt a later re-add of the
			// column (the re-add's "len(values) <= oldColCount" guard would treat
			// the row as already populated and surface the rolled-back default).
			if t, e := c.rowStoreByNameLocked(entry.tableName); e {
				for _, rd := range entry.oldRowData {
					if err := t.Put(rd.key, rd.val); err != nil {
						return fmt.Errorf("%s restoring row data for %s after add column undo: %w", errorPrefix, entry.tableName, err)
					}
				}
				if entry.stripColumns > 0 {
					if err := stripRowColumns(t, entry.stripColumns); err != nil {
						return fmt.Errorf("%s restoring row data for %s after add column undo: %w", errorPrefix, entry.tableName, err)
					}
				}
			}
			if err := c.storeTableDef(tbl); err != nil {
				return fmt.Errorf("%s storing table def %s after add column undo: %w", errorPrefix, entry.tableName, err)
			}
		}
	case undoAlterModifyColumn:
		if tbl, exists := c.tables[entry.tableName]; exists {
			tbl.Columns = entry.oldColumns
			entry.oldHistogram.restore(tbl)
			tbl.buildColumnIndexCache()
			if t, e := c.rowStoreByNameLocked(entry.tableName); e {
				for _, rd := range entry.oldRowData {
					if err := t.Put(rd.key, rd.val); err != nil {
						return fmt.Errorf("%s restoring row data for %s after modify column undo: %w", errorPrefix, entry.tableName, err)
					}
				}
				if entry.savedValues != nil {
					if err := entry.savedValues.restore(t); err != nil {
						return fmt.Errorf("%s restoring row data for %s after modify column undo: %w", errorPrefix, entry.tableName, err)
					}
				}
				if entry.columnOrder != nil {
					if _, err := permuteRowColumns(t, entry.columnOrder, len(entry.columnOrder), -1); err != nil {
						return fmt.Errorf("%s restoring row data for %s after move column undo: %w", errorPrefix, entry.tableName, err)
					}
				}
			}
			if len(entry.oldRowData) > 0 || entry.savedValues != nil || entry.rebuildIndexes {
				if err := c.rebuildTableIndexesLocked(entry.tableName); err != nil {
					return fmt.Errorf("%s rebuilding indexes of %s after modify column undo: %w", errorPrefix, entry.tableName, err)
				}
			}
			if err := c.storeTableDef(tbl); err != nil {
				return fmt.Errorf("%s storing table def %s after modify column undo: %w", errorPrefix, entry.tableName, err)
			}
		}
	case undoAlterDropColumn:
		return c.undoAlterDropColumnEntry(entry, errorPrefix)
	case undoAlterPrimaryKey:
		return c.undoAlterPrimaryKeyEntry(entry, errorPrefix)
	case undoAlterRename:
		return c.undoAlterRenameEntry(entry, errorPrefix)
	case undoAlterRenameColumn:
		return c.undoAlterRenameColumnEntry(entry, errorPrefix)
	case undoAlterForeignKeys:
		if tbl, exists := c.tables[entry.tableName]; exists {
			tbl.ForeignKeys = cloneForeignKeys(entry.oldForeignKeys)
			if err := c.storeTableDef(tbl); err != nil {
				return fmt.Errorf("%s storing table def %s after foreign key undo: %w", errorPrefix, entry.tableName, err)
			}
		}
	case undoAlterChecks:
		if tbl, exists := c.tables[entry.tableName]; exists {
			tbl.Checks = cloneCheckDefs(entry.oldChecks)
			if entry.oldColumnChecks != nil {
				restoreColumnChecks(tbl, entry.oldColumnChecks)
			}
			if err := c.storeTableDef(tbl); err != nil {
				return fmt.Errorf("%s storing table def %s after check constraint undo: %w", errorPrefix, entry.tableName, err)
			}
		}
	case undoIndexAttributes:
		if idx, ok := c.indexes[entry.indexDef.Name]; ok {
			*idx = *entry.indexDef
			if err := c.storeIndexDef(idx); err != nil {
				return fmt.Errorf("%s storing index def %s: %w", errorPrefix, idx.Name, err)
			}
		}
	case undoIndexOrder:
		for name, seq := range entry.oldIndexSeqs {
			if idx, ok := c.indexes[name]; ok {
				idx.Seq = seq
			}
		}
	case undoAlterTableOptions:
		if tbl, exists := c.tables[entry.tableName]; exists {
			tbl.Collation, tbl.Comment = entry.oldCollation, entry.oldComment
			if saved := entry.oldTableOptions; saved != nil {
				tbl.RowFormat, tbl.Options = saved.rowFormat, saved.options
			}
			if err := c.storeTableDef(tbl); err != nil {
				return fmt.Errorf("%s storing table def %s after table options undo: %w", errorPrefix, entry.tableName, err)
			}
		}
	case undoCreateView:
		return c.undoCreateViewEntry(entry, errorPrefix)
	case undoDropView:
		return c.undoDropViewEntry(entry, errorPrefix)
	case undoCreateTrigger:
		return c.undoCreateTriggerEntry(entry, errorPrefix)
	case undoDropTrigger:
		return c.undoDropTriggerEntry(entry, errorPrefix)
	case undoCreateProcedure:
		return c.undoCreateProcedureEntry(entry, errorPrefix)
	case undoDropProcedure:
		return c.undoDropProcedureEntry(entry, errorPrefix)
	case undoCreateMaterializedView:
		return c.undoCreateMaterializedViewEntry(entry, errorPrefix)
	case undoDropMaterializedView:
		return c.undoDropMaterializedViewEntry(entry, errorPrefix)
	case undoCreateForeignTable:
		return c.undoCreateForeignTableEntry(entry, errorPrefix)
	case undoDropForeignTable:
		return c.undoDropForeignTableEntry(entry, errorPrefix)
	case undoEnableRLSTable:
		if c.rlsManager != nil && !entry.rlsTableWasEnabled {
			c.rlsManager.DisableTable(entry.rlsTableName)
			if err := c.deleteCatalogDef("rlst:" + strings.ToLower(entry.rlsTableName)); err != nil {
				return fmt.Errorf("%s removing RLS table metadata %s: %w", errorPrefix, entry.rlsTableName, err)
			}
		}
	case undoCreateRLSPolicy:
		if c.rlsManager != nil {
			if err := c.rlsManager.DropPolicy(entry.rlsTableName, entry.rlsPolicyName); err != nil && !errors.Is(err, security.ErrPolicyNotFound) {
				return fmt.Errorf("%s dropping RLS policy %s on %s: %w", errorPrefix, entry.rlsPolicyName, entry.rlsTableName, err)
			}
			if err := c.deleteCatalogDef("rlsp:" + strings.ToLower(entry.rlsTableName) + ":" + strings.ToLower(entry.rlsPolicyName)); err != nil {
				return fmt.Errorf("%s removing RLS policy metadata %s on %s: %w", errorPrefix, entry.rlsPolicyName, entry.rlsTableName, err)
			}
		}
	case undoDropRLSPolicy:
		if c.rlsManager == nil {
			c.rlsManager = security.NewManager()
		}
		if entry.rlsPolicy != nil {
			if err := c.rlsManager.CreatePolicy(entry.rlsPolicy); err != nil && !errors.Is(err, security.ErrPolicyAlreadyExists) {
				return fmt.Errorf("%s restoring RLS policy %s on %s: %w", errorPrefix, entry.rlsPolicyName, entry.rlsTableName, err)
			}
			if err := c.storeRLSEnabledTable(entry.rlsPolicy.TableName); err != nil {
				return fmt.Errorf("%s restoring RLS table metadata %s: %w", errorPrefix, entry.rlsPolicy.TableName, err)
			}
			if err := c.storeRLSPolicyDef(entry.rlsPolicy); err != nil {
				return fmt.Errorf("%s restoring RLS policy metadata %s on %s: %w", errorPrefix, entry.rlsPolicyName, entry.rlsTableName, err)
			}
		}
	}
	return nil
}

func (c *Catalog) undoCreateTableEntry(entry undoEntry, errorPrefix string) error {
	if td := c.tables[entry.tableName]; td != nil && td.Partition != nil {
		for _, name := range td.getPartitionTreeNames() {
			delete(c.tableTrees, name)
		}
	}
	delete(c.tables, entry.tableName)
	delete(c.tableTrees, entry.tableName)
	delete(c.stats, entry.tableName)
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName == entry.tableName {
			delete(c.indexes, idxName)
			delete(c.indexTrees, idxName)
		}
	}
	if c.tree != nil {
		if err := c.tree.Delete([]byte("tbl:" + entry.tableName)); err != nil {
			return fmt.Errorf("%s removing table %s: %w", errorPrefix, entry.tableName, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropTableEntry(entry undoEntry, errorPrefix string) error {
	if entry.tableDef != nil {
		c.tables[entry.tableName] = entry.tableDef
		entry.tableDef.buildColumnIndexCache()
	}
	if entry.tableTree != nil {
		c.tableTrees[entry.tableName] = entry.tableTree
	}
	for name, tree := range entry.partTrees {
		c.tableTrees[name] = tree
	}
	for idxName, idxDef := range entry.tableIndexes {
		c.indexes[idxName] = idxDef
	}
	for idxName, idxTree := range entry.tableIdxTrees {
		c.indexTrees[idxName] = idxTree
	}
	if entry.tableDef != nil {
		if err := c.storeTableDef(entry.tableDef); err != nil {
			return fmt.Errorf("%s restoring table def %s: %w", errorPrefix, entry.tableName, err)
		}
	}
	for idxName, idxDef := range entry.tableIndexes {
		if idxDef == nil {
			continue
		}
		if err := c.storeIndexDef(idxDef); err != nil {
			return fmt.Errorf("%s restoring index def %s: %w", errorPrefix, idxName, err)
		}
	}
	if entry.rlsTableWasEnabled {
		if c.rlsManager == nil {
			c.rlsManager = security.NewManager()
		}
		c.enableRLS = true
		c.rlsManager.EnableTable(entry.tableName)
		if err := c.storeRLSEnabledTable(entry.tableName); err != nil {
			return fmt.Errorf("%s restoring RLS table metadata %s: %w", errorPrefix, entry.tableName, err)
		}
	}
	for _, policy := range entry.rlsPolicies {
		if policy == nil {
			continue
		}
		if c.rlsManager == nil {
			c.rlsManager = security.NewManager()
		}
		c.enableRLS = true
		if err := c.rlsManager.CreatePolicy(policy); err != nil && !errors.Is(err, security.ErrPolicyAlreadyExists) {
			return fmt.Errorf("%s restoring RLS policy %s on %s: %w", errorPrefix, policy.Name, policy.TableName, err)
		}
		if err := c.storeRLSPolicyDef(policy); err != nil {
			return fmt.Errorf("%s restoring RLS policy metadata %s on %s: %w", errorPrefix, policy.Name, policy.TableName, err)
		}
	}
	return nil
}

func (c *Catalog) undoCreateIndexEntry(entry undoEntry, errorPrefix string) error {
	idx := c.indexes[entry.indexName]
	delete(c.indexes, entry.indexName)
	delete(c.indexTrees, entry.indexName)
	// storeIndexDef skips temporary indexes, including renamed ones.
	if c.tree != nil && (idx == nil || !idx.Temporary) {
		if err := c.tree.Delete([]byte("idx:" + entry.indexName)); err != nil {
			return fmt.Errorf("%s dropping index %s: %w", errorPrefix, entry.indexName, err)
		}
	}
	if table := c.tables[entry.tableName]; table != nil && entry.oldHistogram != nil {
		entry.oldHistogram.restore(table)
		if err := c.storeTableDef(table); err != nil {
			return fmt.Errorf("%s restoring histogram for %s: %w", errorPrefix, table.Name, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropIndexEntry(entry undoEntry, errorPrefix string) error {
	if entry.indexDef != nil {
		c.indexes[entry.indexName] = entry.indexDef
	}
	if entry.indexTree != nil {
		c.indexTrees[entry.indexName] = entry.indexTree
	}
	if entry.indexDef != nil {
		if err := c.storeIndexDef(entry.indexDef); err != nil {
			return fmt.Errorf("%s restoring index def %s: %w", errorPrefix, entry.indexName, err)
		}
	}
	return nil
}

func (c *Catalog) undoAlterDropColumnEntry(entry undoEntry, errorPrefix string) error {
	tbl, exists := c.tables[entry.tableName]
	if !exists {
		return nil
	}
	tbl.Columns = entry.oldColumns
	entry.oldHistogram.restore(tbl)
	tbl.buildColumnIndexCache()
	if t, e := c.rowStoreByNameLocked(entry.tableName); e && entry.droppedValues != nil {
		if err := entry.droppedValues.restore(t); err != nil {
			return fmt.Errorf("%s restoring row data for %s: %w", errorPrefix, entry.tableName, err)
		}
	}
	for idxName, idxDef := range entry.droppedIndexes {
		if entry.temporaryOwner != nil && idxDef != nil {
			idxDef.TableName = tbl.Name
		}
		c.indexes[idxName] = idxDef
	}
	for idxName, idxTree := range entry.droppedIdxTrees {
		c.indexTrees[idxName] = idxTree
	}
	if err := c.storeTableDef(tbl); err != nil {
		return fmt.Errorf("%s storing table def %s: %w", errorPrefix, entry.tableName, err)
	}
	for idxName, idxDef := range entry.droppedIndexes {
		if idxDef == nil {
			continue
		}
		if err := c.storeIndexDef(idxDef); err != nil {
			return fmt.Errorf("%s restoring dropped index def %s: %w", errorPrefix, idxName, err)
		}
	}
	return nil
}

func (c *Catalog) undoAlterRenameEntry(entry undoEntry, errorPrefix string) error {
	tbl, exists := c.tables[entry.newName]
	if !exists {
		return nil
	}
	if err := c.renameTemporaryWritesLocked(tbl, entry.oldName); err != nil {
		return fmt.Errorf("%s restoring temporary writes for %s: %w", errorPrefix, entry.oldName, err)
	}
	delete(c.tables, entry.newName)
	c.tables[entry.oldName] = tbl
	tbl.Name = entry.oldName
	tbl.ForeignKeys = entry.oldForeignKeys
	c.moveRenameStateLocked(entry.newName, entry.oldName)
	if entry.oldColumnChecks != nil {
		tbl.Checks = cloneCheckDefs(entry.oldChecks)
		restoreColumnChecks(tbl, entry.oldColumnChecks)
	}
	if tree, treeExists := c.tableTrees[entry.newName]; treeExists {
		delete(c.tableTrees, entry.newName)
		c.tableTrees[entry.oldName] = tree
	}
	c.renamePartitionTreesLocked(tbl, entry.newName, entry.oldName)
	for _, idxDef := range c.indexes {
		if idxDef.TableName == entry.newName {
			idxDef.TableName = entry.oldName
		}
	}
	if err := c.renameFTSTableLocked(entry.newName, entry.oldName); err != nil {
		return fmt.Errorf("%s %w", errorPrefix, err)
	}
	if err := c.renameRLSTableLocked(entry.newName, entry.oldName); err != nil {
		return fmt.Errorf("%s %w", errorPrefix, err)
	}
	changedFKTables := make(map[string]*TableDef)
	for tableName, tbl := range c.tables {
		for i := range tbl.ForeignKeys {
			if strings.EqualFold(tbl.ForeignKeys[i].ReferencedTable, entry.newName) {
				tbl.ForeignKeys[i].ReferencedTable = entry.oldName
				changedFKTables[tableName] = tbl
			}
		}
	}
	if c.tree != nil && !tbl.Temporary {
		if err := c.tree.Delete([]byte("tbl:" + entry.newName)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return fmt.Errorf("%s removing renamed table def %s: %w", errorPrefix, entry.newName, err)
		}
		if err := c.storeTableDef(tbl); err != nil {
			return fmt.Errorf("%s restoring renamed table def %s: %w", errorPrefix, entry.oldName, err)
		}
	}
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName == entry.oldName {
			if err := c.storeIndexDef(idxDef); err != nil {
				return fmt.Errorf("%s storing index def %s after rename table undo: %w", errorPrefix, idxName, err)
			}
		}
	}
	for tableName, tbl := range changedFKTables {
		if tableName == entry.oldName {
			continue
		}
		if err := c.storeTableDef(tbl); err != nil {
			return fmt.Errorf("%s storing foreign key metadata for table %s after rename table undo: %w", errorPrefix, tableName, err)
		}
	}
	return nil
}

func (c *Catalog) undoAlterRenameColumnEntry(entry undoEntry, errorPrefix string) error {
	tbl, exists := c.tables[entry.tableName]
	if !exists {
		return nil
	}
	for i, col := range tbl.Columns {
		if strings.EqualFold(col.Name, entry.newName) {
			tbl.Columns[i].Name = entry.oldName
			break
		}
	}
	tbl.PrimaryKey = entry.oldPrimaryKeyColumns
	entry.oldHistogram.restore(tbl)
	tbl.buildColumnIndexCache()
	renameCheckColumnReferences(tbl, entry.newName, entry.oldName)
	if err := c.renameFTSColumnLocked(entry.tableName, entry.newName, entry.oldName); err != nil {
		return fmt.Errorf("%s %w", errorPrefix, err)
	}
	for _, idxDef := range c.indexes {
		if idxDef.TableName == entry.tableName {
			for i, idxCol := range idxDef.Columns {
				if strings.EqualFold(idxCol, entry.newName) {
					idxDef.Columns[i] = entry.oldName
				}
			}
		}
	}
	changedFKTables := make(map[string]*TableDef)
	if renameForeignKeyColumns(tbl.ForeignKeys, entry.newName, entry.oldName) {
		changedFKTables[entry.tableName] = tbl
	}
	for tableName, table := range c.tables {
		if renameReferencedForeignKeyColumns(table.ForeignKeys, entry.tableName, entry.newName, entry.oldName) {
			changedFKTables[tableName] = table
		}
	}
	if err := c.storeTableDef(tbl); err != nil {
		return fmt.Errorf("%s storing table def %s after rename column undo: %w", errorPrefix, entry.tableName, err)
	}
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName == entry.tableName {
			if err := c.storeIndexDef(idxDef); err != nil {
				return fmt.Errorf("%s storing index def %s after rename column undo: %w", errorPrefix, idxName, err)
			}
		}
	}
	for tableName, table := range changedFKTables {
		if tableName == entry.tableName {
			continue
		}
		if err := c.storeTableDef(table); err != nil {
			return fmt.Errorf("%s storing foreign key metadata for table %s after rename column undo: %w", errorPrefix, tableName, err)
		}
	}
	return nil
}

func (c *Catalog) undoCreateViewEntry(entry undoEntry, errorPrefix string) error {
	delete(c.views, entry.viewName)
	delete(c.viewSQL, entry.viewName)
	delete(c.viewTemporary, entry.viewName)
	if c.tree != nil && !entry.viewTemporary {
		if err := c.tree.Delete([]byte("view:" + entry.viewName)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return fmt.Errorf("%s removing view %s: %w", errorPrefix, entry.viewName, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropViewEntry(entry undoEntry, errorPrefix string) error {
	if c.views == nil {
		c.views = make(map[string]*query.SelectStmt)
	}
	if c.viewSQL == nil {
		c.viewSQL = make(map[string]string)
	}
	c.views[entry.viewName] = entry.viewQuery
	c.viewSQL[entry.viewName] = entry.viewSQL
	if c.viewTemporary == nil {
		c.viewTemporary = make(map[string]bool)
	}
	c.viewTemporary[entry.viewName] = entry.viewTemporary
	if strings.TrimSpace(c.viewSQL[entry.viewName]) == "" {
		c.viewSQL[entry.viewName] = createViewSQL(entry.viewName, entry.viewQuery)
	}
	if c.tree != nil && !entry.viewTemporary {
		if err := c.storeViewDef(entry.viewName, c.viewSQL[entry.viewName]); err != nil {
			return fmt.Errorf("%s restoring view %s: %w", errorPrefix, entry.viewName, err)
		}
	}
	return nil
}

func (c *Catalog) undoCreateTriggerEntry(entry undoEntry, errorPrefix string) error {
	delete(c.triggers, entry.triggerName)
	delete(c.triggerSQL, entry.triggerName)
	if c.tree != nil {
		if err := c.tree.Delete([]byte("trg:" + entry.triggerName)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return fmt.Errorf("%s removing trigger %s: %w", errorPrefix, entry.triggerName, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropTriggerEntry(entry undoEntry, errorPrefix string) error {
	if c.triggers == nil {
		c.triggers = make(map[string]*query.CreateTriggerStmt)
	}
	if c.triggerSQL == nil {
		c.triggerSQL = make(map[string]string)
	}
	c.triggers[entry.triggerName] = entry.triggerStmt
	c.triggerSQL[entry.triggerName] = entry.triggerSQL
	if strings.TrimSpace(c.triggerSQL[entry.triggerName]) == "" {
		c.triggerSQL[entry.triggerName] = createTriggerSQL(entry.triggerStmt)
	}
	if entry.triggerStmt != nil {
		entry.triggerStmt.RawSQL = c.triggerSQL[entry.triggerName]
	}
	if c.tree != nil {
		if err := c.storeTriggerDef(entry.triggerName, c.triggerSQL[entry.triggerName]); err != nil {
			return fmt.Errorf("%s restoring trigger %s: %w", errorPrefix, entry.triggerName, err)
		}
	}
	return nil
}

func (c *Catalog) undoCreateProcedureEntry(entry undoEntry, errorPrefix string) error {
	defer c.refreshStoredFunctions()
	delete(c.procedures, entry.procedureName)
	delete(c.procedureSQL, entry.procedureName)
	if c.tree != nil {
		if err := c.tree.Delete([]byte("proc:" + entry.procedureName)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return fmt.Errorf("%s removing procedure %s: %w", errorPrefix, entry.procedureName, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropProcedureEntry(entry undoEntry, errorPrefix string) error {
	defer c.refreshStoredFunctions()
	if c.procedures == nil {
		c.procedures = make(map[string]*query.CreateProcedureStmt)
	}
	if c.procedureSQL == nil {
		c.procedureSQL = make(map[string]string)
	}
	c.procedures[entry.procedureName] = entry.procedureStmt
	c.procedureSQL[entry.procedureName] = entry.procedureSQL
	if strings.TrimSpace(c.procedureSQL[entry.procedureName]) == "" {
		c.procedureSQL[entry.procedureName] = createProcedureSQL(entry.procedureStmt)
	}
	if entry.procedureStmt != nil {
		entry.procedureStmt.RawSQL = c.procedureSQL[entry.procedureName]
	}
	if c.tree != nil {
		if err := c.storeProcedureDef(entry.procedureName, c.procedureSQL[entry.procedureName]); err != nil {
			return fmt.Errorf("%s restoring procedure %s: %w", errorPrefix, entry.procedureName, err)
		}
	}
	return nil
}

func (c *Catalog) undoCreateMaterializedViewEntry(entry undoEntry, errorPrefix string) error {
	delete(c.materializedViews, entry.materializedViewName)
	delete(c.materializedViewSQL, entry.materializedViewName)
	if c.cteResults != nil {
		delete(c.cteResults, toLowerFast(entry.materializedViewName))
	}
	if c.tree != nil {
		if err := c.tree.Delete([]byte("mv:" + entry.materializedViewName)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return fmt.Errorf("%s removing materialized view %s: %w", errorPrefix, entry.materializedViewName, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropMaterializedViewEntry(entry undoEntry, errorPrefix string) error {
	if c.materializedViews == nil {
		c.materializedViews = make(map[string]*MaterializedViewDef)
	}
	if c.materializedViewSQL == nil {
		c.materializedViewSQL = make(map[string]string)
	}
	c.materializedViews[entry.materializedViewName] = cloneMaterializedViewDef(entry.materializedViewDef)
	c.materializedViewSQL[entry.materializedViewName] = entry.materializedViewSQL
	if strings.TrimSpace(c.materializedViewSQL[entry.materializedViewName]) == "" && entry.materializedViewDef != nil {
		c.materializedViewSQL[entry.materializedViewName] = createMaterializedViewSQL(entry.materializedViewName, entry.materializedViewDef.Query)
	}
	if c.cteResults != nil {
		delete(c.cteResults, toLowerFast(entry.materializedViewName))
	}
	if c.tree != nil {
		if err := c.storeMaterializedViewDef(
			entry.materializedViewName,
			c.materializedViewSQL[entry.materializedViewName],
			c.materializedViews[entry.materializedViewName],
		); err != nil {
			return fmt.Errorf("%s restoring materialized view %s: %w", errorPrefix, entry.materializedViewName, err)
		}
	}
	return nil
}

func (c *Catalog) undoCreateForeignTableEntry(entry undoEntry, errorPrefix string) error {
	delete(c.foreignTables, entry.foreignTableName)
	if c.tree != nil {
		if err := c.tree.Delete([]byte("ft:" + entry.foreignTableName)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return fmt.Errorf("%s removing foreign table %s: %w", errorPrefix, entry.foreignTableName, err)
		}
	}
	return nil
}

func (c *Catalog) undoDropForeignTableEntry(entry undoEntry, errorPrefix string) error {
	if c.foreignTables == nil {
		c.foreignTables = make(map[string]*ForeignTableDef)
	}
	c.foreignTables[entry.foreignTableName] = cloneForeignTableDef(entry.foreignTableDef)
	if c.tree != nil && entry.foreignTableDef != nil {
		if err := c.storeForeignTableDef(entry.foreignTableDef); err != nil {
			return fmt.Errorf("%s restoring foreign table %s: %w", errorPrefix, entry.foreignTableName, err)
		}
	}
	return nil
}

func (c *Catalog) reverseIndexChanges(entry undoEntry, errorPrefix string, rollbackErr error) error {
	if owner := entry.temporaryOwner; owner != nil && c.tables[owner.Name] != owner {
		return rollbackErr
	}
	for j := len(entry.indexChanges) - 1; j >= 0; j-- {
		idxChange := entry.indexChanges[j]
		idxTree, exists := c.indexTrees[idxChange.indexName]
		if !exists {
			continue
		}
		var err error
		if idxChange.wasAdded {
			err = idxTree.Delete(idxChange.key)
		} else {
			err = idxTree.Put(idxChange.key, idxChange.oldValue)
		}
		if err != nil && rollbackErr == nil {
			rollbackErr = fmt.Errorf("%s undoing index change: %w", errorPrefix, err)
		}
	}
	return rollbackErr
}

// isDDLUndo reports whether an undo action modifies catalog metadata maps.
func isDDLUndo(a undoAction) bool {
	switch a {
	case undoCreateTable, undoDropTable, undoCreateIndex, undoDropIndex,
		undoCreateFTSIndex, undoDropFTSIndex, undoCreateVectorIndex, undoDropVectorIndex,
		undoAlterAddColumn, undoAlterDropColumn, undoAlterRename, undoAlterRenameColumn, undoAlterForeignKeys, undoAlterChecks, undoAlterTableOptions,
		undoAlterModifyColumn, undoAlterPrimaryKey, undoIndexOrder, undoIndexAttributes,
		undoCreateView, undoDropView, undoCreateTrigger, undoDropTrigger,
		undoCreateProcedure, undoDropProcedure,
		undoCreateMaterializedView, undoDropMaterializedView,
		undoCreateForeignTable, undoDropForeignTable,
		undoEnableRLSTable, undoCreateRLSPolicy, undoDropRLSPolicy:
		return true
	default:
		return false
	}
}

// applyDMLUndoEntry replays a single DML undo entry using snapshotted trees.
// It must NOT be called with DDL entries.
func (c *Catalog) applyDMLUndoEntry(entry undoEntry, tableTrees map[string]btree.TreeStore, tableDefs map[string]*TableDef, errorPrefix string) error {
	tree := entry.tableTree
	if tree == nil {
		tree = tableTrees[entry.tableName]
	}
	switch entry.action {
	case undoInsert:
		if tree != nil {
			if err := tree.Delete(entry.key); err != nil {
				return fmt.Errorf("%s undoing insert: %w", errorPrefix, err)
			}
		}
		// The insert path indexed the row key's vector entries immediately
		// (applyInsertRowDirect — vector-indexed tables bypass buffering, so
		// this runs inside transactions too); the undo must remove them too
		// or rolled-back rows stay searchable via HNSW.
		if c.hasVectorIndexesForTable(entry.tableName) {
			if err := c.updateVectorIndexesForDelete(entry.tableName, string(entry.key)); err != nil {
				return fmt.Errorf("%s undoing insert (vector index): %w", errorPrefix, err)
			}
		}
	case undoUpdate:
		if tree != nil {
			// If the UPDATE moved the row to a new PK key, delete the orphaned
			// new-key row before restoring the old-key row; otherwise rollback
			// leaves both rows (the duplicate-orphan corruption).
			if len(entry.newKey) > 0 && (string(entry.newKey) != string(entry.key) || entry.newKeyTree != nil) {
				delTree := tree
				if entry.newKeyTree != nil {
					delTree = entry.newKeyTree
				}
				if err := delTree.Delete(entry.newKey); err != nil {
					return fmt.Errorf("%s undoing update (new key): %w", errorPrefix, err)
				}
				// The apply also indexed the row's vector at the new key
				// (applyUpdateEntryDirect rekeys on PK change); remove that
				// HNSW entry too or the rollback leaves it dangling.
				if c.hasVectorIndexesForTable(entry.tableName) {
					if err := c.updateVectorIndexesForDelete(entry.tableName, string(entry.newKey)); err != nil {
						return fmt.Errorf("%s undoing update (vector index): %w", errorPrefix, err)
					}
				}
			}
			if err := tree.Put(entry.key, entry.oldValue); err != nil {
				return fmt.Errorf("%s undoing update: %w", errorPrefix, err)
			}
		}
		// The update path rewrote the row key's vector entries immediately
		// (applyUpdateEntryDirect); the undo must restore them with the OLD
		// row's vectors or rolled-back rows keep stale vector content.
		if c.hasVectorIndexesForTable(entry.tableName) {
			if tbl := tableDefs[entry.tableName]; tbl != nil {
				vrow, derr := decodeVersionedRow(entry.oldValue, len(tbl.Columns))
				if derr != nil {
					return fmt.Errorf("%s undoing update (decode old row): %w", errorPrefix, derr)
				}
				if err := c.restoreVectorIndexesForUpdate(tbl, entry.tableName, []updateEntry{{key: entry.key, oldRow: vrow.Data}}); err != nil {
					return fmt.Errorf("%s undoing update (vector index): %w", errorPrefix, err)
				}
			}
		}
	case undoDelete:
		if tree != nil {
			if err := tree.Put(entry.key, entry.oldValue); err != nil {
				return fmt.Errorf("%s undoing delete: %w", errorPrefix, err)
			}
		}
		// REPLACE evictions and deletes on vector-indexed tables leave the
		// row's HNSW entries to later cleanup, and a REPLACE's new row
		// overwrites the entry at the same key (insertLocked replaces
		// existing nodes). Restoring the row must re-index its ORIGINAL
		// vector or the restored row carries the replacing statement's
		// stale vector content.
		if c.hasVectorIndexesForTable(entry.tableName) {
			if tbl := tableDefs[entry.tableName]; tbl != nil {
				// oldValue is the raw tree bytes: a VersionedRow JSON object (or a
				// legacy bare array). Use the canonical row decoder, not a bare
				// json.Unmarshal into a slice.
				vrow, derr := decodeVersionedRow(entry.oldValue, len(tbl.Columns))
				if derr != nil {
					return fmt.Errorf("%s undoing delete (decode old row): %w", errorPrefix, derr)
				}
				if err := c.restoreVectorIndexesForUpdate(tbl, entry.tableName, []updateEntry{{key: entry.key, oldRow: vrow.Data}}); err != nil {
					return fmt.Errorf("%s undoing delete (vector index): %w", errorPrefix, err)
				}
			}
		}
	}
	return nil
}

// reverseIndexChangesWithMaps replays index changes using snapshotted index trees.
func reverseIndexChangesWithMaps(entry undoEntry, indexTrees map[string]btree.TreeStore, errorPrefix string, rollbackErr error) error {
	for j := len(entry.indexChanges) - 1; j >= 0; j-- {
		idxChange := entry.indexChanges[j]
		idxTree := indexTrees[idxChange.indexName]
		if idxTree == nil {
			continue
		}
		var err error
		if idxChange.wasAdded {
			err = idxTree.Delete(idxChange.key)
		} else {
			err = idxTree.Put(idxChange.key, idxChange.oldValue)
		}
		if err != nil && rollbackErr == nil {
			rollbackErr = fmt.Errorf("%s undoing index change: %w", errorPrefix, err)
		}
	}
	return rollbackErr
}

func (c *Catalog) IsTransactionActive() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.isCurrentTxnActive()
}

// TransactionUntouched reports whether the calling goroutine has an open
// transaction that has written, locked and recorded nothing yet, and
// whether it reads a consistent snapshot. Such a transaction can be
// ended and begun again elsewhere without a visible difference (the
// MySQL protocol moves it when a client switches databases).
func (c *Catalog) TransactionUntouched() (untouched, snapshot bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ts := c.getCurrentTxn()
	if ts == nil || !c.isCurrentTxnActive() {
		return false, false
	}
	if ts.pendingLen() > 0 || len(ts.undoLog) > 0 || len(ts.savepoints) > 0 ||
		len(ts.readOrder) > 0 || len(ts.rowLockSet) > 0 || len(ts.sharedLockSet) > 0 || len(ts.fkChildScans) > 0 {
		return false, false
	}
	return true, ts.readSnapshot != nil
}

// PendingWriteTables lists the tables the calling goroutine's transaction
// has buffered writes for (its COMMIT writes them).
func (c *Catalog) PendingWriteTables() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ts := c.getCurrentTxn()
	if ts == nil || ts.pendingLen() == 0 {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for tree := range ts.getPendingWriteMap() {
		name := tree
		if i := strings.IndexByte(name, ':'); i > 0 {
			name = name[:i] // a partition tree: table:partition
		}
		if !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	return out
}

func savepointIndex(sps []savepointEntry, name string) int {
	return slices.IndexFunc(sps, func(sp savepointEntry) bool { return strings.EqualFold(sp.name, name) })
}

func (c *Catalog) Savepoint(name string) error {
	if !c.isCurrentTxnActive() {
		return fmt.Errorf("SAVEPOINT can only be used within a transaction")
	}
	pwPos, readPos := 0, 0
	idle := false
	undoPos := len(c.getCurrentTxnUndoLog())
	if ts := c.getCurrentTxn(); ts != nil {
		pwPos = ts.pendingLen()
		readPos = len(ts.readOrder)
		idle = ts.readSnapshot == nil && pwPos == 0 && readPos == 0 && undoPos == 0 &&
			len(ts.rowLockSet) == 0 && len(ts.sharedLockSet) == 0
	}
	// Reusing a name replaces the old mark and moves it to the newest position.
	sps := c.getCurrentTxnSavepoints()
	if i := savepointIndex(sps, name); i >= 0 {
		sps = slices.Delete(sps, i, i+1)
	}
	sps = append(sps, savepointEntry{
		name:            name,
		undoPos:         undoPos,
		pendingWritePos: pwPos,
		readPos:         readPos,
		idle:            idle,
	})
	c.setCurrentTxnSavepoints(sps)
	return nil
}

func (c *Catalog) RollbackToSavepoint(name string) error {
	if !c.isCurrentTxnActive() {
		return fmt.Errorf("ROLLBACK TO SAVEPOINT can only be used within a transaction")
	}

	// Find the savepoint
	sps := c.getCurrentTxnSavepoints()
	spIdx := savepointIndex(sps, name)
	if spIdx < 0 {
		return fmt.Errorf("savepoint '%s' does not exist", name)
	}

	sp := sps[spIdx]
	ts := c.getCurrentTxn()
	err := c.rollbackToPositions(ts, sp.undoPos, sp.pendingWritePos, sp.readPos, "rollback to savepoint")
	if sp.idle && ts != nil && ts.readSnapshot != nil {
		ts.readSnapshot.Release()
		ts.readSnapshot = nil
		ts.snapshotOnRead = true
	}
	// Remove savepoints after this one (but keep the current savepoint)
	c.setCurrentTxnSavepoints(sps[:spIdx+1])
	return err
}

// rollbackToPositions undoes the transaction's undo entries from undoPos
// and its buffered writes from pwPos (ROLLBACK TO SAVEPOINT and
// RollbackStatement); readPos is the read position at the same moment.
func (c *Catalog) rollbackToPositions(ts *catalogTxnState, undoPos, pwPos, readPos int, what string) error {

	undoLog := c.getCurrentTxnUndoLog()
	if undoPos >= 0 && undoPos < len(undoLog) {
		// Use the same ownership checks as full rollback.
		needsCatalogLock := false
		for i := len(undoLog) - 1; i >= undoPos; i-- {
			if undoLog[i].temporaryOwner != nil || isDDLUndo(undoLog[i].action) {
				needsCatalogLock = true
				break
			}
		}

		var rollbackErr error
		if !needsCatalogLock {
			// Snapshot tree and table-def references under a brief RLock,
			// then replay DML undos without holding the catalog lock.
			c.mu.RLock()
			tableTrees := make(map[string]btree.TreeStore)
			tableDefs := make(map[string]*TableDef)
			indexTrees := make(map[string]btree.TreeStore)
			for i := len(undoLog) - 1; i >= undoPos; i-- {
				e := undoLog[i]
				if e.tableName != "" {
					tableTrees[e.tableName] = c.tableTrees[e.tableName]
					if td, ok := c.tables[e.tableName]; ok {
						tableDefs[e.tableName] = td
					}
				}
				for _, ic := range e.indexChanges {
					indexTrees[ic.indexName] = c.indexTrees[ic.indexName]
				}
			}
			c.mu.RUnlock()

			for i := len(undoLog) - 1; i >= undoPos; i-- {
				entry := undoLog[i]
				if err := c.applyDMLUndoEntry(entry, tableTrees, tableDefs, what); err != nil && rollbackErr == nil {
					rollbackErr = err
				}
				rollbackErr = reverseIndexChangesWithMaps(entry, indexTrees, what, rollbackErr)
			}
		} else {
			c.mu.Lock()
			rollbackErr = c.replayUndoLog(len(undoLog)-1, undoPos, what)
			c.mu.Unlock()
		}

		if rollbackErr != nil {
			c.truncateUndoLog(undoPos)
			if ts != nil {
				var tail []PendingWrite
				if pwPos >= 0 && pwPos <= ts.pendingLen() {
					for _, pw := range ts.pendingFrom(pwPos) {
						tail = append(tail, pw)
					}
					ts.truncatePending(pwPos)
				} else {
					rebuildPendingWriteMap(ts)
				}
				reconcileManagerWriteSetAfterSavepoint(ts, tail, readPos)
			}
			return rollbackErr
		}
	}

	// Truncate undo log to savepoint position
	c.truncateUndoLog(undoPos)
	// Truncate pending writes to savepoint position (buffered mode) and
	// reconcile the manager transaction's WriteSet so rolled-back rows are not
	// WAL-logged / version-published at commit.
	if ts != nil {
		var tail []PendingWrite
		if pwPos >= 0 && pwPos <= ts.pendingLen() {
			for _, pw := range ts.pendingFrom(pwPos) {
				tail = append(tail, pw)
			}
			ts.truncatePending(pwPos)
		} else {
			rebuildPendingWriteMap(ts)
		}
		reconcileManagerWriteSetAfterSavepoint(ts, tail, readPos)
	}
	return nil
}

// reconcileManagerWriteSetAfterSavepoint drops the reads of rows a savepoint
// rollback undid. (The writes need nothing: COMMIT logs and publishes the
// surviving pendingWrites, read through the manager's WriteSource, so a
// rolled-back row is never WAL-logged.)
func reconcileManagerWriteSetAfterSavepoint(ts *catalogTxnState, tail []PendingWrite, readPos int) {
	if ts == nil || len(tail) == 0 {
		return
	}
	// A read recorded by a write that is now being rolled back is no longer a
	// valid commit-time assumption: the rollback restores a pre-image, and a DDL
	// undo (e.g. ALTER TABLE ADD COLUMN row-data restore) may legitimately put a
	// *different* value than the read pre-image. Leaving the stale read in
	// readValues makes the commit-time read-validation see current != read and
	// raise a spurious ErrConflict. Drop read entries for rolled-back keys.
	// Only reads made after the savepoint: a key read before it (and written
	// by a statement the rollback keeps) still depends on that read. Dropping
	// it lost updates: UPDATE c SET n = n + 1, SAVEPOINT, UPDATE c again,
	// ROLLBACK TO SAVEPOINT left the first increment unvalidated.
	if len(ts.readValues) > 0 {
		if readPos < 0 || readPos > len(ts.readOrder) {
			readPos = len(ts.readOrder)
		}
		later := make(map[txn.WriteKey]bool, len(ts.readOrder)-readPos)
		for _, wk := range ts.readOrder[readPos:] {
			later[wk] = true
		}
		for i := range tail {
			wk := txn.WriteKey{TreeName: tail[i].TreeName, Key: tail[i].Key}
			if later[wk] {
				delete(ts.readValues, wk)
			}
		}
		kept := ts.readOrder[:readPos]
		for _, wk := range ts.readOrder[readPos:] {
			if _, ok := ts.readValues[wk]; ok {
				kept = append(kept, wk)
			}
		}
		ts.readOrder = kept
	}
}

func (c *Catalog) ReleaseSavepoint(name string) error {
	if !c.isCurrentTxnActive() {
		return fmt.Errorf("RELEASE SAVEPOINT can only be used within a transaction")
	}

	// RELEASE leaves later savepoints available for rollback.
	sps := c.getCurrentTxnSavepoints()
	i := savepointIndex(sps, name)
	if i < 0 {
		return fmt.Errorf("savepoint '%s' does not exist", name)
	}
	c.setCurrentTxnSavepoints(slices.Delete(sps, i, i+1))
	return nil
}

func (c *Catalog) TxnID() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.getCurrentTxnID()
}

// SetTxnManager connects the Catalog to a txn.Manager for MVCC multi-writer
// support. When set, DML operations buffer writes in the Manager transaction
// and apply them at commit time instead of mutating B-trees directly.
func (c *Catalog) SetTxnManager(mgr interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.txnManager = mgr
}

// hasTxnManager returns true when the Catalog is wired to a txn.Manager.
func (c *Catalog) hasTxnManager() bool {
	return c.txnManager != nil
}

// getCurrentManagerTxn returns the txn.Manager Transaction for the current
// catalog transaction, or nil if none exists.
func (c *Catalog) getCurrentManagerTxn() interface{} {
	if ts := c.getCurrentTxn(); ts != nil {
		return ts.managerTxn
	}
	return nil
}

// recordManagerRead records a read version and value for the given key in the
// current txn.Manager transaction's ReadSet. This enables conflict detection
// for read-modify-write cycles under SnapshotIsolation.
//
// tree is the tree the value was read from, cached for commit validation;
// callers scanning without c.mu must not let it be looked up in
// c.tableTrees, which DDL writes concurrently (a fatal concurrent map access).
func (c *Catalog) recordManagerRead(treeName string, key string, valueData []byte, tree btree.TreeStore) {
	// Snapshot the value we read for commit-time validation.
	if ts := c.getCurrentTxn(); ts != nil {
		if ts.readValues == nil {
			ts.readValues = make(map[txn.WriteKey]readSig)
		}
		var wk2 txn.WriteKey
		wk2.TreeName = treeName
		wk2.Key = key
		// First-read-wins: preserve the value observed the FIRST time this txn
		// touched the key. Overwriting with a later (already-changed) value would
		// mask a concurrent modification at commit — and would defeat SELECT ...
		// FOR UPDATE, whose recorded read must survive a subsequent UPDATE of the
		// same row for the conflict check to fire.
		if _, seen := ts.readValues[wk2]; seen {
			return
		}
		sig := sigOf(valueData)
		if c.isBufferedMode() {
			if mt, ok := c.getCurrentManagerTxn().(*txn.Transaction); ok && mt != nil {
				if mgr, ok := c.txnManager.(*txn.Manager); ok && mgr != nil {
					sig.ver, sig.managed = mgr.GetCurrentVersion(treeName, key), true
				}
			}
		}
		ts.readValues[wk2] = sig
		ts.readOrder = append(ts.readOrder, wk2)
		// Cache tree reference so CommitTransaction doesn't need c.mu.
		if ts.treeCache == nil {
			ts.treeCache = make(map[string]btree.TreeStore, 4)
		}
		if ts.treeCache[treeName] == nil && tree != nil {
			ts.treeCache[treeName] = tree
		}
	}
}

// recordManagerReadTs is the ts-cached variant of recordManagerRead.
func (c *Catalog) recordManagerReadTs(ts *catalogTxnState, treeName string, key string, valueData []byte, tree btree.TreeStore) {
	if ts == nil {
		return
	}
	if ts.readValues == nil {
		ts.readValues = make(map[txn.WriteKey]readSig)
	}
	var wk2 txn.WriteKey
	wk2.TreeName = treeName
	wk2.Key = key
	// First-read-wins (see recordManagerRead): keep the first observation so a
	// concurrent modification is detected at commit and SELECT ... FOR UPDATE is
	// not defeated by a later UPDATE of the same row.
	if _, seen := ts.readValues[wk2]; seen {
		return
	}
	sig := sigOf(valueData)
	if c.enableBufferedWrites && c.txnManager != nil && ts.managerTxn != nil && ts.txnActive {
		if mt, ok := ts.managerTxn.(*txn.Transaction); ok && mt != nil {
			if mgr, ok := c.txnManager.(*txn.Manager); ok && mgr != nil {
				sig.ver, sig.managed = mgr.GetCurrentVersion(treeName, key), true
			}
		}
	}
	ts.readValues[wk2] = sig
	ts.readOrder = append(ts.readOrder, wk2)
	if ts.treeCache == nil {
		ts.treeCache = make(map[string]btree.TreeStore, 4)
	}
	if ts.treeCache[treeName] == nil && tree != nil {
		ts.treeCache[treeName] = tree // not c.tableTrees: see recordManagerRead
	}
}

// isBufferedMode returns true when the current transaction should buffer
// writes instead of mutating B-trees directly.
func (c *Catalog) isBufferedMode() bool {
	return c.enableBufferedWrites && c.hasTxnManager() && c.getCurrentManagerTxn() != nil && c.isCurrentTxnActive()
}

// EnableBufferedWrites turns on the buffered DML path for MVCC multi-writer.
// Read-your-writes is fully implemented in scan, select, insert, update,
// delete, and fast-path execution.
func (c *Catalog) EnableBufferedWrites() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enableBufferedWrites = true
}

// ErrTransactionTooLarge is returned when a transaction's buffered writes
// exceed the configured limit (SetMaxTransactionWriteBytes).
var ErrTransactionTooLarge = errors.New("transaction too large: buffered writes exceed the configured limit")

// SetMaxTransactionWriteBytes bounds the approximate memory a single
// transaction may buffer before COMMIT. Writes are held in memory until
// commit, so an unbounded transaction (a 200k-row UPDATE buffered ~170 MB)
// could exhaust the process. <= 0 disables the limit.
func (c *Catalog) SetMaxTransactionWriteBytes(n int64) {
	atomic.StoreInt64(&c.maxPendingWriteBytes, n)
}

// pendingWriteSize approximates the memory held by one buffered write.
func pendingWriteSize(pw PendingWrite) int64 {
	n := int64(len(pw.TreeName) + len(pw.Key) + len(pw.Value) + 64)
	for _, u := range pw.IndexUpdates {
		n += int64(len(u.IndexName) + len(u.Key) + len(u.Value) + 32)
	}
	return n
}

// appendPendingWriteTs is the ts-cached variant of appendPendingWrite. It
// refuses the write with ErrTransactionTooLarge once the transaction's
// buffered writes exceed the configured limit.
func (c *Catalog) appendPendingWriteTs(ts *catalogTxnState, pw PendingWrite) error {
	if ts == nil {
		return nil
	}
	// A statement waits for the DDL of the tables it touches before it
	// writes (statementDDLWaitLocked); one that reaches a marked table
	// anyway (a trigger created after its touched set was taken) fails
	// as a conflict, which autocommit statements run again, instead of
	// writing rows built for the definition being changed.
	if c.ddlMarks.n.Load() > 0 && c.ddlMarks.marked(logicalTreeName(pw.TreeName)) {
		return fmt.Errorf("%w: table %s is being altered", txn.ErrConflict, logicalTreeName(pw.TreeName))
	}
	if err := c.lockRowForWrite(ts, &pw); err != nil {
		return err
	}
	size := pendingWriteSize(pw)
	// The limit bounds the writes held in memory: a transaction that
	// spills (catalog_pending_spill.go) keeps them under pendingSpillBytes,
	// so only one that cannot spill reaches it.
	if limit := atomic.LoadInt64(&c.maxPendingWriteBytes); limit > 0 && ts.memPendingBytes()+size > limit {
		return fmt.Errorf("%w (%d bytes; limit %d)", ErrTransactionTooLarge, ts.memPendingBytes()+size, limit)
	}
	if ts.spill != nil && ts.spill.failed != nil {
		return ts.spill.failed
	}
	ts.pendingBytes += size
	if !ts.hasWriteSchemaSeq {
		ts.writeSchemaSeq, ts.hasWriteSchemaSeq = c.schemaSeq.Load(), true
	}
	ts.noteWrittenTree(pw.TreeName)
	ts.appendPending(pw)
	if ts.treeCache == nil {
		ts.treeCache = make(map[string]btree.TreeStore, 4)
	}
	if ts.treeCache[pw.TreeName] == nil {
		ts.treeCache[pw.TreeName] = c.tableTrees[pw.TreeName]
	}
	for _, idx := range pw.IndexUpdates {
		if k := indexCacheKey(idx.IndexName); ts.treeCache[k] == nil {
			ts.treeCache[k] = c.indexTrees[idx.IndexName]
		}
	}
	return c.maybeSpillPending(ts)
}

// keyInPendingWrites reports whether the given table/key already exists in the
// current transaction's pending write buffer. numCols is the table's column
// count: the buffered INSERT calls it without c.mu, so it must not read
// c.tables (a concurrent RENAME TABLE rewrites the map).
func (c *Catalog) keyInPendingWrites(tableName string, key string, numCols int) bool {
	_, live := c.pendingKeyState(tableName, key, numCols)
	return live
}

// pendingKeyState reports whether the current transaction has a buffered
// write of key in tableName's tree, and whether that write is a live row
// (a pending soft-delete frees the key for re-insert).
func (c *Catalog) pendingKeyState(tableName string, key string, numCols int) (exists, live bool) {
	ts := c.getCurrentTxn()
	if ts == nil || ts.pendingLen() == 0 {
		return false, false
	}
	pendingDeleted := func(value []byte) bool {
		vrow, err := decodeVersionedRow(value, numCols)
		return err == nil && vrow.Version.DeletedAt > 0
	}
	if m, ok := ts.getPendingWriteMap()[tableName]; ok {
		pw, exists := m.get(key)
		if !exists {
			return false, false
		}
		return true, !pendingDeleted(pw.Value)
	}
	for _, pw := range ts.pendingFrom(0) {
		if pw.TreeName == tableName && pw.Key == key {
			return true, !pendingDeleted(pw.Value)
		}
	}
	return false, false
}

// indexKeyPendingState reports the net effect of this txn's buffered index
// updates on the given index key: +1 if the last pending op is an insert, -1 if
// it is a delete, 0 if there is no pending op. Walking in append order makes the
// last op win, so a unique-index slot freed by a pending delete can be reused
// while one taken by a pending insert is still rejected (read-your-writes).
func (c *Catalog) indexKeyPendingState(indexName string, key string) int {
	ts := c.getCurrentTxn()
	if ts == nil || ts.pendingLen() == 0 {
		return 0
	}
	return ts.pendingIndexKeyState(indexName, key)
}

// ReplayWALOps replays logical WAL operations (from txn.Manager commit) into
// the primary B-trees.  This is called during database open after the catalog
// has been loaded.  It restores committed data that may not have been flushed
// to pages before a crash.  After replay, all indexes for affected tables are
// rebuilt so that index trees stay consistent with the recovered table data.
func (c *Catalog) ReplayWALOps(ops []storage.WALReplayOp) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	affectedTables := make(map[string]struct{})

	for _, op := range ops {
		switch op.Type {
		case storage.WALInsert, storage.WALUpdate, storage.WALUpdateCommit:
			key, value, err := parseReplayWALKeyValue(op.Data)
			if err != nil {
				return fmt.Errorf("invalid WAL replay data for txn %d type %v: %w", op.TxnID, op.Type, err)
			}

			tableName, rowKey, err := parseReplayWALKey(key)
			if err != nil {
				return fmt.Errorf("invalid WAL replay key for txn %d: %w", op.TxnID, err)
			}
			tree, rowKey, exists := c.replayTree(tableName, rowKey)
			if !exists {
				continue
			}
			if err := tree.Put([]byte(rowKey), value); err != nil {
				return fmt.Errorf("failed to replay WAL %v for %s: %w", op.Type, key, err)
			}
			affectedTables[tableName] = struct{}{}

		case storage.WALDelete:
			key, _, err := parseReplayWALKeyValue(op.Data)
			if err != nil {
				return fmt.Errorf("invalid WAL replay delete data for txn %d: %w", op.TxnID, err)
			}
			tableName, rowKey, err := parseReplayWALKey(key)
			if err != nil {
				return fmt.Errorf("invalid WAL replay delete key for txn %d: %w", op.TxnID, err)
			}
			tree, rowKey, exists := c.replayTree(tableName, rowKey)
			if !exists {
				continue
			}
			if err := tree.Delete([]byte(rowKey)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
				return fmt.Errorf("failed to replay WAL delete for %s: %w", key, err)
			}
			affectedTables[tableName] = struct{}{}
		default:
			return fmt.Errorf("invalid WAL replay record type %v for txn %d", op.Type, op.TxnID)
		}
	}

	for tableName := range affectedTables {
		if err := c.rebuildTableIndexesLocked(tableName); err != nil {
			return fmt.Errorf("failed to rebuild indexes for %s: %w", tableName, err)
		}
		c.raiseAutoIncrementToKeysLocked(tableName)
	}
	return nil
}

// raiseAutoIncrementToKeysLocked moves a table's AUTO_INCREMENT counter
// past its largest integer key. The counter is saved with the catalog, so
// after a crash it lagged the rows the WAL replayed, and the next INSERT
// generated an id already in use (a duplicate key error). Deleted rows
// keep their key as a tombstone, so their ids are not reused either.
func (c *Catalog) raiseAutoIncrementToKeysLocked(tableName string) {
	t := c.tables[tableName]
	if t == nil {
		return
	}
	if len(t.PrimaryKey) > 1 || nonKeyAutoIncrement(t) {
		c.raiseCompositeAutoIncrementLocked(t) // the column's values, not the keys
		return
	}
	// A table without a primary key keys its rows by row ids from the
	// same counter, and so does an omitted INTEGER PRIMARY KEY: after a
	// crash the next INSERT into a keyless table failed with a duplicate
	// key until the counter passed the replayed rows.
	if len(t.PrimaryKey) == 1 {
		col := columnByName(t, t.PrimaryKey[0])
		if col == nil || col.Type != "INTEGER" {
			return
		}
	}
	for _, tree := range c.tableDataTreesLocked(t) {
		pager, ok := tree.(interface {
			KeysPage(from string, n int, desc bool) ([]string, error)
		})
		if !ok {
			continue
		}
		last, err := pager.KeysPage("", 1, true)
		if err != nil || len(last) == 0 {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimLeft(last[0], "0"), 10, 64)
		if err != nil {
			continue
		}
		for {
			cur := atomic.LoadInt64(&t.AutoIncSeq)
			if n <= cur || atomic.CompareAndSwapInt64(&t.AutoIncSeq, cur, n) {
				break
			}
		}
	}
}

// raiseCompositeAutoIncrementLocked moves the AUTO_INCREMENT counter of a
// table whose AUTO_INCREMENT column is part of a composite primary key
// past the column's largest value; its keys hold every key column, so the
// rows are read.
func (c *Catalog) raiseCompositeAutoIncrementLocked(t *TableDef) {
	col := -1
	for i := range t.Columns {
		if t.Columns[i].AutoIncrement {
			col = i
			break
		}
	}
	if col < 0 {
		return
	}
	var top int64
	for _, tree := range c.tableDataTreesLocked(t) {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			continue
		}
		for iter.HasNext() {
			_, data, err := iter.Next()
			if err != nil {
				break
			}
			row, _, err := decodeLiveRow(data, len(t.Columns))
			if err != nil || col >= len(row) {
				continue
			}
			if f, ok := toFloat64(row[col]); ok && int64(f) > top {
				top = int64(f)
			}
		}
		iter.Close()
	}
	for {
		cur := atomic.LoadInt64(&t.AutoIncSeq)
		if top <= cur || atomic.CompareAndSwapInt64(&t.AutoIncSeq, cur, top) {
			break
		}
	}
}

func parseReplayWALKeyValue(data []byte) (string, []byte, error) {
	if len(data) < 4 {
		return "", nil, fmt.Errorf("record too short: %d bytes", len(data))
	}
	keyLen := binary.LittleEndian.Uint32(data[0:4])
	keyEnd := uint64(4) + uint64(keyLen)
	if keyEnd > uint64(len(data)) {
		return "", nil, fmt.Errorf("key length %d exceeds record size %d", keyLen, len(data))
	}
	keyEndInt := int(keyEnd) // #nosec G115 -- keyEnd is bounds-checked (<= len(data)) above
	return string(data[4:keyEndInt]), data[keyEndInt:], nil
}

const maxCatalogLogicalWALDataBytes = storage.WALMaxRecordDataSize

// appendDirectWAL logs the WAL record of a write applied to its tree
// before COMMIT; CommitTransaction then writes a commit record for ts.txnID.
func (c *Catalog) appendDirectWAL(ts *catalogTxnState, record *storage.WALRecord) error {
	if err := c.wal.Append(record); err != nil {
		return err
	}
	if ts != nil {
		ts.directWAL = true
	}
	return nil
}

func encodeLogicalWALData(treeName string, key []byte, value []byte) ([]byte, error) {
	if treeName == "" {
		return nil, fmt.Errorf("WAL tree name cannot be empty")
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("WAL row key cannot be empty")
	}
	keyLen := len(treeName) + 1 + len(key)
	if keyLen > maxCatalogLogicalWALDataBytes-4 {
		return nil, fmt.Errorf("WAL record data size exceeds maximum (%d bytes): key length %d",
			maxCatalogLogicalWALDataBytes, keyLen)
	}
	if len(value) > maxCatalogLogicalWALDataBytes-4-keyLen {
		return nil, fmt.Errorf("WAL record data size exceeds maximum (%d bytes): key length %d, value length %d",
			maxCatalogLogicalWALDataBytes, keyLen, len(value))
	}
	data := make([]byte, 4+keyLen+len(value))
	binary.LittleEndian.PutUint32(data[:4], uint32(keyLen)) // #nosec G115 - keyLen range checked above.
	copy(data[4:], treeName)
	data[4+len(treeName)] = ':'
	copy(data[4+len(treeName)+1:], key)
	copy(data[4+keyLen:], value)
	return data, nil
}

// replayTree returns the tree a WAL record of tableName applies to. Rows
// of a partitioned table live in its partition trees ("table:partition"),
// whose records read "table:partition:rowKey"; parseReplayWALKey splits at
// the first colon, so replay put them into the table's main tree, which
// partitioned tables do not use, and every committed write to a
// partitioned table was lost in a crash. Partition names hold no colon.
// indexCacheKey is an index tree's key in catalogTxnState.treeCache, which
// also holds table trees by their names: an index named like a table (an
// unnamed UNIQUE on column zz of table zz, CREATE INDEX t2 ON t2 (...))
// shared the table's entry, so COMMIT wrote its index entries into the
// table tree and every later read of the table failed to decode a row.
func indexCacheKey(name string) string {
	return "\x00index:" + name
}

func (c *Catalog) replayTree(tableName, rowKey string) (btree.TreeStore, string, bool) {
	if t := c.tables[tableName]; t != nil && t.Partition != nil {
		if i := strings.IndexByte(rowKey, ':'); i > 0 {
			if tree, ok := c.tableTrees[tableName+":"+rowKey[:i]]; ok {
				return tree, rowKey[i+1:], true
			}
		}
	}
	tree, ok := c.tableTrees[tableName]
	return tree, rowKey, ok
}

func parseReplayWALKey(key string) (string, string, error) {
	// Manager format: "tableName:rowKey".
	parts := strings.SplitN(key, ":", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("missing table prefix")
	}
	if parts[0] == "" {
		return "", "", fmt.Errorf("empty table name")
	}
	if parts[1] == "" {
		return "", "", fmt.Errorf("empty row key")
	}
	return parts[0], parts[1], nil
}

// schemaChangedSince reports whether an index was created on a table ts
// wrote after its first buffered write: its index updates miss that index.
// Callers hold forUpdateMu (shared), which CreateIndex holds exclusively.
func (c *Catalog) schemaChangedSince(ts *catalogTxnState) bool {
	if !ts.hasWriteSchemaSeq || c.schemaSeq.Load() <= ts.writeSchemaSeq {
		return false
	}
	for _, pw := range ts.pendingFrom(0) {
		if v, ok := c.schemaChangedAt.Load(strings.ToLower(logicalTreeName(pw.TreeName))); ok && v.(uint64) > ts.writeSchemaSeq {
			return true
		}
	}
	return false
}

// noteWrittenTree adds tree to ts.writtenTrees (copy on write).
func (ts *catalogTxnState) noteWrittenTree(tree string) {
	cur := ts.writtenTrees.Load()
	if cur != nil {
		for _, t := range *cur {
			if t == tree {
				return
			}
		}
	}
	var next []string
	if cur != nil {
		next = append(next, *cur...)
	}
	next = append(next, tree)
	ts.writtenTrees.Store(&next)
}

// stmtLockKey marks a context whose statement holds forUpdateMu shared
// (holdStatementLock), so nested public DML (REPLACE's buffered DELETE and
// INSERT) does not read-lock it again: a recursive read lock deadlocks as
// soon as a writer (DDL, SELECT ... FOR UPDATE) waits.
type stmtLockKey struct{}

// holdStatementLock read-locks forUpdateMu for a DML statement unless ctx
// says an enclosing statement holds it, and returns the context to pass on
// and the release function.
func (c *Catalog) holdStatementLock(ctx context.Context) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Value(stmtLockKey{}) != nil {
		return ctx, func() {}
	}
	// The DDL marks of the tables the statement touches are checked under
	// its catalog lock (statementDDLWaitLocked).
	c.forUpdateMu.RLock()
	unlock := c.forUpdateMu.RUnlock
	if c.isBufferedMode() {
		return context.WithValue(ctx, stmtLockKey{}, true), unlock
	}
	// Not buffered: the statement writes straight to the trees, possibly to
	// several tables (cascades, triggers), so readers see it whole through
	// the "" guard (catalog_apply_guard.go).
	endApply := c.beginApply([]string{""})
	return context.WithValue(ctx, stmtLockKey{}, true), func() {
		endApply()
		unlock()
	}
}

// noteSchemaChange records a change of table's schema that buffered writes
// depend on (see schemaSeq). Callers hold
// forUpdateMu exclusively.
func (c *Catalog) noteSchemaChange(table string) {
	seq := c.noteTableDefinition(table)
	c.schemaChangedAt.Store(strings.ToLower(table), seq)
	// Made inside a transaction, the change covers that transaction's own
	// pending writes (CREATE INDEX indexes them, ALTER TABLE rewrites them
	// with the table): its COMMIT is not stale.
	if ts := c.getCurrentTxn(); ts != nil && ts.hasWriteSchemaSeq {
		ts.writeSchemaSeq = seq
	}
}

// readConflictError is the COMMIT failure for a row this transaction read
// (a read-modify-write or a locking read) that another transaction changed
// since; it names the table, which the bare ErrConflict did not.
func readConflictError(treeName string) error {
	return fmt.Errorf("%w: a row of %s this transaction read was changed by another transaction", txn.ErrConflict, logicalTreeName(treeName))
}
