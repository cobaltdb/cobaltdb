package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/advisor"
	"github.com/cobaltdb/cobaltdb/pkg/audit"
	"github.com/cobaltdb/cobaltdb/pkg/backup"
	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/metrics"
	"github.com/cobaltdb/cobaltdb/pkg/optimizer"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/replication"
	"github.com/cobaltdb/cobaltdb/pkg/scheduler"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
	"github.com/cobaltdb/cobaltdb/pkg/util"
)

// toUpperFast delegates to util.ToUpperFast.
// Deprecated: use util.ToUpperFast directly.
func toUpperFast(s string) string { return util.ToUpperFast(s) }

var (
	ErrDatabaseClosed = errors.New("database is closed")
	ErrInvalidPath    = errors.New("invalid database path")
	// ErrHotBackupInProgress is returned for schema DDL that waited
	// hotBackupDDLWait for a hot backup to finish copying the database file:
	// persisting the schema would write pages into the file mid-copy and
	// leave an unrestorable backup, so DDL waits for the copy to end.
	ErrHotBackupInProgress = errors.New("schema changes are not allowed while a hot backup is in progress")
	// ErrIsolationNotSupported is returned when a transaction requests an
	// isolation level the engine cannot provide. Serializable used to be
	// accepted while behaving like read committed, so applications relying
	// on it were silently exposed to anomalies.
	ErrIsolationNotSupported = errors.New("isolation level not supported: the engine provides read committed with lost-update prevention")
)

// PanicRecovery records the most recent panic recovered from a public query API.
type PanicRecovery struct {
	Operation string
	Value     string
	Stack     string
	At        time.Time
}

// DB represents a CobaltDB database instance
type DB struct {
	persisted persistedVariables // SET PERSIST names, for RESET PERSIST (server_admin.go)
	// xa holds the prepared XA branches (xa.go).
	xa xaPrepared
	// schemaChanges counts the schema DDL (and ROLLBACK) statements run, a
	// part of SchemaVersion.
	schemaChanges atomic.Uint64
	systemTZ      *time.Location  // the zone of time_zone SYSTEM (time_zone.go)
	events        *eventScheduler // runs CREATE EVENT bodies (events.go)
	path          string
	backend       storage.Backend
	pool          *storage.BufferPool
	wal           *storage.WAL
	catalog       *catalog.Catalog
	txnMgr        *txn.Manager
	rootTree      *btree.BTree
	registry      *btree.BTree // paged-tree registry (btree/registry.go), nil without one
	metaFreeList  uint32       // meta page's FreeListID at open
	// checkpointFail is the run of failed checkpoints since the last one
	// that succeeded (nil: none), for CheckpointWarning.
	checkpointFail atomic.Pointer[checkpointFailure]
	// deadTuplesCounted closes when the background tombstone count of an
	// open finishes (nil: none runs).
	deadTuplesCounted chan struct{}
	mu                sync.RWMutex
	closed            atomic.Bool
	options           *Options
	// Security components
	auditLogger *audit.Logger     // Audit logger
	rlsManager  *security.Manager // Row-level security manager
	// Prepared statement cache for performance (LRU via doubly-linked list)
	stmtCache map[string]*cachedStmt
	stmtMu    sync.RWMutex
	stmtLRU   *stmtLRUList  // O(1) eviction
	nextTxnID atomic.Uint64 // implicit transactions' IDs, from implicitTxnIDBase
	// backupMu serializes hot backup against concurrent checkpoints. Acquiring
	// backupMu in BeginHotBackup blocks both DB.Checkpoint and WAL auto-checkpoint.
	backupMu sync.Mutex
	// hotBackupActive records that BeginHotBackup holds backupMu, so
	// EndHotBackup only releases when a backup is in progress. Written under
	// db.mu; atomic so execute() can refuse schema DDL without taking db.mu.
	hotBackupActive atomic.Bool

	// databaseNames holds the (lowercased) names clients selected or
	// created for the one database (NoteDatabaseName); DROP DATABASE
	// accepts only these.
	databaseNames sync.Map
	// Metrics collector
	metrics *metrics.Collector
	// Connection management
	connLimit    int64        // Maximum concurrent connections (0 = unlimited)
	connCount    atomic.Int64 // Current acquired connections (atomic semaphore)
	connWaitMu   sync.Mutex
	connWaiters  []chan struct{} // Blocked waiters when at limit
	activeConns  atomic.Int64    // Active connection count
	shutdownCh   chan struct{}   // Shutdown signal
	shutdownOnce sync.Once
	lastPanic    atomic.Value // stores PanicRecovery

	// Query Optimizer
	optimizer *optimizer.Optimizer

	// Replication Manager
	replicationMgr *replication.Manager
	// replRowMode: a master with a WAL ships what DML committed (row-based
	// replication, catalog_replication_rows.go) instead of statement text.
	replRowMode bool

	// Master-side replication capture state.
	// replCaptureMu serializes replication snapshot creation (write lock)
	// against the commit+capture window of write statements (read lock) so a
	// snapshot's LSN label exactly matches its contents. Lock ordering:
	// db.mu -> replCaptureMu -> flushMu.
	replCaptureMu sync.RWMutex
	// replMu guards the per-transaction pending statement buffers used for
	// explicit transactions (statements are replicated on COMMIT, discarded
	// on ROLLBACK). Buffers are keyed by transaction ID: a single shared
	// buffer let one transaction's BEGIN/ROLLBACK erase another concurrent
	// transaction's pending statements, so a committed write never reached
	// the replicas.
	// replTxns buffers replication statements per explicit transaction.
	replMu       sync.Mutex
	replTxns     map[uint64]*replTxnBuffer
	txnSchemaDDL sync.Map // txnID (uint64) -> true when explicit txn ran schema DDL; persisted on COMMIT only
	// replOrderMu makes "commit, then append to the replication log" atomic
	// across writers while a replication master is running, so log order is
	// commit order. Without it, writer A could commit, writer B commit and
	// append, then A append — replicas applied the writes in the opposite
	// order and diverged. Taken before replCaptureMu/flushMu, released
	// before any sync-mode ACK wait.
	replOrderMu sync.Mutex
	// replChunks holds the chunks of a large replicated transaction until
	// its last one arrives (a slave; applyReplicatedRows).
	replChunks replChunkBuffer

	// namedLocks holds the MySQL named locks (GET_LOCK) of all sessions.
	namedLocks namedLocks
	// tableLocks holds LOCK TABLES / FLUSH TABLES WITH READ LOCK locks.
	tableLocks *tableLockManager

	// autocommitRetryMu lets a re-run of a conflicting autocommit write
	// (executeAutocommitWithRetry) run without new autocommit writes.
	autocommitRetryMu sync.RWMutex

	// Backup Manager
	backupMgr *backup.Manager

	// Slow Query Log
	slowQueryLog           *metrics.SlowQueryLog
	unregisterSlowQueryLog func()
	unregisterStorageStats func()
	unregisterQueryMetrics func()

	// Query Plan Cache - caches parsed query statements
	planCache *QueryPlanCache

	// flushMu coordinates page-flush operations. Explicit transaction commits
	// acquire an RLock so they can flush B-tree pages concurrently; checkpoint,
	// close, and backup paths acquire a Lock so that BufferPool.FlushAll never
	// runs concurrently with a btree flush.
	flushMu sync.RWMutex

	// JobScheduler manages periodic maintenance tasks (vacuum, analyze, etc.)
	scheduler *scheduler.Scheduler

	// IndexAdvisor analyzes queries and recommends missing indexes
	indexAdvisor         *advisor.IndexAdvisor
	indexAdvisorDisabled atomic.Bool
	status               *serverStatus     // SHOW STATUS counters (status.go)
	digests              *statementDigests // performance_schema digest tables (statement_digests.go)
}

// LastPanicRecovery returns the latest panic recovered from Exec or Query.
func (db *DB) LastPanicRecovery() *PanicRecovery {
	if db == nil {
		return nil
	}
	info, ok := db.lastPanic.Load().(PanicRecovery)
	if !ok {
		return nil
	}
	return &info
}

func (db *DB) recordRecoveredPanic(operation string, recovered interface{}, stack []byte) {
	info := PanicRecovery{
		Operation: operation,
		Value:     fmt.Sprint(recovered),
		Stack:     string(stack),
		At:        time.Now(),
	}
	db.lastPanic.Store(info)
	if db.options != nil && db.options.CoreStorage.Logger != nil {
		db.options.CoreStorage.Logger.Errorf("PANIC in %s: %v\n%s", operation, recovered, stack)
	}
}

// cachedStmt represents a cached prepared statement with metadata
type cachedStmt struct {
	stmt     query.Statement
	lastUsed int64 // Unix timestamp for LRU
	useCount uint64
	sql      string        // key for reverse lookup
	elem     *stmtLRUEntry // pointer to LRU list element
}

// stmtLRUEntry is a node in the doubly-linked LRU list
type stmtLRUEntry struct {
	sql  string
	prev *stmtLRUEntry
	next *stmtLRUEntry
}

// stmtLRUList is a simple doubly-linked list for O(1) LRU eviction
type stmtLRUList struct {
	head *stmtLRUEntry // most recently used
	tail *stmtLRUEntry // least recently used
}

// BoolPtr returns a pointer to the given bool value. Useful for Options
// literals where *bool fields need an explicit value.
// DefaultOptions returns the default database options

// RegisterFDW registers a foreign data wrapper factory with the database.

// getPreparedStatement returns a cached prepared statement or parses and caches it

// evictLRUEntry removes the least recently used entry from the cache
// Must be called with stmtMu.Lock() held

// acquireConnection acquires a connection slot with timeout.
// The fast path uses atomics to avoid channel/select overhead.
// releaseHandedOffSlot returns a connection slot that releaseConnection handed
// to a waiter which then abandoned it (timeout). It passes the slot to the next
// waiter, or decrements connCount if none. It must NOT touch activeConns: the
// releasing side already decremented it and this waiter never incremented it.
// releaseConnection releases a connection slot, waking a waiter if any.
// runStatement does the common setup for Exec and Query: panic recovery,
// query timeout, connection acquire, db closed check, and statement parsing.
// It returns the execution context, parsed statement, and a release-connection
// func; if err is non-nil the caller should return immediately.
// Exec executes a SQL statement without returning rows

// Query executes a SQL query and returns rows

// QueryRow executes a SQL query and returns a single row

// Tables returns a list of all table names in the database

// Begin starts a new transaction

// BeginWith starts a new transaction with options

// AbortConnTransaction rolls back any transaction left open on the CALLING
// goroutine — e.g. when a server connection drops mid-transaction (after a wire
// BEGIN with no COMMIT/ROLLBACK). It is a no-op if no transaction is active.
// Transaction state is goroutine-local, so this must run on the connection's
// own handler goroutine. Without it, the abandoned transaction kept its locks
// (blocking the single writer) and pinned MVCC version pruning.
// LogAuthEvent records a login attempt in the audit log, if one is
// configured. method names the protocol mechanism (e.g. "password").
func (db *DB) LogAuthEvent(user, source, method string, success bool, err error) {
	if db == nil || db.auditLogger == nil {
		return
	}
	action := "LOGIN"
	if method != "" {
		action += " " + method
	}
	if !success {
		action += " FAILED"
	}
	db.auditLogger.LogAuth(user, action, success, source, err)
}

// LogAdminEvent records an administrative or user-management event (e.g.
// CREATE USER, DROP USER, ALTER USER, GRANT, REVOKE) in the audit log.
func (db *DB) LogAdminEvent(user, action, clientIP string, err error) {
	if db == nil || db.auditLogger == nil {
		return
	}
	opts := []audit.LogOption{}
	if clientIP != "" {
		opts = append(opts, audit.WithClientIP(clientIP))
	}
	if err != nil {
		opts = append(opts, audit.WithError(err))
	}
	db.auditLogger.Log(audit.EventAdmin, user, action, opts...)
}

type auditClientIPKey struct{}

// WithAuditClientIP attaches the client IP address to ctx for audit logging.
func WithAuditClientIP(ctx context.Context, ip string) context.Context {
	if ip == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, auditClientIPKey{}, ip)
}

func auditClientIP(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	ip, _ := ctx.Value(auditClientIPKey{}).(string)
	return ip
}

func (db *DB) auditQuery(ctx context.Context, fallbackOp, sqlText string, duration time.Duration, rowsAffected int64, err error) {
	if db.auditLogger == nil {
		return
	}
	q := sqlText
	if q == "" {
		q = fallbackOp
	}
	opts := []audit.LogOption{
		audit.WithQuery(q),
		audit.WithDuration(duration),
		audit.WithRowsAffected(rowsAffected),
	}
	if ip := auditClientIP(ctx); ip != "" {
		opts = append(opts, audit.WithClientIP(ip))
	}
	if err != nil {
		opts = append(opts, audit.WithError(err))
	}
	db.auditLogger.Log(audit.EventQuery, auditUser(ctx), "EXECUTE", opts...)
}

// auditUser extracts the username from context for audit logging.

func auditUser(ctx context.Context) string {
	if ctx == nil {
		return "db_user"
	}
	if user, ok := ctx.Value(security.RLSUserKey).(string); ok && user != "" {
		return user
	}
	if user, ok := ctx.Value("cobaltdb_user").(string); ok && user != "" {
		return user
	}
	return "db_user"
}

// dispatchDDL executes a DDL handler, then logs audit and replicates on success.
// isSchemaDDL reports whether a statement changes the catalog schema and so
// should trigger a schema flush to disk for crash durability.
func isSchemaDDL(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.CreateTableStmt, *query.CreateForeignTableStmt, *query.DropTableStmt,
		*query.CreateIndexStmt, *query.DropIndexStmt, *query.AlterTableStmt,
		*query.CreateViewStmt, *query.DropViewStmt,
		// Every other object the catalog stores: without this a trigger,
		// procedure, materialized view (and its refreshed rows), policy or
		// full-text/vector index created since the last checkpoint was gone
		// after a crash.
		*query.CreateTriggerStmt, *query.DropTriggerStmt,
		*query.CreateProcedureStmt, *query.DropProcedureStmt, *query.AlterRoutineStmt,
		*query.CreateEventStmt, *query.AlterEventStmt, *query.DropEventStmt,
		*query.CreateMaterializedViewStmt, *query.DropMaterializedViewStmt, *query.RefreshMaterializedViewStmt,
		*query.CreatePolicyStmt, *query.DropPolicyStmt,
		*query.CreateFTSIndexStmt, *query.CreateVectorIndexStmt,
		*query.CreateCollectionStmt, *query.DropCollectionStmt,
		// The name CREATE DATABASE records (catalog_schema_names.go) and
		// the default collation it or ALTER DATABASE sets.
		*query.CreateDatabaseStmt, *query.AlterDatabaseStmt,
		// REINDEX rewrites index trees outside the WAL; persisting flushes
		// them and ends the journal epoch on that image.
		*query.ReindexStmt:
		return true
	}
	return false
}

// SchemaVersion changes whenever the schema may have: on every DDL the
// catalog applies (including temporary tables) and every schema DDL or
// ROLLBACK statement the engine runs. Caches of statement metadata (the
// MySQL server's prepare cache) are valid while it is unchanged.
func (db *DB) SchemaVersion() uint64 {
	return db.catalog.SchemaVersion() + db.schemaChanges.Load()
}

// persistSchema writes the catalog schema to the root B+Tree and flushes it to
// disk. Without this, schema created before the first checkpoint (clean Close or
// the background flusher) is lost on an unclean shutdown, leaving the database
// unopenable and its WAL data un-replayable. It is best-effort: a flush error is
// returned to the caller but does not roll back the already-committed DDL.
//
// DDL is not logged in the WAL, so the schema must also survive a rollback of
// the storage journal: every tree is flushed under flushMu (no commit window
// can be mid-flush) and the journal epoch ends on that consistent image.
func (db *DB) persistSchema() error { return db.persistSchemaAt(0) }

// replAppliedKey marks the context of a statement a slave applies from its
// master, holding the entry's replication position, which persistSchemaAt
// saves with the schema.
type replAppliedKey struct{}

// persistSchemaAt is persistSchema saving pos (when not 0) as the catalog's
// replication position in the same image: a slave applying a replicated
// DDL then knows after a restart that every entry up to it is applied.
func (db *DB) persistSchemaAt(pos uint64) error {
	if db.path == ":memory:" || db.catalog == nil || db.pool == nil {
		return nil
	}
	// A hot backup holds backupMu while it copies the file with flushing
	// suspended: wait for it rather than fail. A DDL that began before the
	// backup did ran, committed and then failed here ("page flushing is
	// suspended"), leaving the change live but its catalog unwritten, so a
	// crash before the next checkpoint replayed WAL records the DDL had
	// rewritten against the old schema.
	db.backupMu.Lock()
	defer db.backupMu.Unlock()
	db.preflushForSchema()
	db.flushMu.Lock()
	defer db.flushMu.Unlock()
	if pos != 0 {
		if err := db.catalog.SetReplicationPosition(pos); err != nil {
			return err
		}
	}
	if err := db.catalog.Save(); err != nil {
		return err
	}
	if err := db.catalog.FlushTableAndIndexTrees(); err != nil {
		return err
	}
	// The flushed image is complete, so the WAL is truncated as in a
	// checkpoint: replaying a record written before the DDL over rows the
	// DDL rewrote (ALTER TABLE ... DROP COLUMN) stored it in the old
	// column layout, and after a crash the row read back wrong.
	if db.wal != nil {
		return db.wal.Checkpoint(db.pool)
	}
	return storage.FlushConsistentImage(db.pool)
}

// preflushForSchema writes the trees and dirty pages before persistSchema
// takes flushMu, as the fuzzy checkpoint does while commits go on, so
// that only what changes meanwhile is written with every commit held
// back: after a DDL rewrote a large table, flushing its pages under
// flushMu stalled every write for hundreds of milliseconds. The journal
// epoch is not ended here (the image is not consistent yet: the schema
// is not saved), so a crash still rolls these writes back. Failures are
// left to the flush under flushMu, which reports them.
func (db *DB) preflushForSchema() {
	if db.catalog.FlushTableAndIndexTrees() != nil {
		return
	}
	// Without the page-write gate: pages written between images need
	// none (the background flusher writes them so), as the journal rolls
	// them back.
	_ = db.pool.FlushDirty()
}

// schemaChangeKey marks a context whose statement runs nested inside another
// (a procedure body). The outer statement may hold flushMu.RLock, so nested
// DDL records the change here and the outermost execute persists it.
type schemaChangeKey struct{}

func (db *DB) dispatchDDL(ctx context.Context, action, table string, handler func() (Result, error), opts ...audit.LogOption) (Result, error) {
	_ = table // retained for call-site clarity; replication now ships SQL text via execute()
	result, err := handler()
	if db.auditLogger != nil {
		if ip := auditClientIP(ctx); ip != "" {
			opts = append(opts, audit.WithClientIP(ip))
		}
		if err != nil {
			opts = append(opts, audit.WithError(err))
		}
		db.auditLogger.Log(audit.EventDDL, auditUser(ctx), action, opts...)
	}
	return result, err
}

// execute executes a statement. sqlText is the original SQL of stmt and is
// used for statement-based replication; internal recursive executions (e.g.
// statements inside a stored procedure body) pass "" so only the outermost
// statement is replicated.

// replCapturePanicHook, when non-nil, is invoked at the start of the
// replication capture defer in execute. It exists solely to let tests inject a
// panic inside the capture window so the panic-safety of the capture lock
// release can be verified. Production builds never set this; tests opt in
// explicitly.
var replCapturePanicHook func()

// commitWindowPanicHook, when non-nil, is invoked inside the SQL COMMIT window
// (after flushMu and replCaptureMu are read-locked, before CommitTransaction).
// It exists solely to let tests inject a panic there so the panic-safety of
// the window's lock releases can be verified. Production builds never set
// this; tests opt in explicitly.
var commitWindowPanicHook func()

// implicitTxnIDBase is the first ID of implicit transactions, above any ID
// the transaction manager gives a Tx.
const implicitTxnIDBase = 1 << 62

// ErrReadOnlyDatabase is returned when a write or DDL statement is attempted on
// a database opened with CoreStorage.ReadOnly enabled.
var ErrReadOnlyDatabase = errors.New("database is opened in read-only mode")

// rollbackExplicitTransaction also clears the engine state for automatic
// rollbacks. The catalog unregisters the transaction even on a WAL error.
func (db *DB) rollbackExplicitTransaction() error {
	txnID := db.catalog.CurrentTransactionID()
	db.txnSchemaDDL.Delete(txnID)
	db.replTxnDiscard(txnID)
	return db.catalog.RollbackTransaction()
}

func (db *DB) execute(ctx context.Context, sqlText string, stmt query.Statement, args []interface{}) (Result, error) {
	defer db.enterTreeReader().leave() // dropped trees keep their pages meanwhile (tree_readers.go)
	if db.wal != nil || !rowLockingStatement(stmt) || takesRowLocks(ctx) || db.catalog.IsTransactionActive() {
		return db.executeStatement(ctx, sqlText, stmt, args)
	}
	// An autocommit write without a WAL writes the trees directly and
	// takes no row locks: while a transaction holds row locks it runs as
	// an implicit transaction that does, so it waits for them as InnoDB's
	// does (catalog_direct_write_locks.go). A direct write that started
	// as a transaction took its first lock refuses and runs so too.
	if db.catalog.DirectWritesBlocked() {
		return db.executeAutocommitWithRetry(ctx, sqlText, stmt, args)
	}
	result, err := db.executeStatement(ctx, sqlText, stmt, args)
	if errors.Is(err, catalog.ErrDirectWriteLocked) {
		catalog.ResetWarnings()
		return db.executeAutocommitWithRetry(ctx, sqlText, stmt, args)
	}
	return result, err
}

// executeStatement is execute once the path of an autocommit write
// without a WAL is chosen.
func (db *DB) executeStatement(ctx context.Context, sqlText string, stmt query.Statement, args []interface{}) (result Result, err error) {
	defer db.failOnStorageFault(db.pool.FaultCount(), &err)
	args = numericStringParams(stmt, args) // '5' in ? + 1 is a BIGINT (numeric_string_params.go)
	if db.options.CoreStorage.ReadOnly && !readOnlyTxnAllows(stmt) && !db.writesTemporaryOnly(stmt) {
		return Result{}, fmt.Errorf("%w: %T", ErrReadOnlyDatabase, stmt)
	}
	if mt, ok := db.catalog.ManagerTransaction().(*txn.Transaction); ok && mt != nil && mt.ReadOnly && !readOnlyTxnAllows(stmt) && !db.temporaryDMLOnly(stmt) {
		// A transaction started READ ONLY (SQL or Tx) refuses writes and DDL
		// as MySQL does (1792); over SQL the flag was ignored.
		return Result{}, fmt.Errorf("%w: %T", txn.ErrReadOnlyTxn, stmt)
	}
	explicitTxn := db.catalog.IsTransactionActive() // before the implicit transaction of an autocommit statement begins
	if info := db.recordsInfoFor(stmt); info != nil {
		// MySQL's "Records: n ..." info of DDL (records_info.go).
		defer func() {
			if err == nil {
				info.finish(ctx, db, stmt, &result)
			}
		}()
	}
	if sess := sessionFrom(ctx); sess != nil && !readOnlyTxnAllows(stmt) && !explicitTxn && sess.readOnlyNow() && !db.temporaryDMLOnly(stmt) {
		// An autocommit statement of a read-only session (SET SESSION
		// TRANSACTION READ ONLY, transaction_read_only = 1, or SET
		// TRANSACTION READ ONLY before the next transaction).
		return Result{}, fmt.Errorf("%w: %T", txn.ErrReadOnlyTxn, stmt)
	}
	if sess := sessionFrom(ctx); sess != nil && db.isReplica() && !readOnlyTxnAllows(stmt) && !db.writesTemporaryOnly(stmt) {
		// A replica's sessions do not write (MySQL's read_only): the
		// master's writes arrive through replication, without a session.
		return Result{}, errReadOnlyReplica
	}
	start := time.Now()
	defer func() { err = db.nameMissingObject(stmt, err) }()
	defer db.bindStatementClock(ctx)() // NOW() in the session's zone (time_zone.go)
	strictMode := true
	if sess := sessionFrom(ctx); sess != nil {
		strictMode = sess.strictWrites()
	}
	defer catalog.BindStrictDivision(strictMode && strictDivisionStatement(stmt))()
	if lenient, nullsToDefault := lenientStatement(stmt, strictMode); lenient {
		// A non-strict session keeps dates with a zero month or day
		// ('2012-00-00'), as MySQL does; IGNORE in a strict one does not.
		defer catalog.BindLenientWritesMode(nullsToDefault, !strictMode)()
	}
	if sess := sessionFrom(ctx); sess != nil && sess.updateSetIsSequential() {
		defer catalog.BindSequentialUpdateSet()()
		// d = 'abc' in a data change: 1292 when strict, else 1525
		// (catalog_temporal_constant_compare.go).
		if err := db.catalog.CheckDataChangeTemporalConstants(stmt, strictMode); err != nil {
			return Result{}, err
		}
		if err := db.catalog.CheckDataChangeCollationMix(stmt); err != nil {
			return Result{}, err
		}
	}
	if sess := sessionFrom(ctx); sess != nil {
		if !sess.ForeignKeyChecks() {
			defer db.catalog.DisableForeignKeyChecks()()
		}
		if sess.keepsZeroAutoIncrement() {
			defer db.catalog.KeepZeroAutoIncrement()()
		}
		defer db.catalog.BindSchemaView(sess.Database(), sess.tableVisibility(), sess.processRows(), sess.connectAttrRows(), sess.accountConnectAttrRows())()
	}

	// Flush the catalog schema to disk after a successful DDL so it survives an
	// unclean shutdown before the first checkpoint. Registered before the
	// autocommit defer below so it runs *after* the commit (defers are LIFO).
	if isSchemaDDL(stmt) {
		if err := db.waitForHotBackup(ctx); err != nil {
			return Result{}, err
		}
	}
	if _, rollback := stmt.(*query.RollbackStmt); rollback || isSchemaDDL(stmt) {
		// Whatever the outcome (a ROLLBACK may undo DDL): SchemaVersion
		// readers (the MySQL prepare cache) must look again.
		defer db.schemaChanges.Add(1)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if db.adoptsPrefixKeys(stmt) {
		// Moving legacy unique prefix indexes to prefix keys publishes its
		// own image under every storage lock (prefix_adoption.go), so it
		// runs on its own, never in a transaction or a stored program.
		if _, nested := ctx.Value(schemaChangeKey{}).(*bool); nested || explicitTxn {
			return Result{}, errAdoptionInTransaction
		}
		return db.reindexAdoptingPrefixKeys(ctx, stmt.(*query.ReindexStmt))
	}
	if changed, nested := ctx.Value(schemaChangeKey{}).(*bool); nested {
		if isSchemaDDL(stmt) {
			defer func() {
				if err == nil {
					*changed = true
				}
			}()
		}
	} else {
		changed := new(bool)
		ctx = context.WithValue(ctx, schemaChangeKey{}, changed)
		defer func() {
			// A temporary table's DDL persists nothing: its definition
			// is never saved and a crash rolls its pages back with the
			// journal, so it does not flush the whole pool and truncate
			// the WAL (about 75 ms a statement on a 20 ms-fsync disk).
			if err == nil && (*changed || (isSchemaDDL(stmt) && !onTemporaryTable(stmt))) {
				if explicitTxn {
					if tid := db.catalog.CurrentTransactionID(); tid != 0 {
						db.txnSchemaDDL.Store(tid, true)
					}
					return
				}
				pos, _ := ctx.Value(replAppliedKey{}).(uint64)
				if ferr := db.persistSchemaAt(pos); ferr != nil {
					err = fmt.Errorf("persist schema: %w", ferr)
				}
			}
		}()
	}

	// Check for context cancellation
	if ctx != nil {
		select {
		case <-ctx.Done():
			return Result{}, fmt.Errorf("context cancelled: %w", ctx.Err())
		default:
		}
	}

	// Writes wait for other sessions' table locks (table_locks.go); the
	// gate stays held through the autocommit COMMIT registered below.
	if db.tableLocks != nil {
		var exitWrite func()
		if ctx, exitWrite, err = db.enterTableWrite(ctx, stmt); err != nil {
			return Result{}, err
		}
		defer exitWrite()
	}

	// Handle autocommit mode for write operations when WAL is enabled
	// Skip autocommit for transaction control statements (BEGIN/COMMIT/ROLLBACK)
	isTransactionControl := false
	switch stmt.(type) {
	case *query.BeginStmt, *query.CommitStmt, *query.RollbackStmt,
		*query.SavepointStmt, *query.ReleaseSavepointStmt, *query.XAStmt:
		isTransactionControl = true
	}
	// Without a WAL autocommit writes apply directly, unless they take row
	// locks (execute).
	autocommit := (db.wal != nil || takesRowLocks(ctx)) && !db.catalog.IsTransactionActive() && !isTransactionControl
	if _, alter := stmt.(*query.AlterTableStmt); alter && db.wal == nil && !db.catalog.IsTransactionActive() {
		// ALTER TABLE runs several steps (each action; CHANGE is a rename
		// and a modify): a failing one must undo the others, as MySQL's
		// atomic DDL does, so it runs in an implicit transaction without a
		// WAL too. A failed CHANGE renamed the column all the same.
		autocommit = true
	}
	if ins, ok := stmt.(*query.InsertStmt); ok && ins.ConflictAction == query.ConflictReplace && db.wal == nil && !db.catalog.IsTransactionActive() &&
		(len(db.catalog.GetTriggersForTable(ins.Table, "DELETE")) > 0 || len(db.catalog.GetTriggersForTable(ins.Table, "INSERT")) > 0) {
		// The direct REPLACE path evicts conflicting rows without their
		// DELETE triggers and finds them before BEFORE INSERT triggers
		// change the row; in a transaction REPLACE is a DELETE + INSERT
		// per row (catalog_replace.go), as MySQL runs it with triggers.
		autocommit = true
	}

	// Statement-based replication capture. Registered BEFORE the autocommit
	// defer below (defers are LIFO) so it runs AFTER the implicit commit and
	// only ships statements that actually committed. The capture read-lock is
	// held across execution+commit+capture so a concurrent replication
	// snapshot cannot be labeled with an LSN that excludes a write already in
	// its data (which would make the slave double-apply that write).
	// commitDurable: the implicit commit's durability wait, run by the
	// capture defer after replOrderMu is released (deferDurable).
	var commitDurable func() error
	deferDurable := false
	if sqlText != "" && (isReplicatedWriteStmt(stmt) || (db.replRowMode && isRowReplicatedStmt(stmt))) && db.replicationMasterManager() != nil {
		inExplicitTxn := !autocommit && db.catalog.IsTransactionActive()
		deferDurable = autocommit
		if db.replRowMode && replicatedByText(stmt) && !inExplicitTxn {
			// The slave runs the statement itself: its rows are not
			// recorded (a CREATE INDEX recorded every entry to drop it).
			defer db.catalog.SuspendReplicationCapture()()
		}
		// Execution + commit + log append are one ordered unit across writers
		// (see replOrderMu), so the log never records a later commit first.
		db.replOrderMu.Lock()
		db.replCaptureMu.RLock()
		defer func() {
			needWait, repErr := func() (needWait bool, repErr error) {
				// Unlock via inner defers registered before any fallible call:
				// a panic inside the capture window (injected hook or
				// replicateStatement) still releases both locks, so a leaked
				// lock cannot deadlock the next replication snapshot and every
				// later replicated write.
				defer db.replOrderMu.Unlock()
				defer db.replCaptureMu.RUnlock()
				if replCapturePanicHook != nil {
					replCapturePanicHook()
				}
				if err != nil {
					return false, nil
				}
				return db.replicateExecuted(stmt, sqlText, args, inExplicitTxn)
			}()
			if repErr != nil {
				err = repErr
				needWait = false
			}
			// The commit was shipped under replOrderMu, now released: its
			// fsync is shared with other sessions' commits.
			if commitDurable != nil {
				if derr := commitDurable(); derr != nil && err == nil {
					err = fmt.Errorf("commit failed: %w", derr)
				}
			}
			// Release the capture lock BEFORE the sync-mode ACK wait: waiting
			// while holding it can deadlock against a snapshot-sending slave
			// handler (it holds the slave connection mutex and needs the
			// capture write lock). The inner defer above released it.
			if repErr == nil && needWait {
				if mgr := db.replicationMasterManager(); mgr != nil {
					repErr = db.replicationSyncWait(mgr)
				}
			}
			if repErr != nil {
				err = repErr
			}
		}()
	}

	if autocommit {
		// Hold flushMu.RLock across the whole autocommit transaction (statement
		// execution + the deferred CommitTransaction). This serializes the commit
		// against DB.Checkpoint (flushMu.Lock) so a concurrent checkpoint cannot
		// truncate the WAL between a commit's durable WAL append and its later
		// page-apply (tree.PutBatch), which would otherwise lose an acknowledged
		// write on a subsequent crash. Registered BEFORE the commit defer so, by
		// LIFO ordering, RUnlock runs AFTER the commit has applied its pages.
		db.flushMu.RLock()
		defer db.flushMu.RUnlock()

		// Start a transaction for this operation
		db.catalog.BeginTransaction(db.nextTxnID.Add(1))
		if takesRowLocks(ctx) {
			db.catalog.MarkStatement() // executeAutocommitWithRetry handles the waits
			db.markGapLocks(ctx)
		}
		defer func() {
			if err != nil {
				if rbErr := db.catalog.RollbackTransaction(); rbErr != nil {
					err = fmt.Errorf("%w; rollback failed: %v", err, rbErr)
				}
			} else {
				var cmtErr error
				if deferDurable {
					commitDurable, cmtErr = db.catalog.CommitTransactionDeferred()
				} else {
					cmtErr = db.catalog.CommitTransaction()
				}
				if cmtErr != nil {
					err = fmt.Errorf("commit failed: %w", cmtErr)
					// A failed commit (WAL record size limit, or a commit-time
					// conflict) returns before CommitTransaction clears the
					// goroutine-local txn state, leaving txnActive=true with the
					// failed statement's writes still buffered. Without this
					// rollback the next statement on the same connection would see
					// phantom uncommitted rows and run inside a leaked implicit
					// transaction. Roll back to restore atomicity. A commit
					// that was applied but not made durable
					// (catalog.ErrCommitNotDurable) has finished: nothing is
					// left to roll back.
					if db.catalog.IsTransactionActive() {
						if rbErr := db.catalog.RollbackTransaction(); rbErr != nil {
							err = fmt.Errorf("%w; rollback after failed commit failed: %v", err, rbErr)
						}
					}
				}
			}
		}()
	}

	// A strict data change fails on the first conversion MySQL's strict
	// mode makes an error ('abc' = 0 in its WHERE, CAST('5z' AS SIGNED));
	// the catalog records it (catalog.StrictConversionError) where its
	// callers cannot return it. Registered after the autocommit defer, so
	// it runs first and the implicit transaction rolls back.
	defer func() {
		if err == nil {
			if cerr := catalog.StrictConversionError(); cerr != nil {
				err = cerr
			}
		}
	}()

	// SET c = DEFAULT and DEFAULT(col) in UPDATE / ON DUPLICATE KEY UPDATE
	// (default_values.go).
	if stmt, err = db.resolveDefaultValues(stmt); err != nil {
		return Result{}, err
	}
	// A write through an updatable view runs against its base table
	// (updatable_views.go).
	viewStmt := stmt
	if stmt, err = db.rewriteViewDML(ctx, stmt, args); err != nil {
		return Result{}, err
	}
	if ins, ok := viewStmt.(*query.InsertStmt); ok && stmt != viewStmt {
		// A base column left out without a default names the view (1423).
		defer catalog.BindInsertView(ins.Table)()
	}

	switch s := stmt.(type) {
	case *query.SelectStmt:
		if s.Outfile != nil {
			return db.selectIntoOutfile(ctx, s, args) // select_outfile.go
		}
		if len(s.Into) > 0 {
			return db.selectIntoUserVariables(ctx, s, args)
		}
		return Result{}, fmt.Errorf("unsupported statement type: %T", stmt)
	case *query.LoadDataStmt:
		return db.executeLoadData(ctx, s) // load_data.go
	case *query.CreateEventStmt:
		return db.executeCreateEvent(ctx, s) // events.go
	case *query.AlterEventStmt:
		return db.executeAlterEvent(ctx, s)
	case *query.DropEventStmt:
		return Result{}, db.catalog.DropEvent(s.Name, s.IfExists)
	case *query.CreateTableStmt:
		if requirePrimaryKey(sessionFrom(ctx)) && createsTableWithoutPrimaryKey(s) {
			return Result{}, errPrimaryKeyRequired
		}
		return db.dispatchDDL(ctx, "CREATE_TABLE", s.Table, func() (Result, error) { return db.executeCreateTable(ctx, s) }, audit.WithTable(s.Table))
	case *query.CreateForeignTableStmt:
		result, err := db.executeCreateForeignTable(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "CREATE_FOREIGN_TABLE", audit.WithTable(s.Table))
		}
		return result, err
	case *query.CreateCollectionStmt:
		return db.dispatchDDL(ctx, "CREATE_COLLECTION", s.Name, func() (Result, error) { return db.executeCreateCollection(ctx, s) }, audit.WithTable(s.Name))
	case *query.InsertStmt:
		explicitTxnActive := db.catalog.IsTransactionActive() && !autocommit
		s, err := db.resolveInsertCTE(ctx, s, args)
		if err != nil {
			return Result{}, err
		}
		result, err := db.executeInsert(ctx, s, args)
		if err != nil && s.ConflictAction == query.ConflictRollback && explicitTxnActive {
			if rbErr := db.rollbackExplicitTransaction(); rbErr != nil {
				err = fmt.Errorf("%w; rollback failed: %v", err, rbErr)
			}
		}
		db.auditQuery(ctx, "INSERT", sqlText, time.Since(start), result.RowsAffected, err)
		return result, err
	case *query.UpdateStmt:
		limited, err := db.resolveDMLOrderLimit(ctx, s, args)
		if err != nil {
			return Result{}, err
		}
		s = limited.(*query.UpdateStmt)
		result, err := db.executeUpdate(ctx, s, args)
		db.auditQuery(ctx, "UPDATE", sqlText, time.Since(start), result.RowsAffected, err)
		return result, err
	case *query.DeleteStmt:
		limited, err := db.resolveDMLOrderLimit(ctx, s, args)
		if err != nil {
			return Result{}, err
		}
		s = limited.(*query.DeleteStmt)
		result, err := db.executeDelete(ctx, s, args)
		db.auditQuery(ctx, "DELETE", sqlText, time.Since(start), result.RowsAffected, err)
		if s.Truncate {
			result.RowsAffected = 0 // TRUNCATE TABLE reports no rows, as MySQL's DDL does
		}
		return result, err
	case *query.DropTableStmt:
		if s.Temporary && s.Table == "" {
			return Result{}, nil // DROP TEMPORARY TABLE IF EXISTS of none
		}
		if s.Temporary {
			// DROP TEMPORARY TABLE drops temporary tables only; it dropped
			// a permanent table of the name.
			for _, name := range append([]string{s.Table}, s.More...) {
				if t, err := db.catalog.GetTable(name); err == nil && !t.Temporary {
					return Result{}, fmt.Errorf("Unknown table '%s'", name) //nolint:staticcheck // MySQL's message (1051)
				}
			}
		}
		if len(s.More) > 0 {
			// DROP TABLE a, b without IF EXISTS drops nothing when tables
			// are missing, and names them all (MySQL 8's atomic DDL:
			// Unknown table 'db.x,db.y').
			if !s.IfExists {
				var missing []string
				for _, name := range append([]string{s.Table}, s.More...) {
					if _, err := db.catalog.GetTable(name); err != nil {
						missing = append(missing, name)
					}
				}
				if len(missing) > 1 {
					return Result{}, fmt.Errorf("Unknown table '%s': %w", strings.Join(missing, ","), catalog.ErrTableNotFound) //nolint:staticcheck // MySQL's message (1051)
				}
			}
			// Otherwise one table at a time, stopping at the first
			// failure.
			var total Result
			for _, name := range append([]string{s.Table}, s.More...) {
				r, err := db.execute(ctx, "", &query.DropTableStmt{IfExists: s.IfExists, Table: name, Temporary: s.Temporary}, args)
				if err != nil {
					return total, err
				}
				total.RowsAffected += r.RowsAffected
			}
			return total, nil
		}
		return db.dispatchDDL(ctx, "DROP_TABLE", s.Table, func() (Result, error) { return db.executeDropTable(ctx, s) }, audit.WithTable(s.Table))
	case *query.DropCollectionStmt:
		return db.dispatchDDL(ctx, "DROP_COLLECTION", s.Name, func() (Result, error) { return db.executeDropCollection(ctx, s) }, audit.WithTable(s.Name))
	case *query.CreateIndexStmt:
		return db.dispatchDDL(ctx, "CREATE_INDEX", s.Table, func() (Result, error) { return db.executeCreateIndex(ctx, s) }, audit.WithTable(s.Table))
	case *query.CreateViewStmt:
		return db.dispatchDDL(ctx, "CREATE_VIEW", s.Name, func() (Result, error) { return db.executeCreateView(ctx, s) }, audit.WithTable(s.Name))
	case *query.DropViewStmt:
		result, err := db.executeDropView(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "DROP_VIEW", audit.WithTable(s.Name))
		}
		return result, err
	case *query.CreateTriggerStmt:
		return db.dispatchDDL(ctx, "CREATE_TRIGGER", s.Table, func() (Result, error) { return db.executeCreateTrigger(ctx, s) }, audit.WithTable(s.Table))
	case *query.DropTriggerStmt:
		return db.dispatchDDL(ctx, "DROP_TRIGGER", "", func() (Result, error) { return db.executeDropTrigger(ctx, s) })
	case *query.CreateProcedureStmt:
		return db.dispatchDDL(ctx, "CREATE_PROCEDURE", "", func() (Result, error) { return db.executeCreateProcedure(ctx, s) })
	case *query.AlterRoutineStmt:
		key := catalog.RoutineKey(s.Name, s.IsFunction)
		if _, err := db.catalog.GetProcedure(key); err != nil {
			return Result{}, err
		}
		if strings.TrimSpace(s.Characteristics) == "" {
			return Result{}, nil
		}
		return Result{}, db.catalog.AlterRoutineCharacteristics(key, s.Characteristics)
	case *query.DropProcedureStmt:
		return db.dispatchDDL(ctx, "DROP_PROCEDURE", "", func() (Result, error) { return db.executeDropProcedure(ctx, s) })
	case *query.CreatePolicyStmt:
		return db.dispatchDDL(ctx, "CREATE_POLICY", s.Table, func() (Result, error) { return db.executeCreatePolicy(ctx, s) }, audit.WithTable(s.Table))
	case *query.DropPolicyStmt:
		return db.dispatchDDL(ctx, "DROP_POLICY", "", func() (Result, error) { return db.executeDropPolicy(ctx, s) })
	case *query.CallProcedureStmt:
		return db.dispatchDDL(ctx, "CALL_PROCEDURE", "", func() (Result, error) { return db.executeCallProcedure(ctx, s, args) })
	case *query.XAStmt:
		return db.executeXA(ctx, s)
	case *query.BeginStmt:
		if db.catalog.IsTransactionActive() {
			return Result{}, errors.New("transaction already in progress")
		}
		opts := txn.DefaultOptions()
		opts.ReadOnly = s.ReadOnly // START TRANSACTION READ ONLY: writes are 1792
		if sess := sessionFrom(ctx); sess != nil && !s.ReadOnly && !s.ReadWrite {
			opts.ReadOnly = sess.readOnlyNow() // the session's access mode
		}
		transaction := db.txnMgr.Begin(opts)
		if transaction == nil {
			return Result{}, errors.New("failed to begin transaction")
		}
		// Pass the manager transaction into the catalog (as BeginWith does)
		// rather than calling BeginTransaction, which would begin a SECOND
		// manager transaction and orphan this one forever — leaking a pooled
		// Transaction and pinning MVCC pruneVersions' minActive so version-store
		// memory could never be reclaimed.
		db.catalog.BeginTransactionWithTxn(transaction.ID, transaction)
		db.replTxnDiscard(transaction.ID) // defensive: start with an empty replication buffer
		db.beginReadView(sessionFrom(ctx), s.ConsistentSnapshot)
		return Result{}, nil
	case *query.CommitStmt:
		if !db.catalog.IsTransactionActive() {
			return Result{}, errors.New("no transaction in progress")
		}
		// Serialize the SQL COMMIT's flush+commit (WAL-append → page-apply)
		// against DB.Checkpoint (flushMu.Lock). Without this, a checkpoint could
		// truncate the WAL between the commit record's fsync and the buffered
		// writes' page-apply, losing acknowledged committed rows on a later crash
		// — the same durability window the autocommit path guards, reachable via
		// SQL BEGIN/COMMIT on the MySQL wire server and CLI. (The programmatic
		// Tx.Commit path already holds flushMu.RLock.) Released right after the
		// page-apply, BEFORE the sync-mode ACK wait, so a slow replica ACK does
		// not block checkpoints.
		// Capture the ID now: CommitTransaction unregisters the transaction.
		txnID := db.catalog.CurrentTransactionID()
		master := db.replicationMasterManager() != nil
		var durable func() error // waited after replOrderMu is released
		needWait, commitErr := func() (needWait bool, commitErr error) {
			// A panic skips the commitErr path. Unwind the locks first, then
			// abort only a still-active transaction and let Exec report the panic.
			defer func() {
				if p := recover(); p != nil {
					if db.catalog.IsTransactionActive() && db.catalog.CurrentTransactionID() == txnID {
						_ = db.rollbackExplicitTransaction()
					}
					panic(p)
				}
			}()
			if master {
				db.replOrderMu.Lock()
				defer db.replOrderMu.Unlock()
			}
			// Hold locks in the global order replCaptureMu -> flushMu (matching
			// createReplicationSnapshot, Tx.Commit, and autocommit execute) to
			// prevent ABBA deadlocks between SQL COMMIT and replication snapshots.
			// Both unlocks are inner defers registered before any fallible call:
			// a panic inside the commit window still releases both locks.
			db.replCaptureMu.RLock()
			defer db.replCaptureMu.RUnlock()
			db.flushMu.RLock()
			defer db.flushMu.RUnlock()
			if commitWindowHook != nil {
				if err := commitWindowHook(db); err != nil {
					return false, fmt.Errorf("failed to commit: %w", err)
				}
			}
			if commitWindowPanicHook != nil {
				commitWindowPanicHook()
			}
			if master {
				wait, err := db.catalog.CommitTransactionDeferred()
				if err != nil {
					return false, err
				}
				durable = wait
			} else if err := db.catalog.CommitTransaction(); err != nil {
				return false, err
			}
			needWait, replErr := db.replTxnFlush(txnID)
			if replErr != nil {
				return needWait, replErr
			}
			return needWait, nil
		}()
		if durable != nil {
			if derr := durable(); derr != nil && commitErr == nil {
				commitErr = derr
			}
		}
		if commitErr != nil {
			db.txnSchemaDDL.Delete(txnID)
			// Mirror the autocommit path's failed-commit handling: a failed
			// commit (flush refusal, commit conflict) returns before
			// CommitTransaction clears the goroutine-local txn state, leaving
			// txnActive=true with the transaction's writes still buffered.
			// Without this rollback every later BEGIN on this connection fails
			// with "transaction already in progress" and later statements run
			// inside the zombie transaction. A replTxnFlush failure after a
			// successful CommitTransaction is different — the data IS
			// committed and the txn is no longer active — so the
			// IsTransactionActive guard skips the rollback there and the
			// replication error surfaces as-is.
			if db.catalog.IsTransactionActive() {
				if rbErr := db.catalog.RollbackTransaction(); rbErr != nil {
					commitErr = fmt.Errorf("%w; rollback failed: %v", commitErr, rbErr)
				}
				db.replTxnDiscard(txnID)
			} else if errors.Is(commitErr, catalog.ErrCommitNotDurable) {
				db.replTxnDiscard(txnID)
			}
			return Result{}, commitErr
		}
		if _, hasDDL := db.txnSchemaDDL.LoadAndDelete(txnID); hasDDL {
			if ferr := db.persistSchema(); ferr != nil {
				return Result{}, fmt.Errorf("persist schema: %w", ferr)
			}
		}
		if needWait {
			if mgr := db.replicationMasterManager(); mgr != nil {
				if replErr := db.replicationSyncWait(mgr); replErr != nil {
					return Result{}, replErr
				}
			}
		}
		return Result{}, nil
	case *query.RollbackStmt:
		if !db.catalog.IsTransactionActive() {
			return Result{}, errors.New("no transaction in progress")
		}
		if s.ToSavepoint != "" {
			// ROLLBACK TO SAVEPOINT
			if err := db.catalog.RollbackToSavepoint(s.ToSavepoint); err != nil {
				return Result{}, err
			}
			db.replTxnRollbackToSavepoint(s.ToSavepoint)
			return Result{}, nil
		}
		return Result{}, db.rollbackExplicitTransaction()
	case *query.SavepointStmt:
		if !db.catalog.IsTransactionActive() {
			return Result{}, errors.New("SAVEPOINT can only be used within a transaction")
		}
		if err := db.catalog.Savepoint(s.Name); err != nil {
			return Result{}, err
		}
		db.replTxnMarkSavepoint(s.Name)
		return Result{}, nil
	case *query.ReleaseSavepointStmt:
		if !db.catalog.IsTransactionActive() {
			return Result{}, errors.New("RELEASE SAVEPOINT can only be used within a transaction")
		}
		if err := db.catalog.ReleaseSavepoint(s.Name); err != nil {
			return Result{}, err
		}
		db.replTxnReleaseSavepoint(s.Name)
		return Result{}, nil
	case *query.VacuumStmt:
		result, err := db.executeVacuum(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventAdmin, auditUser(ctx), "VACUUM")
		}
		return result, err
	case *query.LockTablesStmt:
		return db.executeLockTables(ctx, s)
	case *query.FlushStmt:
		return Result{}, nil
	case *query.ServerAdminStmt:
		return db.executeServerAdmin(ctx, s)
	case *query.ReindexStmt:
		// Rebuilds indexes in their current key format. An explicit REINDEX
		// of tables with legacy unique prefix indexes never gets here: it is
		// run by reindexAdoptingPrefixKeys (prefix_adoption.go).
		if err := db.catalog.Reindex(s.Name); err != nil {
			return Result{}, err
		}
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventAdmin, auditUser(ctx), "REINDEX")
		}
		return Result{}, nil
	case *query.DoStmt:
		return Result{}, db.executeDo(ctx, sqlText, s, args)
	case *query.GetDiagnosticsStmt:
		return Result{}, db.executeGetDiagnostics(ctx, s)
	case *query.SignalStmt:
		return Result{}, db.executeSignal(s)
	case *query.PrepareStmt:
		if err := db.executePrepare(ctx, s); err != nil {
			return Result{}, err
		}
		return Result{message: "Statement prepared"}, nil
	case *query.DeallocatePrepareStmt:
		return Result{}, db.executeDeallocatePrepare(ctx, s)
	case *query.ExecutePreparedStmt:
		text, inner, innerArgs, err := db.preparedExecution(ctx, s)
		if err != nil {
			return Result{}, err
		}
		// ROW_COUNT() and LAST_INSERT_ID() report the executed statement
		// (recordResult leaves EXECUTE itself alone).
		sess := sessionFrom(ctx)
		if isProcedureResultStatement(inner) {
			rows, err := db.query(ctx, text, inner, innerArgs)
			if err != nil {
				return Result{}, err
			}
			if sess != nil {
				sess.recordRowsReturned()
			}
			return Result{}, rows.Close()
		}
		res, err := db.execute(ctx, text, inner, innerArgs)
		if err == nil && sess != nil {
			sess.recordResult(inner, res)
		}
		return res, err
	case *query.HelpStmt:
		return Result{}, nil
	case *query.HandlerStmt:
		rows, err := db.executeHandler(ctx, s, args)
		if rows != nil {
			_ = rows.Close()
		}
		return Result{}, err
	case *query.TableMaintenanceStmt:
		// Exec of a statement that returns rows: run it, drop the rows.
		rows, err := db.executeTableMaintenance(ctx, s)
		if err != nil {
			return Result{}, err
		}
		_ = rows.Close()
		return Result{}, nil
	case *query.AnalyzeStmt:
		result, err := db.executeAnalyze(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventAdmin, auditUser(ctx), "ANALYZE")
		}
		return result, err
	case *query.CreateMaterializedViewStmt:
		result, err := db.executeCreateMaterializedView(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "CREATE_MATERIALIZED_VIEW")
		}
		return result, err
	case *query.DropMaterializedViewStmt:
		result, err := db.executeDropMaterializedView(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "DROP_MATERIALIZED_VIEW")
		}
		return result, err
	case *query.RefreshMaterializedViewStmt:
		result, err := db.executeRefreshMaterializedView(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "REFRESH_MATERIALIZED_VIEW")
		}
		return result, err
	case *query.CreateFTSIndexStmt:
		result, err := db.executeCreateFTSIndex(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "CREATE_FTS_INDEX")
		}
		return result, err
	case *query.CreateVectorIndexStmt:
		result, err := db.executeCreateVectorIndex(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "CREATE_VECTOR_INDEX")
		}
		return result, err
	case *query.AlterTableStmt:
		if err := db.alterTableAutoKeyError(append([]*query.AlterTableStmt{s}, s.More...)); err != nil {
			return Result{}, err
		}
		if err := db.alterTableNullKeyError(append([]*query.AlterTableStmt{s}, s.More...)); err != nil {
			return Result{}, err
		}
		result, err := db.executeAlterTable(ctx, s)
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "ALTER_TABLE", audit.WithTable(s.Table))
		}
		return result, err
	case *query.SetVarStmt:
		// MySQL compatibility: session settings (FOREIGN_KEY_CHECKS and
		// user variables) apply to the connection's Session; everything
		// else, and SET without a session, is accepted and ignored.
		if sess := sessionFrom(ctx); sess != nil {
			if len(s.Assignments) == 0 {
				if scope, readOnly, isolation, ok := transactionCharacteristics(s.Variable); ok && s.Value == "" {
					return Result{}, sess.applyTransactionCharacteristics(scope, readOnly, isolation, explicitTxn)
				}
				if kind := transactionVariable(s.Variable); kind != "" && s.Value != "" && !strings.ContainsAny(s.Variable+s.Value, ",'") {
					// A keyword value (SET GLOBAL transaction_read_only = ON)
					// does not parse as an expression: it is its word.
					a := &query.SetAssignment{Name: s.Variable, Value: &query.Identifier{Name: s.Value}}
					return Result{}, db.setTransactionVariable(ctx, sess, a, args, kind, explicitTxn)
				}
				if s.Value == "" {
					if err := CharsetStatementError(s.Variable); err != nil {
						return Result{}, err
					}
				}
				sess.applySet(s.Variable, s.Value)
				return Result{}, nil
			}
			for _, a := range s.Assignments {
				if !isUserVariable(a.Name) && !catalog.IsSystemVariable(strings.ReplaceAll(systemVarName(strings.ReplaceAll(a.Name, " ", "")), " ", "")) {
					return Result{}, catalog.UnknownSystemVariableError(unscopedVariableName(a.Name))
				}
				if !isUserVariable(a.Name) {
					if err := catalog.VariableScopeError(unscopedVariableName(a.Name), variableScope(a.Name)); err != nil {
						return Result{}, err
					}
				}
				if kind := transactionVariable(a.Name); kind != "" {
					if err := db.setTransactionVariable(ctx, sess, a, args, kind, explicitTxn); err != nil {
						return Result{}, err
					}
					continue
				}
				if globalScope(a.Name) {
					// SET GLOBAL / PERSIST: accepted, and the session's own
					// value is left alone, as in MySQL (it cleared it).
					db.notePersistedAssignment(a.Name)
					continue
				}
				if n := systemVarName(strings.ReplaceAll(a.Name, " ", "")); sessionReadOnlyVariables[n] {
					return Result{}, fmt.Errorf("SESSION variable '%s' is read-only. Use SET GLOBAL to assign the value", strings.ToLower(n)) //nolint:staticcheck // MySQL's message (1621)
				}
				v, scale, err := db.setAssignmentValue(ctx, a, args)
				if err != nil {
					return Result{}, err
				}
				if !isUserVariable(a.Name) && v != "DEFAULT" {
					if v, err = catalog.IntegerVariableValue(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
						return Result{}, err
					}
					if v, err = catalog.BooleanVariableValue(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
						return Result{}, err
					}
					if v, err = catalog.EnumVariableValue(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
						return Result{}, err
					}
					if v, err = catalog.BlockEncryptionModeValue(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
						return Result{}, err
					}
					if n := systemVarName(strings.ReplaceAll(a.Name, " ", "")); n == "OPTIMIZER_SWITCH" || n == "OPTIMIZER_TRACE" {
						current, _ := sess.SystemVariable(n)
						text, isText := current.(string)
						if !isText {
							text = catalog.SystemVariableDefaultText(n)
						}
						if v, err = catalog.FlagSetVariableValue(n, text, v); err != nil {
							return Result{}, err
						}
					}
				}
				if v, err = numericCharsetValue(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
					return Result{}, err
				}
				if !isUserVariable(a.Name) && v != "DEFAULT" {
					if v, err = catalog.CharsetCollationVariableValue(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
						return Result{}, err
					}
				}
				if systemVarName(strings.ReplaceAll(a.Name, " ", "")) == "LC_MESSAGES" {
					if v, err = localeVariableValue("lc_messages", v); err != nil {
						return Result{}, err
					}
				}
				if systemVarName(strings.ReplaceAll(a.Name, " ", "")) == "LC_TIME_NAMES" {
					if v, err = lcTimeNamesValue(v); err != nil {
						return Result{}, err
					}
				}
				if err := CharsetVariableError(systemVarName(strings.ReplaceAll(a.Name, " ", "")), v); err != nil {
					return Result{}, err
				}
				if systemVarName(strings.ReplaceAll(a.Name, " ", "")) == "SQL_MODE" && v != nil {
					text, err := sqlModeValue(v)
					if err != nil {
						return Result{}, err
					}
					mode, err := normalizeSQLMode(text)
					if err != nil {
						return Result{}, err
					}
					v = mode
				}
				if systemVarName(strings.ReplaceAll(a.Name, " ", "")) == "TIME_ZONE" && v != "DEFAULT" {
					if _, err := ParseTimeZone(fmt.Sprint(v), db.systemLocation()); err != nil || v == nil {
						return Result{}, fmt.Errorf("Unknown or incorrect time zone: '%v'", v) //nolint:staticcheck // MySQL's message (1298)
					}
				}
				sess.assign(a.Name, v, scale)
			}
		}
		return Result{}, nil
	case *query.CreateDatabaseStmt:
		// One database per server: USE only renames it for the session, and
		// CREATE DATABASE (sent by migration tools and ORMs before they
		// connect to it) has nothing to create.
		// A new name of a database without tables takes the statement's
		// character set or collation as its default, as a database MySQL
		// creates does; an existing one keeps its own.
		existed := db.KnowsDatabaseName(s.Name)
		fresh := !existed && len(db.catalog.ListTables()) == 0
		db.NoteDatabaseName(s.Name)
		if fresh && s.Collation != "" {
			if err := db.catalog.SetSchemaCollation(s.Collation); err != nil {
				return Result{}, err
			}
		}
		if s.IfNotExists && existed {
			// MySQL counts the row and notes 1007.
			catalog.NoteNote(codedError(1007, "Can't create database '%s'; database exists", s.Name))
		}
		return Result{RowsAffected: 1}, nil
	case *query.AlterDatabaseStmt:
		// CHARACTER SET / COLLATE set the default collation of tables
		// created afterwards (every name is a name of this database).
		if s.Collation != "" {
			if err := db.catalog.SetSchemaCollation(s.Collation); err != nil {
				return Result{}, err
			}
		}
		return Result{RowsAffected: 1}, nil
	case *query.DropDatabaseStmt:
		// DB.Exec runs it (dropDatabase) as one DROP statement per object;
		// it is never part of a transaction, procedure or prepared batch.
		return Result{}, errors.New("DROP DATABASE cannot run here; run it on its own outside a transaction")
	case *query.UseStmt:
		// Single database: USE only renames what DATABASE() and
		// information_schema report for the session.
		db.NoteDatabaseName(s.Database)
		if sess := sessionFrom(ctx); sess != nil {
			sess.SetSystemVariable("database", s.Database)
		}
		return Result{}, nil
	case *query.ShowTablesStmt, *query.ShowCreateTableStmt, *query.ShowColumnsStmt,
		*query.ShowDatabasesStmt, *query.DescribeStmt, *query.ShowInfoStmt:
		// These are query-like statements that return rows — use Query() instead
		return Result{}, errors.New("use Query() instead of Exec() for SELECT/SHOW statements")
	case *query.DropIndexStmt:
		shown := s.Index
		if s.Table != "" {
			if err := db.alterTargetError(s.Table); err != nil {
				return Result{}, err
			}
			name := db.fullTextIndexOnTable(s.Table, s.Index)
			if name == "" {
				var ok bool
				if name, ok = db.indexToDrop(s.Table, s.Index); !ok {
					return Result{}, catalog.ErrIndexNotFound // another table's index (1091)
				}
			}
			s = &query.DropIndexStmt{IfExists: s.IfExists, Index: name, Table: s.Table}
		}
		// Try FTS index first, then regular index
		if _, err := db.catalog.GetFTSIndex(s.Index); err == nil {
			if err := db.catalog.DropFTSIndex(s.Index); err != nil {
				return Result{}, err
			}
			if db.auditLogger != nil {
				db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "DROP_INDEX")
			}
			return Result{RowsAffected: 0}, nil
		}
		if _, err := db.catalog.GetVectorIndex(s.Index); err == nil {
			if err := db.catalog.DropVectorIndex(s.Index); err != nil {
				return Result{}, err
			}
			if db.auditLogger != nil {
				db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "DROP_INDEX")
			}
			return Result{RowsAffected: 0}, nil
		}
		// Try regular index
		if err := db.refuseForeignKeyIndexDrop(s.Index, shown); err != nil {
			return Result{}, err
		}
		indexTable := ""
		if def, err := db.catalog.GetIndex(s.Index); err == nil {
			indexTable = def.TableName
		}
		if err := db.catalog.DropIndex(s.Index); err != nil {
			return Result{}, err
		}
		if indexTable != "" {
			db.dropFunctionalColumns(indexTable, s.Index)
			db.catalog.ResetNullPartKeys(indexTable, nil, false, nil) // an ALTER TABLE in MySQL
		}
		if db.auditLogger != nil {
			db.auditLogger.Log(audit.EventDDL, auditUser(ctx), "DROP_INDEX")
		}
		return Result{RowsAffected: 0}, nil
	default:
		return Result{}, fmt.Errorf("unsupported statement type: %T", stmt)
	}
}

// query executes a query and returns rows. sqlText is the original SQL of
// stmt, used for statement-based replication of write statements that return
// rows (INSERT/UPDATE/DELETE ... RETURNING, CALL); internal recursive
// executions pass "".

func (db *DB) query(ctx context.Context, sqlText string, stmt query.Statement, args []interface{}) (rows *Rows, err error) {
	defer db.enterTreeReader().leave() // dropped trees keep their pages meanwhile (tree_readers.go)
	defer func(n int64) {
		if db.failOnStorageFault(n, &err); err != nil {
			rows = nil
		}
	}(db.pool.FaultCount())
	args = numericStringParams(stmt, args) // '5' in ? + 1 is a BIGINT (numeric_string_params.go)
	defer func() { err = db.nameMissingObject(stmt, err) }()
	defer db.bindStatementClock(ctx)() // NOW() in the session's zone (time_zone.go)
	if ctx == nil || ctx.Value(dataChangeQueryKey{}) == nil {
		defer catalog.BindStrictDivision(strictDivisionStatement(stmt))()
	}
	if sess := sessionFrom(ctx); sess != nil {
		defer db.catalog.BindSchemaView(sess.Database(), sess.tableVisibility(), sess.processRows(), sess.connectAttrRows(), sess.accountConnectAttrRows())()
		if sess.updateSetIsSequential() {
			// A MySQL session: queries follow MySQL's checks too
			// (catalog_temporal_constant_compare.go).
			defer catalog.BindSequentialUpdateSet()()
		}
	}
	defer db.bindViewColumnTypes(sqlText, stmt)() // DESCRIBE of a view (view_column_types.go)
	start := time.Now()

	// Check for context cancellation
	if ctx != nil {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("context cancelled: %w", ctx.Err())
		default:
		}
	}

	switch stmt.(type) {
	case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE:
		// y.* naming no table of its FROM clause: 1051 before anything
		// is read or resolved (star_qualifiers.go, #74).
		if err := db.checkStarQualifiers(stmt); err != nil {
			return nil, err
		}
	}
	// A SERIALIZABLE transaction's plain reads lock what they read
	// (serializable_reads.go).
	shareLocked := false
	if locked := db.serializableReads(ctx, stmt); locked != nil {
		stmt, shareLocked = locked, true
	}

	switch s := stmt.(type) {
	case *query.SelectStmt:
		if err := checkWhereAggregates(s.Where); err != nil {
			return nil, err
		}
		if s.Outfile != nil {
			// INTO OUTFILE returns no result set: the rows written are the
			// OK packet's affected rows (Rows.AffectedRows).
			res, err := db.selectIntoOutfile(ctx, s, args)
			if err != nil {
				return nil, err
			}
			return &Rows{columns: []string{}, rows: [][]interface{}{}, affected: res.RowsAffected}, nil
		}
		if len(s.Into) > 0 {
			// SELECT ... INTO @v sets variables and returns no result set.
			if _, err := db.selectIntoUserVariables(ctx, s, args); err != nil {
				return nil, err
			}
			return &Rows{columns: []string{}, rows: [][]interface{}{}}, nil
		}
		if sess := sessionFrom(ctx); sess != nil {
			var err error
			if s, err = db.evalNamedLockFunctions(ctx, sess, s, args); err != nil {
				return nil, err
			}
		}
		args = limitArgsAsIntegers(s, args)
		var rows *Rows
		var err error
		if isForUpdateStatement(s) && db.catalog.IsTransactionActive() {
			// SELECT ... FOR UPDATE locks the rows it returns (as InnoDB
			// does) and waits for rows other transactions hold.
			err = db.withRowLocks(ctx, func() (err error) {
				rows, err = db.executeSelect(ctx, s, args)
				return err
			})
		} else if isForUpdateStatement(s) {
			rows, err = db.autocommitLockingRead(ctx, s, args)
		} else if streamer := db.claimRowStreamer(ctx, s); streamer != nil {
			rows, err = db.executeSelectStreamed(ctx, s, args, streamer) // row_stream.go
		} else {
			rows, err = db.executeSelect(ctx, s, args)
		}
		if db.auditLogger != nil {
			var rowCount int64
			if rows != nil {
				rowCount = rows.rowCount()
			}
			db.auditQuery(ctx, "SELECT", sqlText, time.Since(start), rowCount, err)
		}
		return rows, err
	case *query.UnionStmt:
		var rows *Rows
		var err error
		if shareLocked {
			err = db.withRowLocks(ctx, func() (err error) {
				rows, err = db.executeUnion(ctx, s, args)
				return err
			})
		} else if streamer := db.claimUnionStreamer(ctx, s, args); streamer != nil {
			rows, err = db.executeUnionStreamed(ctx, s, args, streamer) // union_stream.go
		} else {
			rows, err = db.executeUnion(ctx, s, args)
		}
		if db.auditLogger != nil {
			var rowCount int64
			if rows != nil {
				rowCount = rows.rowCount()
			}
			db.auditQuery(ctx, "SELECT", sqlText, time.Since(start), rowCount, err)
		}
		return rows, err
	case *query.SelectStmtWithCTE:
		var rows *Rows
		var err error
		if shareLocked {
			err = db.withRowLocks(ctx, func() (err error) {
				rows, err = db.executeSelectWithCTE(ctx, s, args)
				return err
			})
		} else {
			rows, err = db.executeSelectWithCTE(ctx, s, args)
		}
		if db.auditLogger != nil {
			var rowCount int64
			if rows != nil {
				rowCount = int64(len(rows.rows))
			}
			db.auditQuery(ctx, "SELECT", sqlText, time.Since(start), rowCount, err)
		}
		return rows, err
	case *query.XAStmt:
		if s.Action != "RECOVER" {
			return nil, errNotAQuery
		}
		return db.xaRecoverRows(ctx, s)
	case *query.ShowTablesStmt:
		return db.executeShowTablesQuery(ctx, s, args)
	case *query.ShowInfoStmt:
		return db.executeShowInfoQuery(ctx, s, args)
	case *query.ShowCreateTableStmt:
		return db.executeShowCreateTableQuery(ctx, s)
	case *query.ShowColumnsStmt:
		return db.executeShowColumnsInfo(ctx, s, args)
	case *query.ShowIndexStmt:
		return db.executeShowIndexQuery(ctx, s, args)
	case *query.ShowDatabasesStmt:
		if s.Like != nil || s.Where != nil {
			return db.runShowQuery(ctx, showQuery{table: "schemata", likeCol: "SCHEMA_NAME", orderBy: "SCHEMA_NAME",
				columns: []showColumn{{"SCHEMA_NAME", likeHeader("Database", s.Like)}}}, s.Like, s.Where, args)
		}
		return db.executeShowDatabasesQuery(ctx)
	case *query.DescribeStmt:
		return db.executeDescribeQuery(ctx, s)
	case *query.ExplainStmt:
		return db.executeExplainQuery(ctx, s, args)
	case *query.TableMaintenanceStmt:
		return db.executeTableMaintenance(ctx, s)
	case *query.HelpStmt:
		// MySQL's answer when its help tables have no match.
		return &Rows{columns: []string{"name", "is_it_category"}, rows: [][]interface{}{}}, nil
	case *query.HandlerStmt:
		if s.Op != "READ" {
			return nil, errNotAQuery
		}
		return db.executeHandler(ctx, s, args)
	case *query.ExecutePreparedStmt:
		text, inner, innerArgs, err := db.preparedExecution(ctx, s)
		if err != nil {
			return nil, err
		}
		rows, err := db.query(ctx, text, inner, innerArgs)
		if err == nil {
			// sql_select_limit applies to the prepared SELECT as to one
			// sent directly (Query applies it to the EXECUTE statement,
			// which it does not limit).
			if sess := sessionFrom(ctx); sess != nil {
				if n, limited := sess.sqlSelectLimit(); limited && !statementHasLimit(inner) && len(rows.rows) > n {
					rows.rows = rows.rows[:n]
				}
				sess.recordRowsReturned() // ROW_COUNT() is -1 after a SELECT
			}
		}
		return rows, err
	case *query.InsertStmt:
		if len(s.Returning) > 0 {
			if s.OnConflict != nil && s.OnConflict.DoUpdate != nil {
				// Run through the write dispatcher once, including replication.
				// A multi-row upsert issues several catalog writes. Roll back
				// the entire statement if a later row fails.
				var result Result
				var err error
				if db.catalog.IsTransactionActive() {
					mark := db.catalog.MarkStatement()
					defer db.catalog.EndStatement()
					result, err = db.executeInTransaction(ctx, sqlText, s, args)
					if err != nil {
						err = errors.Join(err, db.catalog.RollbackStatement(mark))
					}
				} else {
					result, err = db.executeAutocommitWithRetry(ctx, sqlText, s, args)
				}
				if err != nil {
					return nil, err
				}
				return result.returning, nil
			}
			return db.queryWriteWithReplication(sqlText, args, func() (*Rows, error) {
				resolved, err := db.resolveInsertCTE(ctx, s, args)
				if err != nil {
					return nil, err
				}
				return db.executeInsertReturning(ctx, resolved, args)
			})
		}
		return nil, fmt.Errorf("%w: %T", errNotAQuery, stmt)
	case *query.UpdateStmt:
		if len(s.Returning) > 0 {
			return db.queryWriteWithReplication(sqlText, args, func() (*Rows, error) {
				limited, err := db.resolveDMLOrderLimit(ctx, s, args)
				if err != nil {
					return nil, err
				}
				return db.executeUpdateReturning(ctx, limited.(*query.UpdateStmt), args)
			})
		}
		return nil, fmt.Errorf("%w: %T", errNotAQuery, stmt)
	case *query.DeleteStmt:
		if len(s.Returning) > 0 {
			return db.queryWriteWithReplication(sqlText, args, func() (*Rows, error) {
				limited, err := db.resolveDMLOrderLimit(ctx, s, args)
				if err != nil {
					return nil, err
				}
				return db.executeDeleteReturning(ctx, limited.(*query.DeleteStmt), args)
			})
		}
		return nil, fmt.Errorf("%w: %T", errNotAQuery, stmt)
	case *query.CallProcedureStmt:
		return db.queryWriteWithReplication(sqlText, args, func() (*Rows, error) {
			return db.queryCallProcedure(ctx, s, args)
		})
	default:
		return nil, fmt.Errorf("%w: %T", errNotAQuery, stmt)
	}
}

// errNotAQuery is Query's error for a statement that returns no rows.
var errNotAQuery = errors.New("not a query statement")

// queryWriteWithReplication executes a write statement issued through the
// query path (RETURNING clauses, CALL) and replicates it on success. When a
// transaction is active the statement joins it and is buffered until COMMIT;
// otherwise it is shipped immediately under the capture lock.
func (db *DB) queryWriteWithReplication(sqlText string, args []interface{}, run func() (*Rows, error)) (*Rows, error) {
	if sqlText == "" || db.replicationMasterManager() == nil {
		return run()
	}

	inTxn := db.catalog.IsTransactionActive()
	var rows *Rows
	var needWait bool
	err := func() error {
		if !inTxn {
			if db.replRowMode {
				// Execution, commit and shipping in commit order, as on
				// the execute path.
				db.replOrderMu.Lock()
				defer db.replOrderMu.Unlock()
			}
			db.replCaptureMu.RLock()
			defer db.replCaptureMu.RUnlock()
		}
		var runErr error
		rows, runErr = run()
		if runErr != nil {
			return runErr
		}
		var repErr error
		if db.replRowMode {
			if !inTxn {
				needWait, repErr = db.replicateCommittedRows()
			}
		} else {
			needWait, repErr = db.replicateStatement(sqlText, args, inTxn)
		}
		return repErr
	}()
	if err != nil {
		return rows, err
	}
	// Sync-mode ACK wait outside the capture lock (see replicateStatement).
	if needWait {
		if mgr := db.replicationMasterManager(); mgr != nil {
			if repErr := db.replicationSyncWait(mgr); repErr != nil {
				return rows, repErr
			}
		}
	}
	return rows, nil
}

// executeCreateTable executes CREATE TABLE

// executeCreateTableAsSelect implements CREATE TABLE ... AS SELECT (CTAS):
// materialize the query, infer column types, create the table, insert the rows.

// inferCTASColumnType picks a column type for CTAS from the materialized values.

// valueToLiteralExpr wraps a Go value as the equivalent literal AST node.
func valueToLiteralExpr(v interface{}) query.Expression {
	switch val := v.(type) {
	case nil:
		return &query.NullLiteral{}
	case int:
		// Raw preserves full integer precision: NumberLiteral.Evaluate parses
		// Raw back to int64, while float64 corrupts values above 2^53
		// (CTAS/INSERT materialization would silently insert a rounded value).
		return &query.NumberLiteral{Raw: strconv.FormatInt(int64(val), 10), Value: float64(val)}
	case int64:
		return &query.NumberLiteral{Raw: strconv.FormatInt(val, 10), Value: float64(val)}
	case float64:
		return &query.NumberLiteral{Value: val}
	case bool:
		return &query.BooleanLiteral{Value: val}
	case string:
		return &query.StringLiteral{Value: val}
	case []byte:
		// A scanned BLOB value arrives as []byte. Rendering it via the
		// default case's fmt.Sprintf("%v", val) emits the decimal byte list
		// ("[104 101 108 108 111]"), so CTAS and INSERT..SELECT
		// materialization silently corrupted binary data with no error at
		// DDL or query time. Go strings hold arbitrary bytes, and the row
		// encoder's binary path (rowHasBinaryValue -> encodeBinaryVersionedRow)
		// already handles non-UTF-8 strings losslessly, so converting back to
		// string preserves the bytes exactly.
		return &query.StringLiteral{Value: string(val)}
	case map[string]interface{}, []interface{}:
		// A decoded JSON document must be re-encoded as JSON. The default
		// case renders these with fmt.Sprintf("%v"), producing Go's map/slice
		// formatting ("map[deleted_at:42 name:x]"), so CTAS and
		// INSERT..SELECT silently replaced a JSON column's document with a
		// display string - lossy and irreversible, with no error at DDL or
		// query time.
		if encoded, err := json.Marshal(val); err == nil {
			return &query.StringLiteral{Value: string(encoded)}
		}
		// Marshal only fails on values JSON cannot represent (channels, funcs,
		// cyclic graphs). Fall back rather than drop the value.
		return &query.StringLiteral{Value: fmt.Sprintf("%v", val)}
	default:
		return &query.StringLiteral{Value: fmt.Sprintf("%v", val)}
	}
}

// executeAlterTable executes ALTER TABLE

// executeDropTable executes DROP TABLE

// executeCreateIndex executes CREATE INDEX

// executeCreateView executes CREATE VIEW

// executeDropView executes DROP VIEW

// executeCreateTrigger executes CREATE TRIGGER

// executeDropTrigger executes DROP TRIGGER

// executeCreateProcedure executes CREATE PROCEDURE

// executeDropProcedure executes DROP PROCEDURE

// executeCreatePolicy executes CREATE POLICY for row-level security

// expressionToString converts an expression to its SQL string representation

// tokenTypeToString converts a token type to its string representation

// executeDropPolicy executes DROP POLICY

// executeSelect executes SELECT
// executeSelect executes SELECT

// queryContextErr reports a canceled or timed-out query context as an error.
func queryContextErr(ctx context.Context) error {
	if ctx == nil || ctx.Err() == nil {
		return nil
	}
	return fmt.Errorf("query canceled: %w", ctx.Err())
}

// rlsBypassRequested reports whether ctx carries an explicit privileged
// row-level security bypass. Privileged operations (`cobaltdb-cli dump` and
// `restore`) set it; ordinary application queries never do.
func rlsBypassRequested(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	bypass, _ := ctx.Value(security.RLSBypassKey).(bool)
	return bypass
}

func (db *DB) executeSelect(ctx context.Context, stmt *query.SelectStmt, args []interface{}) (rows *Rows, err error) {
	if stmt, err = db.resolveSelectDefaults(stmt); err != nil { // DEFAULT(col)
		return nil, err
	}
	err = db.consistentRead(ctx, stmt, func(ctx context.Context) error {
		var e error
		rows, e = db.executeSelectOnce(ctx, stmt, args)
		return e
	})
	return rows, err
}

func (db *DB) executeSelectOnce(ctx context.Context, stmt *query.SelectStmt, args []interface{}) (*Rows, error) {
	var columns []string
	var rows [][]interface{}
	var err error
	// Let catalog scan and join loops observe cancellation and timeouts.
	defer db.catalog.BindQueryContext(ctx)()
	// Propagate the query context to the catalog only when row-level security is
	// enabled, so policies see the caller's user/roles. SelectWithContext binds
	// it to this goroutine and runs under the shared lock like Select.
	// Route through SelectWithContext when a privileged RLS bypass is
	// requested, even when RLS is disabled at the engine level. Catalog.Select
	// takes NO context, so cat.rlsCtx - the only channel by which identity
	// reaches the catalog - would be nil there and the bypass could never be
	// observed. Ordinary non-RLS reads stay on the concurrent Select path.
	if db.catalog.IsRLSEnabled() || rlsBypassRequested(ctx) {
		columns, rows, err = db.catalog.SelectWithContext(ctx, stmt, args)
	} else {
		columns, rows, err = db.catalog.Select(stmt, args)
	}
	if err != nil {
		return nil, err
	}
	// Loops that stop on cancellation return what they have; never publish
	// that partial result as a successful query.
	if err := queryContextErr(ctx); err != nil {
		return nil, err
	}
	return db.selectResult(stmt, columns, rows, args), nil
}

// selectResult is the Rows of a SELECT's catalog result.
func (db *DB) selectResult(stmt *query.SelectStmt, columns []string, rows [][]interface{}, args []interface{}) *Rows {
	decl := db.declaredResultTypesForArgs(stmt, columns, args)
	// A column typed DATETIME by a set operation over DATE and DATETIME
	// (FROM (SELECT d UNION SELECT dt) x) widens its DATE values; stored
	// DATETIME values are full date-times already.
	widenSetOpDates(rows, decl.types)
	r := &Rows{
		columns:        resultColumnNames(stmt, columns, decl.slots),
		declTypes:      decl.types,
		nullItems:      decl.nulls,
		lengths:        predicateLengths(stmt, len(columns)),
		displayLengths: decl.lengths,
		holderTypes:    decl.holders,
		rows:           rows,
		pos:            0,
	}
	r.originsFn = func() []ColumnOrigin { return db.resultColumnOriginsPlanned(stmt, columns, !r.prepareProbe) }
	return r
}

// resultColumnNames names each unaliased expression column after its text
// in the query, as MySQL and SQLite do (COUNT(id), a + 1, 1); the catalog
// names them "expr" or after the function ("HEX()"), so clients reading
// row["COUNT(id)"] found nothing. slots is the result column each select
// item starts at (declaredResult.slots): a star makes the result wider
// than the select list, and the items' texts are then put at their slots
// (#93), so SELECT t.*, NULL, v + 1 FROM t names its last columns NULL and
// v + 1, as MySQL does. Without slots a wider result keeps the catalog's
// names.
func resultColumnNames(stmt *query.SelectStmt, columns []string, slots []int) []string {
	if len(stmt.ColumnText) != len(stmt.Columns) {
		return columns
	}
	if len(columns) != len(stmt.Columns) {
		if len(slots) != len(stmt.Columns) {
			return columns
		}
		var out []string
		for i, text := range stmt.ColumnText {
			at := slots[i]
			if text == "" || at >= len(columns) || text == columns[at] {
				continue
			}
			if _, star := stmt.Columns[i].(*query.StarExpr); star {
				continue
			}
			if out == nil {
				out = append([]string(nil), columns...)
			}
			out[at] = text
		}
		if out == nil {
			return columns
		}
		return out
	}
	var out []string
	for i, text := range stmt.ColumnText {
		if text == "" && columns[i] != "" && emptyStringLiteral(stmt.Columns[i]) {
			// SELECT '' names its column '' (MySQL), not the catalog's
			// placeholder.
			if out == nil {
				out = append([]string(nil), columns...)
			}
			out[i] = ""
			continue
		}
		if text == "" || text == columns[i] {
			continue
		}
		if out == nil {
			out = append([]string(nil), columns...)
		}
		out[i] = text
	}
	if out == nil {
		return columns
	}
	return out
}

// executeUnion executes a UNION/INTERSECT/EXCEPT query by running both sides and combining results

func (db *DB) executeUnion(ctx context.Context, stmt *query.UnionStmt, args []interface{}) (rows *Rows, err error) {
	err = db.consistentRead(ctx, stmt, func(ctx context.Context) error {
		var e error
		rows, e = db.executeUnionOnce(ctx, stmt, args)
		return e
	})
	if rows != nil && isPrepareProbe(ctx) {
		rows.prepareProbe = true
	}
	db.withSetOpOrigins(rows, stmt)
	return rows, err
}

// withSetOpOrigins gives a set operation's result its columns' NOT NULL
// flags (setOpColumnOrigins), computed when they are first asked for.
func (db *DB) withSetOpOrigins(rows *Rows, stmt *query.UnionStmt) {
	if rows == nil || rows.origins != nil || rows.originsFn != nil {
		return
	}
	n := len(rows.columns)
	rows.originsFn = func() []ColumnOrigin {
		cols := db.setOpColumnOrigins(stmt, true)
		if len(cols) != n && rows.prepareProbe {
			cols = make([]ColumnOrigin, n)
		}
		if len(cols) != n {
			return nil
		}
		if rows.prepareProbe {
			// MySQL's prepare response describes the columns by its
			// type holders: hybrid items (a temporal column is a string
			// of the result character set, a string has decimals 31).
			for i := range cols {
				cols[i].ExprItem, cols[i].Hybrid, cols[i].Computed = true, true, true
			}
		}
		return cols
	}
}

func (db *DB) executeUnionOnce(ctx context.Context, stmt *query.UnionStmt, args []interface{}) (*Rows, error) {
	return db.unionOf(stmt, args, func(s *query.SelectStmt) (*Rows, error) {
		return db.executeSelect(ctx, s, args)
	})
}

// unionOf combines the results of a set operation's branches, which
// branch gives.
func (db *DB) unionOf(stmt *query.UnionStmt, args []interface{}, branch func(*query.SelectStmt) (*Rows, error)) (*Rows, error) {
	noWiden, str := db.catalog.SetOpTreeColumns(stmt)
	return db.unionOfIn(stmt, args, branch, setOpTree{noWiden, str})
}

// setOpTree is catalog.SetOpTreeColumns of a whole set operation: MySQL
// types the columns over every branch, so a DATE is not widened beside a
// DATETIME when another branch makes the column no temporal type
// (noWiden), and every number of a string column (str) is text with its
// own branch's digits.
type setOpTree struct{ noWiden, str []bool }

// unionOfIn is unionOf of a set operation inside tree.
func (db *DB) unionOfIn(stmt *query.UnionStmt, args []interface{}, branch func(*query.SelectStmt) (*Rows, error), tree setOpTree) (*Rows, error) {
	side := func(s query.Statement, which string) (*Rows, error) {
		switch x := s.(type) {
		case *query.SelectStmt:
			if inner := inlinedSetOpBranch(x); inner != nil {
				// (A UNION B) as a side: combined inside this tree, whose
				// branches all type its columns (a TIME is not widened
				// beside a DATETIME when a string branch elsewhere makes
				// the column text).
				return db.unionOfIn(inner, args, branch, tree)
			}
			r, err := branch(x)
			if err == nil && r != nil && r.setOpLeaves == nil {
				if inner := parenthesizedBranch(x); inner != nil && isSetOpOperand(inner) {
					r.setOpLeaves = db.staticSetOpLeaves(inner) // (A UNION B) run as a derived table
				}
			}
			return r, err
		case *query.UnionStmt:
			return db.unionOfIn(x, args, branch, tree)
		}
		return nil, fmt.Errorf("unsupported %s side of set operation: %T", which, s)
	}
	leftRows, err := side(stmt.Left, "left")
	if err != nil {
		return nil, err
	}
	rightRows, err := side(stmt.Right, "right")
	if err != nil {
		return nil, err
	}

	// Use left side's column names
	columns := leftRows.columns

	// Validate column counts match
	if len(leftRows.columns) != len(rightRows.columns) {
		return nil, catalog.ErrSetOpColumnCount
	}
	leftRows, rightRows = db.textSetOpColumns(stmt, leftRows, rightRows, tree.str)
	// A DATE value of a column typed DATETIME reads with a midnight time
	// before rows are compared, as in MySQL: '2024-01-05' and
	// '2024-01-05 00:00:00' are one row of a UNION.
	declTypes := setOpDeclTypes(stmt, columns, leftRows, rightRows)
	if widen := withoutTextColumns(declTypes, tree.noWiden); len(widen) > 0 {
		zeroHybridTimes(leftRows.rows, catalog.HybridSetOpItems(stmt.Left), widen, columns, 0)
		zeroHybridTimes(rightRows.rows, catalog.HybridSetOpItems(stmt.Right), widen, columns, len(leftRows.rows))
	}
	widenSetOpDates(leftRows.rows, withoutTextColumns(declTypes, tree.noWiden))
	widenSetOpDates(rightRows.rows, withoutTextColumns(declTypes, tree.noWiden))

	// Rows compare under their columns' collations (case-insensitive
	// columns de-duplicate and sort folded, as in MySQL).
	folds := db.catalog.SetOperationFolds(stmt)
	var combined [][]interface{}

	switch stmt.Op {
	case query.SetOpUnion:
		if stmt.All {
			combined = make([][]interface{}, 0, len(leftRows.rows)+len(rightRows.rows))
			combined = append(combined, leftRows.rows...)
			combined = append(combined, rightRows.rows...)
		} else {
			combined = distinctSetOpRows(folds, leftRows.rows, rightRows.rows) // set_op_dedupe.go
		}

	case query.SetOpIntersect:
		// INTERSECT: only rows that appear in both sides
		rightSet := make(map[string]int)
		for _, row := range rightRows.rows {
			key := normalizeRowKey(catalog.FoldRowForCompare(row, folds))
			rightSet[key]++
		}

		if stmt.All {
			combined = allSetOpRows(leftRows.rows, rightSet, folds, true) // set_op_dedupe.go
		} else {
			// INTERSECT: deduplicated intersection
			seen := make(map[string]bool)
			for _, row := range leftRows.rows {
				key := normalizeRowKey(catalog.FoldRowForCompare(row, folds))
				if rightSet[key] > 0 && !seen[key] {
					seen[key] = true
					combined = append(combined, row)
				}
			}
		}

	case query.SetOpExcept:
		// EXCEPT: rows in left that are NOT in right
		rightSet := make(map[string]int)
		for _, row := range rightRows.rows {
			key := normalizeRowKey(catalog.FoldRowForCompare(row, folds))
			rightSet[key]++
		}

		if stmt.All {
			combined = allSetOpRows(leftRows.rows, rightSet, folds, false) // set_op_dedupe.go
		} else {
			// EXCEPT: deduplicated difference
			seen := make(map[string]bool)
			for _, row := range leftRows.rows {
				key := normalizeRowKey(catalog.FoldRowForCompare(row, folds))
				if rightSet[key] == 0 && !seen[key] {
					seen[key] = true
					combined = append(combined, row)
				}
			}
		}
	}

	// Apply ORDER BY if present
	if len(stmt.OrderBy) > 0 {
		maxRows := -1
		if stmt.Limit != nil {
			if limit, ok := evalSetOpNumeric(stmt.Limit, args); ok && limit >= 0 {
				maxRows = limit
				if stmt.Offset != nil {
					if offset, ok := evalSetOpNumeric(stmt.Offset, args); ok && offset > 0 {
						maxRows += offset
					}
				}
			}
		}
		var err error
		if combined, err = db.applyUnionOrderBy(combined, columns, stmt.OrderBy, folds, declTypes, maxRows); err != nil {
			return nil, err
		}
	}

	// Apply OFFSET
	if stmt.Offset != nil {
		if offset, ok := evalSetOpNumeric(stmt.Offset, args); ok && offset > 0 {
			if offset >= len(combined) {
				combined = nil
			} else {
				combined = combined[offset:]
			}
		}
	}

	// Apply LIMIT
	if stmt.Limit != nil {
		if limit, ok := evalSetOpNumeric(stmt.Limit, args); ok && limit >= 0 && limit <= len(combined) {
			combined = combined[:limit]
		}
	}

	return &Rows{
		columns:     columns,
		declTypes:   declTypes,
		setOpLeaves: setOpLeavesOf(leftRows, rightRows),
		rows:        combined,
		pos:         0,
	}, nil
}

// setOpLeavesOf is the branches' column types of a set operation of
// left and right, in statement order.
func setOpLeavesOf(left, right *Rows) [][]string {
	leaves := func(r *Rows) [][]string {
		if r.setOpLeaves != nil {
			return r.setOpLeaves
		}
		return [][]string{r.declTypes}
	}
	return append(append([][]string(nil), leaves(left)...), leaves(right)...)
}

// setOpDeclTypes is a set operation's column types from its sides'.
func setOpDeclTypes(stmt *query.UnionStmt, columns []string, leftRows, rightRows *Rows) []string {
	// A column keeps the declared type both sides agree on (a JSON
	// extraction stays one, so its strings are sent quoted).
	// A side whose column is NULL in every branch takes the other's type,
	// as in MySQL (SELECT ts ... UNION ALL SELECT NULL stays DATETIME).
	var declTypes []string
	typeAt := func(r *Rows, i int) string {
		if i < len(r.declTypes) {
			return r.declTypes[i]
		}
		return ""
	}
	for i := range columns {
		// A side that is itself a set operation of a TEXT-type column
		// counts with its length in characters (mergedSetOpSide).
		l, r := mergedSetOpSide(typeAt(leftRows, i), stmt.Left), mergedSetOpSide(typeAt(rightRows, i), stmt.Right)
		t := ""
		switch {
		case l == r:
			t = setOpSameType(l)
		case setOpColumnIsNull(stmt.Left, i):
			t = setOpBesideNull(r)
		case setOpColumnIsNull(stmt.Right, i):
			t = setOpBesideNull(l)
		default:
			// An untyped side of integers (a literal) next to a DECIMAL
			// makes the column DECIMAL, as in MySQL: 1.50 UNION
			// 9223372036854775807 is 9223372036854775807.00.
			if l == "" && strings.HasPrefix(strings.ToUpper(r), "DECIMAL") && integerValues(leftRows.rows, i) {
				l = "BIGINT"
			} else if r == "" && strings.HasPrefix(strings.ToUpper(l), "DECIMAL") && integerValues(rightRows.rows, i) {
				r = "BIGINT"
			}
			l, r = literalDigitsBesideDecimal(stmt.Left, i, l, r), literalDigitsBesideDecimal(stmt.Right, i, r, l)
			t = commonSetOpType(l, r) // DATE UNION DATETIME is DATETIME
			if f, ok := foldedRightSetOpType(l, rightRows.setOpLeaves, i); ok {
				t = f
			}
		}
		if t != "" {
			if declTypes == nil {
				declTypes = make([]string, len(columns))
			}
			declTypes[i] = t
		}
	}
	return declTypes
}

// integerValues reports whether column i holds integers only (NULLs
// aside), and at least one.
func integerValues(rows [][]interface{}, i int) bool {
	seen := false
	for _, row := range rows {
		if i >= len(row) {
			return false
		}
		switch row[i].(type) {
		case nil:
		case int64, int, int32, uint64:
			seen = true
		default:
			return false
		}
	}
	return seen
}

// setOpColumnIsNull reports whether column i of a set operation operand is
// the NULL literal in every branch.
func setOpColumnIsNull(stmt query.Statement, i int) bool {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		if inner := parenthesizedBranch(s); inner != nil {
			return setOpColumnIsNull(inner, i)
		}
		if i >= len(s.Columns) {
			return false
		}
		expr := s.Columns[i]
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		_, isNull := expr.(*query.NullLiteral)
		return isNull
	case *query.UnionStmt:
		return setOpColumnIsNull(s.Left, i) && setOpColumnIsNull(s.Right, i)
	}
	return false
}

// evalSetOpNumeric evaluates a set operation's LIMIT/OFFSET expression. It
// mirrors the select/aggregate/join paths, which evaluate these clauses as
// full expressions (placeholders included); executeUnion previously applied
// only *query.NumberLiteral, silently dropping `LIMIT ?`/`OFFSET ?` on set
// operations while the placeholder-count check still required the argument.
// Returns ok=false for NULL, unevaluable, or non-numeric results, leaving the
// clause unapplied — the same lenient direction as the other paths.
func evalSetOpNumeric(expr query.Expression, args []interface{}) (int, bool) {
	v, err := catalog.EvalExpression(expr, args)
	if err != nil || v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	}
	return 0, false
}

// normalizeRowKey creates a type-normalized string key for deduplication.
// Normalizes numeric types so int64(1) and float64(1.0) produce the same key.

func normalizeRowKey(row []interface{}) string {
	var sb strings.Builder
	sb.WriteByte('[')
	for i, v := range row {
		if i > 0 {
			sb.WriteByte(' ')
		}
		if v == nil {
			sb.WriteString("<nil>")
			continue
		}
		switch val := v.(type) {
		case int:
			sb.WriteString(strconv.FormatInt(int64(val), 10))
		case int64:
			sb.WriteString(strconv.FormatInt(val, 10))
		case float64:
			// If it's a whole number, format as integer to match int types
			if val == float64(int64(val)) {
				sb.WriteString(strconv.FormatInt(int64(val), 10))
			} else {
				sb.WriteString(strconv.FormatFloat(val, 'g', -1, 64))
			}
		case string:
			sb.WriteString("S:")
			sb.WriteString(val)
		case *string:
			if val != nil {
				sb.WriteString("S:")
				sb.WriteString(*val)
			} else {
				// Match the untyped-nil rendering so both NULL
				// representations dedup as the same row in UNION.
				sb.WriteString("<nil>")
			}
		case catalog.StringBox:
			sb.WriteString("S:")
			sb.WriteString(val.String())
		case bool:
			// TRUE is 1 (MySQL has no boolean type): 1 UNION TRUE is one row.
			if val {
				sb.WriteString("1")
			} else {
				sb.WriteString("0")
			}
		default:
			fmt.Fprintf(&sb, "%v", val)
		}
	}
	sb.WriteByte(']')
	return sb.String()
}

// applyUnionOrderBy sorts union result rows.
//
// NULL placement follows the plain SELECT rule (last for ASC, first for DESC,
// or NULLS FIRST/LAST when given); it used to treat NULL as the smallest
// value, so UNION ... ORDER BY put NULLs first in ascending order. An ORDER BY
// term that names no result column, or a position outside the result, is an
// error instead of being skipped.
func (db *DB) applyUnionOrderBy(rows [][]interface{}, columns []string, orderBy []*query.OrderByExpr, folds catalog.RowFolds, declTypes []string, maxRows int) ([][]interface{}, error) {
	o, err := db.newUnionOrder(columns, orderBy, folds, declTypes)
	if err != nil {
		return nil, err
	}
	// Keys folded once per row; row indexes sorted with the position
	// breaking ties (stable), instead of folding in every comparison.
	no := len(orderBy)
	keys := make([]interface{}, len(rows)*no)
	missing := make([]bool, len(rows)*no)
	for r, row := range rows {
		o.keys(row, keys[r*no:(r+1)*no], missing[r*no:(r+1)*no])
	}
	less := func(i, j int) bool {
		return o.compare(keys[i*no:(i+1)*no], missing[i*no:(i+1)*no], keys[j*no:(j+1)*no], missing[j*no:(j+1)*no]) < 0
	}
	// MySQL sorts the set operation's temporary table with filesort,
	// which leaves ties as its sort does (catalog.FilesortTemporaryOrder).
	if varlen, lob, fits := o.filesortShape(rows, declTypes); fits {
		if order, ok := catalog.FilesortTemporaryOrder(len(rows), maxRows, varlen, lob, less); ok {
			sorted := make([][]interface{}, len(order))
			for i, j := range order {
				sorted[i] = rows[j]
			}
			return sorted, nil
		}
	}
	order := make([]int, len(rows))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		if c := o.compare(keys[i*no:(i+1)*no], missing[i*no:(i+1)*no], keys[j*no:(j+1)*no], missing[j*no:(j+1)*no]); c != 0 {
			return c
		}
		return i - j
	})
	sorted := make([][]interface{}, len(rows))
	for i, j := range order {
		sorted[i] = rows[j]
	}
	copy(rows, sorted)
	return rows, nil
}

// filesortShape describes the set operation's sort for
// catalog.FilesortTemporaryOrder: varlen is -1 when a sort key holds text
// (its collation decides whether the key is variable-length), else 0;
// lob reports a TEXT or BLOB column; fits is false when the records
// (about each value's bytes) pass the sort buffer, which MySQL sorts in
// chunks and merges.
func (o *unionOrder) filesortShape(rows [][]interface{}, declTypes []string) (varlen int8, lob, fits bool) {
	for _, t := range declTypes {
		switch u := strings.ToUpper(t); {
		case strings.Contains(u, "TEXT"), strings.Contains(u, "BLOB"):
			lob = true
		}
	}
	bytes := 0
	for _, row := range rows {
		for _, v := range row {
			switch x := v.(type) {
			case string:
				bytes += len(x) + 2
			case []byte:
				bytes += len(x) + 2
			default:
				bytes += 9
			}
		}
		for _, k := range o.idx {
			if k < 0 || k >= len(row) {
				continue
			}
			switch row[k].(type) {
			case string, []byte, catalog.StringBox:
				varlen = -1
			}
		}
	}
	return varlen, lob, bytes <= catalog.FilesortSortBufferBytes
}

// unionOrder is a set operation's ORDER BY over its result columns.
type unionOrder struct {
	db      *DB
	orderBy []*query.OrderByExpr
	idx     []int // each item's column, -1 for a constant
	folds   catalog.RowFolds
	// declTypes are the columns' types: an ENUM or SET one sorts by
	// position or bit mask.
	declTypes []string
}

// newUnionOrder resolves orderBy over columns.
func (db *DB) newUnionOrder(columns []string, orderBy []*query.OrderByExpr, folds catalog.RowFolds, declTypes []string) (*unionOrder, error) {
	idx := make([]int, len(orderBy))
	for n, ob := range orderBy {
		colIdx := -1
		switch expr := ob.Expr.(type) {
		case *query.Identifier:
			for k, col := range columns {
				if strings.EqualFold(col, expr.Name) {
					colIdx = k
					break
				}
			}
			if colIdx < 0 {
				return nil, fmt.Errorf("column not found in ORDER BY of set operation: %s", expr.Name)
			}
		case *query.NumberLiteral:
			// A number that is no position (1.0, 1e0, -1) is a constant:
			// it ties every row (query.OrdinalPosition).
			pos, ordinal := query.OrdinalPosition(expr)
			if !ordinal {
				idx[n] = -1
				continue
			}
			colIdx = pos - 1
			if colIdx < 0 || colIdx >= len(columns) {
				return nil, fmt.Errorf("Unknown column '%s' in 'order clause'", query.OrdinalName(expr)) //nolint:staticcheck // MySQL's message (1054)
			}
		default:
			return nil, fmt.Errorf("ORDER BY of a set operation must name a result column or position")
		}
		idx[n] = colIdx
	}
	return &unionOrder{db: db, orderBy: orderBy, idx: idx, folds: folds, declTypes: declTypes}, nil
}

// keys fills a row's sort keys (folded) and which items it lacks.
func (o *unionOrder) keys(row []interface{}, keys []interface{}, missing []bool) {
	for n, colIdx := range o.idx {
		keys[n], missing[n] = nil, false
		if colIdx < 0 || colIdx >= len(row) {
			missing[n] = true
			continue
		}
		if v := row[colIdx]; v != nil {
			if colIdx < len(o.declTypes) && o.declTypes[colIdx] != "" {
				// A column that kept an ENUM or SET type sorts by position
				// or bit mask, as MySQL's.
				if k, ok := catalog.ListTypeSortKey(o.declTypes[colIdx], v); ok {
					keys[n] = k
					continue
				}
			}
			keys[n] = catalog.FoldValueForCompare(v, colIdx, o.folds)
		}
	}
}

// compare orders two rows by their keys; 0 for a tie.
func (o *unionOrder) compare(ka []interface{}, ma []bool, kb []interface{}, mb []bool) int {
	for n, ob := range o.orderBy {
		if ma[n] || mb[n] {
			continue
		}
		a, b := ka[n], kb[n]
		if a == nil || b == nil {
			if a == nil && b == nil {
				continue
			}
			nullsFirst := !ob.Desc // MySQL: NULLs first ASC, last DESC
			if ob.NullsSpecified {
				nullsFirst = ob.NullsFirst
			}
			if (a == nil) == nullsFirst {
				return -1
			}
			return 1
		}
		if cmp := o.db.compareUnionValues(a, b); cmp != 0 {
			if ob.Desc {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

// unionText is v's text when v is a string value.
func unionText(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case catalog.StringBox:
		return x.String(), true
	}
	return "", false
}

// compareUnionValues compares two values for sorting

func (db *DB) compareUnionValues(a, b interface{}) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	// Negative TIME values and those past 99 hours sort by time
	// ('-01:00:00.5' before '-01:00:00.0'), as the table paths'
	// compareValues orders them.
	if at, ok := unionText(a); ok {
		if bt, ok := unionText(b); ok {
			if cmp, ok := catalog.CompareTimeTexts(at, bt); ok {
				return cmp
			}
		}
	}

	// Fast path: direct numeric comparison without string conversion
	switch av := a.(type) {
	case int64:
		switch bv := b.(type) {
		case int64:
			if av < bv {
				return -1
			}
			if av > bv {
				return 1
			}
			return 0
		case float64:
			af := float64(av)
			if af < bv {
				return -1
			}
			if af > bv {
				return 1
			}
			return 0
		}
	case float64:
		switch bv := b.(type) {
		case int64:
			bf := float64(bv)
			if av < bf {
				return -1
			}
			if av > bf {
				return 1
			}
			return 0
		case float64:
			if av < bv {
				return -1
			}
			if av > bv {
				return 1
			}
			return 0
		}
	case string:
		if bv, ok := b.(string); ok {
			if av < bv {
				return -1
			}
			if av > bv {
				return 1
			}
			return 0
		}
		if bv, ok := b.(*string); ok && bv != nil {
			if av < *bv {
				return -1
			}
			if av > *bv {
				return 1
			}
			return 0
		}
		if bv, ok := b.(catalog.StringBox); ok {
			if av < bv.String() {
				return -1
			}
			if av > bv.String() {
				return 1
			}
			return 0
		}
	case *string:
		if av == nil {
			// A typed nil orders like the untyped nil: reflexive with itself
			// and before every non-nil value. Returning a one-sided sign here
			// (as this branch historically did) breaks comparator
			// antisymmetry, invalidating the strict weak ordering that
			// sort.Slice requires in applyUnionOrderBy.
			if bv, ok := b.(*string); ok && bv == nil {
				return 0
			}
			return -1
		}
		if bv, ok := b.(string); ok {
			if *av < bv {
				return -1
			}
			if *av > bv {
				return 1
			}
			return 0
		}
		if bv, ok := b.(*string); ok {
			if bv == nil {
				return -1
			}
			if *av < *bv {
				return -1
			}
			if *av > *bv {
				return 1
			}
			return 0
		}
		if bv, ok := b.(catalog.StringBox); ok {
			if *av < bv.String() {
				return -1
			}
			if *av > bv.String() {
				return 1
			}
			return 0
		}
	case catalog.StringBox:
		if bv, ok := b.(string); ok {
			if av.String() < bv {
				return -1
			}
			if av.String() > bv {
				return 1
			}
			return 0
		}
		if bv, ok := b.(*string); ok && bv != nil {
			if av.String() < *bv {
				return -1
			}
			if av.String() > *bv {
				return 1
			}
			return 0
		}
		if bv, ok := b.(catalog.StringBox); ok {
			if av.String() < bv.String() {
				return -1
			}
			if av.String() > bv.String() {
				return 1
			}
			return 0
		}
	}

	// Fallback: type-aware string conversion to avoid fmt.Sprintf reflection
	sa := valueToStringForCompare(a)
	sb := valueToStringForCompare(b)
	// Try numeric comparison
	fa, errA := strconv.ParseFloat(sa, 64)
	fb, errB := strconv.ParseFloat(sb, 64)
	if errA == nil && errB == nil {
		if fa < fb {
			return -1
		}
		if fa > fb {
			return 1
		}
		return 0
	}
	if sa < sb {
		return -1
	}
	if sa > sb {
		return 1
	}
	return 0
}

func valueToStringForCompare(v interface{}) string {
	if v == nil {
		return "<nil>"
	}
	switch val := v.(type) {
	case string:
		return val
	case *string:
		if val == nil {
			return "<nil>"
		}
		return *val
	case catalog.StringBox:
		return val.String()
	case []byte:
		return string(val)
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		return catalog.ValueToStringKey(val)
	}
}

// executeSelectWithCTE executes SELECT with CTEs

func (db *DB) executeSelectWithCTE(ctx context.Context, stmt *query.SelectStmtWithCTE, args []interface{}) (rows *Rows, err error) {
	err = db.consistentRead(ctx, stmt, func(ctx context.Context) error {
		var e error
		rows, e = db.executeSelectWithCTEOnce(ctx, stmt, args)
		return e
	})
	return rows, err
}

func (db *DB) executeSelectWithCTEOnce(ctx context.Context, stmt *query.SelectStmtWithCTE, args []interface{}) (*Rows, error) {
	defer db.catalog.BindQueryContext(ctx)()
	// Always pass the caller's context: CTE bodies must be filtered by the
	// caller's row-level security identity like a plain SELECT.
	columns, rows, err := db.catalog.ExecuteCTEWithContext(ctx, stmt, args)
	if err != nil {
		return nil, err
	}
	if err := queryContextErr(ctx); err != nil {
		return nil, err
	}
	var declTypes []string
	var nullItems []bool
	var originsFn func() []ColumnOrigin
	if stmt.Select != nil {
		cols := columns
		originsFn = func() []ColumnOrigin { return db.resultColumnOrigins(cteOriginStatement(stmt), cols) }
		decl := db.declaredResultInfo(stmt.Select, columns, db.cteResultSources(stmt))
		declTypes, nullItems = decl.types, decl.nulls
		widenSetOpDates(rows, declTypes)
		// WITH c AS (...) SELECT a * 3, MAX(a) FROM c names its columns
		// after their text, as a plain SELECT does (they were "expr",
		// "MAX()" and "col0").
		columns = resultColumnNames(stmt.Select, columns, decl.slots)
	}
	return &Rows{
		columns:   columns,
		declTypes: declTypes,
		nullItems: nullItems,
		originsFn: originsFn,
		rows:      rows,
		pos:       0,
	}, nil
}

// executeVacuum executes VACUUM

// executeAnalyze executes ANALYZE

// executeCreateMaterializedView executes CREATE MATERIALIZED VIEW

// executeDropMaterializedView executes DROP MATERIALIZED VIEW

// executeRefreshMaterializedView executes REFRESH MATERIALIZED VIEW

// executeCreateFTSIndex executes CREATE FULLTEXT INDEX

// executeCreateVectorIndex executes CREATE VECTOR INDEX

// executeShowCreateTableQuery returns the CREATE TABLE statement

// executeShowCreateTableQuery answers SHOW CREATE TABLE/VIEW/DATABASE/
// TRIGGER/PROCEDURE with MySQL's result columns and DDL text, which
// mysqldump copies into dumps (see Catalog.MySQLCreateTable).
func (db *DB) executeShowCreateTableQuery(ctx context.Context, stmt *query.ShowCreateTableStmt) (*Rows, error) {
	rows, err := db.showCreateRows(ctx, stmt)
	if err != nil || rows == nil || len(rows.rows) != 1 {
		return rows, err
	}
	ansi, all := showCreateQuoting(sessionFrom(ctx))
	col, limit, table := 1, -1, false
	switch stmt.Kind {
	case "TRIGGER":
		col, limit = 2, 4 // definer, name and table; the body as written
	case "FUNCTION", "PROCEDURE":
		col, limit = 2, 3
		mode, _ := rows.rows[0][1].(string)
		ansi = sqlModeHasANSIQuotes(mode) // the routine's own sql_mode
	case "EVENT":
		col, limit = 3, 3
	}
	if text, ok := rows.rows[0][col].(string); ok && col < len(rows.rows[0]) {
		if len(rows.columns) > 1 && rows.columns[1] == "Create Table" {
			table = true
		}
		rows.rows[0][col] = requoteShowCreate(text, ansi, all, limit, table)
	}
	return rows, nil
}

// showCreateRows builds SHOW CREATE's row with backquoted identifiers.
func (db *DB) showCreateRows(ctx context.Context, stmt *query.ShowCreateTableStmt) (*Rows, error) {
	collation := db.catalog.DatabaseCollation()
	switch stmt.Kind {
	case "DATABASE":
		ifNotExists := ""
		if stmt.IfNotExists {
			ifNotExists = "/*!32312 IF NOT EXISTS*/ "
		}
		return withShowCreateMetadata(&Rows{
			columns: []string{"Database", "Create Database"},
			rows: [][]interface{}{{stmt.Table, "CREATE DATABASE " + ifNotExists + "`" + strings.ReplaceAll(stmt.Table, "`", "``") +
				"` /*!40100 DEFAULT CHARACTER SET " + catalog.CollationCharset(collation) + " COLLATE " + collation + " */ /*!80016 DEFAULT ENCRYPTION='N' */"}},
		}), nil
	case "TRIGGER":
		sql, created, ok := db.catalog.TriggerCreateInfo(stmt.Table)
		if !ok {
			return nil, fmt.Errorf("trigger %s not found", stmt.Table)
		}
		var createdValue interface{}
		if created != "" {
			createdValue = created
		}
		client, connection := db.catalog.CreationCharset("trg:" + stmt.Table)
		return withShowCreateMetadata(&Rows{
			columns: []string{"Trigger", "sql_mode", "SQL Original Statement", "character_set_client",
				"collation_connection", "Database Collation", "Created"},
			rows: [][]interface{}{{stmt.Table, db.catalog.TriggerSQLMode(stmt.Table), sql, client, connection, collation, createdValue}},
		}), nil
	case "FUNCTION":
		sql, ok := db.catalog.ProcedureCreateSQL(catalog.RoutineKey(stmt.Table, true))
		if !ok {
			return nil, &MissingRoutineError{Kind: "FUNCTION", Name: stmt.Table}
		}
		client, connection := db.catalog.CreationCharset("proc:" + catalog.RoutineKey(stmt.Table, true))
		return withShowCreateMetadata(&Rows{
			columns: []string{"Function", "sql_mode", "Create Function", "character_set_client",
				"collation_connection", "Database Collation"},
			rows: [][]interface{}{{stmt.Table, db.catalog.RoutineSQLMode(catalog.RoutineKey(stmt.Table, true)), sql, client, connection, collation}},
		}), nil
	case "EVENT":
		r, err := db.showCreateEvent(stmt.Table)
		if err != nil {
			return nil, err
		}
		return withShowCreateMetadata(r), nil
	case "PROCEDURE":
		sql, ok := db.catalog.ProcedureCreateSQL(stmt.Table)
		if !ok {
			return nil, &MissingRoutineError{Kind: "PROCEDURE", Name: stmt.Table}
		}
		client, connection := db.catalog.CreationCharset("proc:" + stmt.Table)
		return withShowCreateMetadata(&Rows{
			columns: []string{"Procedure", "sql_mode", "Create Procedure", "character_set_client",
				"collation_connection", "Database Collation"},
			rows: [][]interface{}{{stmt.Table, db.catalog.RoutineSQLMode(stmt.Table), sql, client, connection, collation}},
		}), nil
	}
	// A view, also for SHOW CREATE TABLE (as MySQL does; mysqldump relies on it).
	if view, ok := db.catalog.MySQLCreateView(stmt.Table); ok {
		client, connection := db.catalog.CreationCharset("view:" + stmt.Table)
		return withShowCreateMetadata(&Rows{
			columns: []string{"View", "Create View", "character_set_client", "collation_connection"},
			rows:    [][]interface{}{{stmt.Table, view, client, connection}},
		}), nil
	}
	if stmt.Kind == "VIEW" {
		return nil, catalog.ErrTableNotFound // MySQL's 1146 (nameMissingObject)
	}
	schema, err := db.catalog.MySQLCreateTable(stmt.Table)
	if err != nil {
		return nil, err
	}
	name := stmt.Table
	if user, ok := temporaryTableUserName(name); ok {
		// A session's temporary table is shown under its own name.
		schema = "CREATE TEMPORARY TABLE " + quoteMySQLIdent(user) +
			strings.TrimPrefix(schema, "CREATE TABLE "+quoteMySQLIdent(name))
		name = user
	}
	return withShowCreateMetadata(&Rows{
		columns: []string{"Table", "Create Table"},
		rows:    [][]interface{}{{name, schema}},
	}), nil
}

func quoteMySQLIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// executeShowIndexQuery returns index information for a table (SHOW INDEX).
func (db *DB) executeShowIndexQuery(ctx context.Context, stmt *query.ShowIndexStmt, args []interface{}) (*Rows, error) {
	table, err := db.catalog.GetTable(stmt.Table)
	if err != nil {
		return nil, err
	}
	// MySQL 8's columns, which clients read by name or position.
	cols := []string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation", "Cardinality",
		"Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"}
	var rows [][]interface{}
	cardinality := db.catalog.EstimatedTableRows(stmt.Table) // as information_schema.STATISTICS

	addIndexRows := func(keyName string, columns, options []string, nonUnique int64, indexType, comment string, invisible bool) {
		visible := "YES"
		if invisible {
			visible = "NO"
		}
		for i, c := range columns {
			nullable := "YES"
			for _, tc := range table.Columns {
				if strings.EqualFold(tc.Name, c) && (tc.NotNull || tc.PrimaryKey) {
					nullable = ""
				}
			}
			var column, expression interface{} = c, nil
			for _, tc := range table.Columns {
				if tc.Hidden && strings.EqualFold(tc.Name, c) {
					column, expression, nullable = catalog.FunctionalKeyPart(table, tc) // a functional key part
					if s, ok := expression.(string); ok {
						expression = catalog.MySQLEscapedExpression(s)
					}
				}
			}
			subPart, order := catalog.KeyPartOption(options, i)
			var collation interface{} = order
			if indexType == "FULLTEXT" {
				collation = nil
			}
			rows = append(rows, []interface{}{stmt.Table, nonUnique, keyName, int64(i + 1), column, collation, cardinality,
				subPart, nil, nullable, indexType, "", comment, visible, expression})
		}
	}

	// extend adds the key parts InnoDB appends to a key (SHOW EXTENDED
	// INDEX): hidden columns and the rest of the row to the clustered
	// key, the primary key's columns to a secondary one.
	extend := func(keyName string, columns []string, nonUnique int64, primary bool) {
		if !stmt.Extended {
			return
		}
		have := make(map[string]bool, len(columns))
		for _, c := range columns {
			have[strings.ToLower(c)] = true
		}
		seq := int64(len(columns))
		add := func(c, nullable string) {
			seq++
			rows = append(rows, []interface{}{stmt.Table, nonUnique, keyName, seq, c, "A", nil,
				nil, nil, nullable, "BTREE", "", "", "YES", nil})
		}
		pk := table.PrimaryKey
		if !primary {
			if len(pk) == 0 {
				add("DB_ROW_ID", "")
			}
			for _, c := range pk {
				if !have[strings.ToLower(c)] {
					add(c, "")
				}
			}
			return
		}
		add("DB_TRX_ID", "")
		add("DB_ROLL_PTR", "")
		for _, tc := range table.Columns {
			if have[strings.ToLower(tc.Name)] || tc.Hidden || (tc.Generated != "" && strings.EqualFold(tc.GeneratedKind, "VIRTUAL")) {
				continue
			}
			nullable := "YES"
			if tc.NotNull || tc.PrimaryKey {
				nullable = ""
			}
			add(tc.Name, nullable)
		}
	}

	// PRIMARY KEY first, matching MySQL.
	if len(table.PrimaryKey) > 0 {
		addIndexRows("PRIMARY", table.PrimaryKey, table.PrimaryKeyOptions, 0, "BTREE", "", false)
		extend("PRIMARY", table.PrimaryKey, 0, true)
	} else if stmt.Extended {
		// The clustered key on the hidden row id.
		rows = append(rows, []interface{}{stmt.Table, int64(0), "PRIMARY", int64(1), "DB_ROW_ID", "A", nil,
			nil, nil, "", "BTREE", "", "", "YES", nil})
		extend("PRIMARY", []string{"DB_ROW_ID"}, 0, true)
	}
	for _, idx := range db.catalog.GetTableIndexes(stmt.Table) {
		nonUnique := int64(1)
		if idx.Unique {
			nonUnique = 0
		}
		if idx.Spatial {
			addIndexRows(idx.DisplayName(), idx.Columns, []string{"(32)"}, nonUnique, "SPATIAL", idx.Comment, idx.Invisible)
			continue
		}
		addIndexRows(idx.DisplayName(), idx.Columns, idx.ColumnOptions, nonUnique, "BTREE", idx.Comment, idx.Invisible)
		extend(idx.DisplayName(), idx.Columns, nonUnique, false)
	}
	// FULLTEXT keys last, as MySQL lists them.
	for _, idx := range db.catalog.ListFTSIndexDefs() {
		if strings.EqualFold(idx.TableName, stmt.Table) {
			addIndexRows(idx.DisplayName(), idx.Columns, nil, 1, "FULLTEXT", idx.Comment, false)
		}
	}
	if stmt.Where != nil {
		// Each row's columns, by name, stand in for the identifiers of
		// the condition (substituteParamsInExpr) before it is evaluated.
		kept := rows[:0]
		for _, row := range rows {
			vals := make(map[string]interface{}, len(cols))
			for i, c := range cols {
				vals[c] = row[i]
			}
			cond := &query.SelectStmt{Columns: []query.Expression{substituteParamsInExpr(stmt.Where, vals)}}
			_, res, err := db.catalog.Select(cond, args) // SHOW INDEX ... WHERE Key_name = ? (Matomo)
			if err != nil {
				return nil, err
			}
			if len(res) == 1 && len(res[0]) == 1 {
				switch v := res[0][0].(type) {
				case bool:
					if v {
						kept = append(kept, row)
					}
				case int64:
					if v != 0 {
						kept = append(kept, row)
					}
				}
			}
		}
		rows = kept
	}

	return withShowMetadata(&Rows{columns: cols, rows: rows},
		"VARCHAR(64)!", "INT!", "VARCHAR(64)", "INT UNSIGNED!", "VARCHAR(64)", "VARCHAR(1)", "BIGINT", "BIGINT",
		"NULL", "VARCHAR(3)!", "VARCHAR(11)!", "VARCHAR(8)!", "VARCHAR(2048)!", "VARCHAR(3)!", "TEXT"), nil
}

// executeShowDatabasesQuery returns available databases

func (db *DB) executeShowDatabasesQuery(ctx context.Context) (*Rows, error) {
	names := db.catalog.DatabaseNames(schemaName(ctx))
	rows := make([][]interface{}, len(names))
	for i, name := range names {
		rows[i] = []interface{}{name}
	}
	return withShowMetadata(&Rows{columns: []string{"Database"}, rows: rows}, "VARCHAR(64)!"), nil
}

// schemaName is the name of the engine's single database as the session
// sees it: the database it selected, or catalog.DefaultSchemaName.
func schemaName(ctx context.Context) string {
	if sess := sessionFrom(ctx); sess != nil {
		if name := sess.Database(); name != "" {
			return name
		}
	}
	return catalog.DefaultSchemaName
}

// executeDescribeQuery returns column info for a table (alias for SHOW COLUMNS)

func (db *DB) executeDescribeQuery(ctx context.Context, stmt *query.DescribeStmt) (*Rows, error) {
	show := &query.ShowColumnsStmt{Table: stmt.Table}
	if stmt.Column != "" {
		// DESCRIBE t col (or a wildcard pattern): the matching columns.
		show.Like = &query.StringLiteral{Value: stmt.Column}
	}
	return db.executeShowColumnsInfo(ctx, show, nil)
}

// executeExplainQuery executes EXPLAIN and returns the query plan
func (db *DB) executeExplainQuery(ctx context.Context, stmt *query.ExplainStmt, args []interface{}) (*Rows, error) {
	innerStmt := stmt.Statement
	sess := sessionFrom(ctx)
	useMySQL := (sess != nil && sess.explainIsMySQL()) || stmt.Format != "" || stmt.Analyze
	if useMySQL {
		if rows, ok := db.mysqlExplain(ctx, innerStmt); ok {
			var actual *explainActualStats
			if stmt.Analyze {
				if sel, isSel := innerStmt.(*query.SelectStmt); isSel {
					start := time.Now()
					execRows, err := db.query(ctx, "", sel, args)
					if err != nil {
						return nil, err
					}
					actualCount := int64(len(execRows.rows))
					_ = execRows.Close()
					elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
					actual = &explainActualStats{
						Rows:      actualCount,
						ElapsedMs: elapsedMs,
						Loops:     1,
					}
				}
			}
			format := stmt.Format
			if format == "" && !stmt.Analyze && sess != nil {
				// EXPLAIN without FORMAT takes the session's explain_format
				// (TRADITIONAL_STRICT is TRADITIONAL).
				if v, ok := sess.SystemVariable("explain_format"); ok {
					format = strings.ToUpper(fmt.Sprint(v))
				}
			}
			switch format {
			case "JSON":
				return explainAsJSON(rows), nil // explain_formats.go
			case "TREE":
				return explainAsTreeWithActual(rows, innerStmt, actual), nil
			}
			return rows, nil
		}
	}

	var plan *QueryPlan
	switch s := innerStmt.(type) {
	case *query.SelectStmt:
		plan = db.buildQueryPlan(s)
	case *query.InsertStmt:
		plan = db.buildInsertPlan(s)
	case *query.UpdateStmt:
		plan = db.buildUpdatePlan(s)
	case *query.DeleteStmt:
		plan = db.buildDeletePlan(s)
	default:
		columns := []string{"QUERY PLAN"}
		rows := [][]interface{}{{fmt.Sprintf("EXPLAIN not supported for %T", innerStmt)}}
		return &Rows{
			columns: columns,
			rows:    rows,
			pos:     0,
		}, nil
	}

	columns, rows := formatQueryPlan(plan)
	return &Rows{
		columns: columns,
		rows:    rows,
		pos:     0,
	}, nil
}

// Result represents the result of an Exec operation

// nameMissingObject adds the statement's table or index name to a bare
// "table not found" / "index not found", so clients get MySQL's
// "Table 'db.t' doesn't exist" (1146) and "Can't DROP 'i'; check that
// column/key exists" (1091) instead of a message without the name.
func (db *DB) nameMissingObject(stmt query.Statement, err error) error {
	if err == nil {
		return nil
	}
	if verr := db.invalidViewError(stmt, err); verr != nil {
		return verr
	}
	if err == catalog.ErrTableExists {
		// MySQL's 1050 names the table: "Table 't' already exists".
		switch s := stmt.(type) {
		case *query.CreateTableStmt:
			return &tableExistsError{name: s.Table}
		case *query.CreateViewStmt:
			return &tableExistsError{name: s.Name}
		}
	}
	switch {
	case err == catalog.ErrTableNotFound:
		name := ""
		switch s := stmt.(type) {
		case *query.InsertStmt:
			name = s.Table
		case *query.UpdateStmt:
			name = s.Table
		case *query.DeleteStmt:
			name = s.Table
		case *query.ShowColumnsStmt:
			name = s.Table
		case *query.ShowIndexStmt:
			name = s.Table
		case *query.DescribeStmt:
			name = s.Table
		case *query.ShowCreateTableStmt:
			name = s.Table
		case *query.AlterTableStmt:
			name = db.missingAlterTable(s)
		case *query.CreateIndexStmt:
			name = s.Table
		case *query.DropIndexStmt:
			name = s.Table
		case *query.CreateTableStmt:
			name = s.LikeTable // CREATE TABLE t LIKE missing
		case *query.LockTablesStmt:
			for _, t := range s.Tables {
				if _, gerr := db.catalog.GetTable(t.Name); gerr != nil {
					name = t.Name
					break
				}
			}
		}
		if name != "" {
			return fmt.Errorf("table '%s' not found: %w", name, err)
		}
	case err == catalog.ErrIndexNotFound:
		if s, ok := stmt.(*query.DropIndexStmt); ok {
			return fmt.Errorf("index '%s' not found: %w", s.Index, err)
		}
	}
	return err
}

// strictDivisionStatement reports whether a division by zero fails in
// stmt (MySQL's strict mode with ERROR_FOR_DIVISION_BY_ZERO): data changes
// and DDL computing values, but not queries, SET, DO or IGNORE writes,
// where it is NULL.
// lenientStatement reports whether stmt writes the way MySQL does without
// strict mode (strict false) or with IGNORE: values a column cannot hold
// are stored as the nearest value it can. nullsToDefault: NULL written to
// a NOT NULL column is its implicit default (IGNORE, and without strict
// mode UPDATE, multi-row INSERT, INSERT ... SELECT and LOAD DATA).
func lenientStatement(stmt query.Statement, strict bool) (lenient, nullsToDefault bool) {
	switch s := stmt.(type) {
	case *query.InsertStmt:
		if s.ConflictAction == query.ConflictIgnore {
			return true, true
		}
		return !strict, !strict && (len(s.Values) > 1 || s.Select != nil || s.WithSelect != nil)
	case *query.UpdateStmt:
		if s.Ignore {
			return true, true
		}
		return !strict, !strict
	case *query.LoadDataStmt:
		return !strict, !strict
	}
	return !strict, false
}

func strictDivisionStatement(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.InsertStmt:
		return s.ConflictAction != query.ConflictIgnore
	case *query.UpdateStmt:
		return !s.Ignore
	case *query.DeleteStmt:
		return !s.Ignore
	case *query.LoadDataStmt:
		return !s.Ignore && !s.Local
	case *query.AlterTableStmt, *query.CreateTableStmt:
		return true
	}
	return false
}

// tableExistsError is catalog.ErrTableExists naming the table, worded as
// MySQL's 1050; errors.Is still matches catalog.ErrTableExists.
type tableExistsError struct{ name string }

func (e *tableExistsError) Error() string {
	name := e.name
	if user, ok := temporaryTableUserName(name); ok {
		name = user
	}
	return "Table '" + name + "' already exists"
}

func (e *tableExistsError) Unwrap() error { return catalog.ErrTableExists }

// MissingRoutineError is SHOW CREATE PROCEDURE/FUNCTION of a routine that
// does not exist: MySQL's 1305 without the schema ("PROCEDURE p does not
// exist"), which DROP and CALL name ("PROCEDURE db.p does not exist").
type MissingRoutineError struct {
	Kind, Name string
}

func (e *MissingRoutineError) Error() string {
	return e.Kind + " " + e.Name + " does not exist"
}

// missingAlterTable names the table an ALTER TABLE (or RENAME TABLE a TO
// b, c TO d) found missing: the first action, in order and after the
// renames before it, whose table does not exist, as MySQL names it
// (RENAME TABLE a TO b, nope TO c reports 'nope'). The statement was
// rolled back, so the catalog holds the tables it started with.
func (db *DB) missingAlterTable(s *query.AlterTableStmt) string {
	gone, added := map[string]bool{}, map[string]bool{}
	exists := func(name string) bool {
		key := strings.ToLower(name)
		if gone[key] {
			return false
		}
		if added[key] {
			return true
		}
		_, err := db.catalog.GetTable(name)
		return err == nil
	}
	for _, a := range append([]*query.AlterTableStmt{s}, s.More...) {
		table := a.Table
		if table == "" {
			table = s.Table
		}
		if !exists(table) {
			return table
		}
		if a.ExchangeTable != "" && !exists(a.ExchangeTable) {
			return a.ExchangeTable
		}
		if a.Action == "RENAME_TABLE" && a.NewName != "" {
			gone[strings.ToLower(table)] = true
			delete(added, strings.ToLower(table))
			added[strings.ToLower(a.NewName)] = true
			delete(gone, strings.ToLower(a.NewName))
		}
	}
	return s.Table
}

// failOnStorageFault fails a statement during which a paged tree could not
// read or write its pages (a damaged page, an I/O error): its result could
// silently lack the rows it failed to read (storage.BufferPool.FaultSince).
func (db *DB) failOnStorageFault(before int64, err *error) {
	if *err == nil {
		*err = db.pool.FaultSince(before)
	}
}

// waitDeadTupleCount waits for the tombstone count an open started.
func (db *DB) waitDeadTupleCount() {
	if ch := db.deadTuplesCounted; ch != nil {
		<-ch
	}
}

// foldedRightSetOpType is the type of column i of a set operation whose
// right side is itself one, of branch types leaves: MySQL joins the
// types of every branch left to right, whatever the nesting, so DATE
// UNION (TIME(2) UNION 'ab') is varchar(22) (DATE and TIME(2) make
// DATETIME(2)), not the varchar(13) of the nested operation beside a
// DATE. ok is false when a branch's type is unknown or a text or binary
// type (merged by their own rules, mergedSetOpSide).
func foldedRightSetOpType(left string, leaves [][]string, i int) (string, bool) {
	if len(leaves) < 2 || left == "" {
		return "", false
	}
	lob := func(t string) bool {
		k, _, _ := setOpTypeParts(t)
		if k == "TEXT" {
			return true
		}
		_, n := binarySetOpParts(t)
		return n > 0
	}
	if lob(left) {
		return "", false
	}
	f := left
	for _, leaf := range leaves {
		if i < len(leaf) && leaf[i] == setOpNullLeaf {
			continue
		}
		if i >= len(leaf) || leaf[i] == "" || lob(leaf[i]) {
			return "", false
		}
		if leaf[i] != f {
			f = commonSetOpType(f, leaf[i])
		}
	}
	return f, true
}

// setOpNullLeaf marks a branch's column that is a bare NULL in
// setOpLeaves: it takes any type.
const setOpNullLeaf = "\x00NULL"

// staticSetOpLeaves is the column types of a set operation's branches in
// statement order, from the statement (setOpBranchTypes), or nil.
func (db *DB) staticSetOpLeaves(st query.Statement) [][]string {
	switch x := st.(type) {
	case *query.UnionStmt:
		l, r := db.staticSetOpLeaves(x.Left), db.staticSetOpLeaves(x.Right)
		if l == nil || r == nil {
			return nil
		}
		return append(append([][]string(nil), l...), r...)
	case *query.SelectStmt:
		if inner := parenthesizedBranch(x); inner != nil {
			return db.staticSetOpLeaves(inner)
		}
		src, nulls, ok := db.setOpBranchTypes(x, nil)
		if !ok {
			return nil
		}
		types := append([]string(nil), src.types...)
		for i := range types {
			if i < len(nulls) && nulls[i] {
				types[i] = setOpNullLeaf
			}
		}
		return [][]string{types}
	}
	return nil
}

// inlinedSetOpBranch is the set operation of a parenthesized set
// operation branch without its own ORDER BY, LIMIT or OFFSET, which the
// enclosing set operation combines as its own nodes (unionOfIn, and the
// streamed chain's branches), or nil.
func inlinedSetOpBranch(s *query.SelectStmt) *query.UnionStmt {
	inner, ok := parenthesizedBranch(s).(*query.UnionStmt)
	if !ok || inner == nil || len(inner.OrderBy) > 0 || inner.Limit != nil || inner.Offset != nil {
		return nil
	}
	return inner
}

// emptyStringLiteral reports a select item that is the empty string
// literal, which MySQL names with the empty name (no hex or introduced
// literal).
func emptyStringLiteral(col query.Expression) bool {
	sl, ok := col.(*query.StringLiteral)
	return ok && sl.Value == "" && !sl.Hex && sl.Introducer == ""
}
