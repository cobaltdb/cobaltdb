package engine

import (
	"context"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/fdw"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/scheduler"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

func newStmtLRUList() *stmtLRUList {
	return &stmtLRUList{}
}

func (l *stmtLRUList) pushFront(e *stmtLRUEntry) {
	e.prev = nil
	e.next = l.head
	if l.head != nil {
		l.head.prev = e
	}
	l.head = e
	if l.tail == nil {
		l.tail = e
	}
}

func (l *stmtLRUList) moveToFront(e *stmtLRUEntry) {
	if l.head == e {
		return
	}
	l.remove(e)
	l.pushFront(e)
}

func (l *stmtLRUList) remove(e *stmtLRUEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		l.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		l.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (l *stmtLRUList) removeTail() *stmtLRUEntry {
	if l.tail == nil {
		return nil
	}
	e := l.tail
	l.remove(e)
	return e
}

// literals where *bool fields need an explicit value.
func BoolPtr(b bool) *bool {
	return &b
}

// DefaultOptions returns the default database options

func (db *DB) GetScheduler() *scheduler.Scheduler {
	return db.scheduler
}

// RegisterFDW registers a foreign data wrapper factory with the database.

func (db *DB) RegisterFDW(name string, factory func() fdw.ForeignDataWrapper) {
	db.catalog.GetFDWRegistry().Register(name, factory)
}

// getPreparedStatement returns a cached prepared statement or parses and caches it

// maxCachedStatementBytes is the longest statement text the statement and
// plan caches keep.
const maxCachedStatementBytes = 32 << 10

// parseUncached parses sql with the database's parser options.
func (db *DB) parseUncached(sql string) (query.Statement, error) {
	parse := query.Parse
	if db.options.Security.StrictSQLParsing {
		parse = query.ParseStrict
	}
	stmt, err := parse(sql)
	if err != nil {
		return nil, err
	}
	annotateDDLRawSQL(stmt, sql, query.ParseOptions{})
	return stmt, nil
}

func (db *DB) getPreparedStatement(sql string, args ...interface{}) (query.Statement, error) {
	// Reject a query with fewer bind arguments than positional `?` placeholders.
	// Without this, an unbound placeholder evaluates to a fail-closed NULL and the
	// query returns silently wrong results (e.g. `WHERE v = ? OR v = ?` with one
	// arg matches nothing and reports no error) — a data-correctness hazard for
	// callers. Extra args remain tolerated (ignored), matching prior leniency.
	if n := query.CountPlaceholders(sql); n > len(args) {
		return nil, fmt.Errorf("statement has %d placeholder(s) but %d argument(s) were provided", n, len(args))
	}
	// The AST of a statement assigning user variables holds its own
	// variable store; a cached one would carry values between executions.
	if query.AssignsUserVariables(sql) {
		return query.Parse(sql)
	}
	// A long statement (a bulk INSERT with its values inline) is hardly ever
	// run again with the same text, and its AST is several times its size:
	// caching them kept about 600 MB of a sysbench data load alive.
	if len(sql) > maxCachedStatementBytes {
		return db.parseUncached(sql)
	}

	// First check plan cache if enabled (more sophisticated caching with size limits)
	if db.planCache != nil {
		if entry, found := db.planCache.getShared(sql, args); found {
			return entry.ParsedStmt, nil
		}
	}

	db.stmtMu.RLock()
	cached, exists := db.stmtCache[sql]
	db.stmtMu.RUnlock()

	if exists {
		// Best-effort LRU update: if the lock is uncontended bump the stats,
		// otherwise skip rather than serialise every goroutine on stmtMu.
		if db.stmtMu.TryLock() {
			if c, ok := db.stmtCache[sql]; ok {
				c.lastUsed = time.Now().Unix()
				c.useCount++
				db.stmtLRU.moveToFront(c.elem)
			}
			db.stmtMu.Unlock()
		}
		return cached.stmt, nil
	}

	// Parse and cache
	parsedStmt, err := db.parseUncached(sql)
	if err != nil {
		return nil, err
	}

	// Cache in plan cache if enabled; avoid duplicating the exact same parsed
	// AST into both planCache and stmtCache on every cache miss.
	if db.planCache != nil {
		if err := db.planCache.Put(sql, args, parsedStmt); err != nil {
			return nil, err
		}
		return parsedStmt, nil
	}

	// Cache the statement with O(1) LRU eviction
	db.stmtMu.Lock()
	if cached, exists := db.stmtCache[sql]; exists {
		cached.lastUsed = time.Now().Unix()
		cached.useCount++
		db.stmtLRU.moveToFront(cached.elem)
		db.stmtMu.Unlock()
		return cached.stmt, nil
	}
	maxCacheSize := db.options.Security.MaxStmtCacheSize
	if maxCacheSize <= 0 {
		maxCacheSize = 1000
	}
	if len(db.stmtCache) >= maxCacheSize {
		db.evictLRUEntry()
	}
	entry := &stmtLRUEntry{sql: sql}
	cs := &cachedStmt{
		stmt:     parsedStmt,
		lastUsed: time.Now().Unix(),
		useCount: 1,
		sql:      sql,
		elem:     entry,
	}
	db.stmtCache[sql] = cs
	db.stmtLRU.pushFront(entry)
	db.stmtMu.Unlock()

	return parsedStmt, nil
}

// parseForSession parses sql as the context's session reads it: session
// variables (@v, @@v) are substituted at parse time, and a MySQL session
// reads "text" as a string, so such statements are parsed for the
// session, uncached; others come from the statement cache.
func (db *DB) parseForSession(ctx context.Context, sql string, args []interface{}) (query.Statement, error) {
	sess := sessionFrom(ctx)
	opts := query.ParseOptions{Strict: db.options.Security.StrictSQLParsing}
	if sess != nil && strings.Contains(sql, `"`) && sess.doubleQuotesAreStrings() {
		opts.DoubleQuotedStrings = true
	}
	if sess != nil && strings.Contains(sql, "||") && sess.pipesAreOr() {
		opts.PipesAsOr = true
	}
	if sess != nil && sess.NoBackslashEscapes() && (strings.Contains(sql, `\`) || strings.Contains(strings.ToUpper(sql), "LIKE")) {
		opts.NoBackslashEscapes = true
	}
	opts.MySQLGroupConcat = mysqlGroupConcatSession(sess, sql)
	opts.HighNotPrecedence, opts.RealAsFloat = sess.parserModes(sql)
	if sess != nil && query.SessionDependent(sql) && sess.hasVariables() && !query.DefinesStoredProgram(sql) {
		// A trigger, procedure, function or event body keeps its
		// @variables: it reads the variables of the session running it.
		opts.Variables = sess.parseVariable
	}
	// A statement assigning user variables (SELECT @n := ...) reads and
	// writes them while it runs; its AST holds the store, so it is never
	// cached.
	assigns := query.AssignsUserVariables(sql)
	if assigns && sess != nil {
		opts.UserVariables = sess
	}
	var stmt query.Statement
	var err error
	if opts.DoubleQuotedStrings || opts.PipesAsOr || opts.NoBackslashEscapes || opts.MySQLGroupConcat || opts.HighNotPrecedence || opts.RealAsFloat || opts.Variables != nil || assigns {
		if n := query.CountPlaceholders(sql); n > len(args) {
			return nil, fmt.Errorf("parse error: statement has %d placeholder(s) but %d argument(s) were provided", n, len(args))
		}
		stmt, err = query.ParseWith(sql, opts)
		if err == nil && opts.Variables != nil && storesExpressions(stmt) {
			// A view or a table definition keeps DATABASE(),
			// CURRENT_USER(), CONNECTION_ID() ... as calls, evaluated for
			// the session reading it (they were stored as the creating
			// session's values), and its @variables, which CREATE VIEW
			// (1351) and CHECK/generated/DEFAULT expressions (3772)
			// refuse.
			opts.Variables = nil
			stmt, err = query.ParseWith(sql, opts)
		}
		if err == nil {
			annotateDDLRawSQL(stmt, sql, opts)
		}
	} else {
		stmt, err = db.getPreparedStatement(sql, args...)
	}
	if err != nil {
		return nil, fmt.Errorf("parse error: %w", err)
	}
	return stmt, nil
}

// ValidateSQLForSession parses sql strictly using the session's SQL mode
// (double-quoted strings, pipes-as-OR, backslash escapes, session variables)
// without checking placeholder argument counts. Used by COM_STMT_PREPARE so
// prepared statements follow the exact same SQL mode as COM_QUERY.
func (db *DB) ValidateSQLForSession(ctx context.Context, sql string) error {
	sess := sessionFrom(ctx)
	opts := query.ParseOptions{Strict: true}
	if sess != nil && strings.Contains(sql, `"`) && sess.doubleQuotesAreStrings() {
		opts.DoubleQuotedStrings = true
	}
	if sess != nil && strings.Contains(sql, "||") && sess.pipesAreOr() {
		opts.PipesAsOr = true
	}
	if sess != nil && sess.NoBackslashEscapes() && (strings.Contains(sql, `\`) || strings.Contains(strings.ToUpper(sql), "LIKE")) {
		opts.NoBackslashEscapes = true
	}
	opts.MySQLGroupConcat = mysqlGroupConcatSession(sess, sql)
	opts.HighNotPrecedence, opts.RealAsFloat = sess.parserModes(sql)
	if sess != nil && query.SessionDependent(sql) && sess.hasVariables() && !query.DefinesStoredProgram(sql) {
		opts.Variables = sess.parseVariable
	}
	if query.AssignsUserVariables(sql) && sess != nil {
		opts.UserVariables = sess
	}
	_, err := query.ParseWith(sql, opts)
	return err
}

// mysqlGroupConcatSession reports a MySQL protocol session's statement
// with a GROUP_CONCAT, whose GROUP_CONCAT(a, b) concatenates a and b as in
// MySQL (ParseOptions.MySQLGroupConcat); the embedded API keeps SQLite's
// separator argument.
func mysqlGroupConcatSession(sess *Session, sql string) bool {
	return sess != nil && len(sql) >= 12 && strings.Contains(strings.ToUpper(sql), "GROUP_CONCAT") && sess.updateSetIsSequential()
}

// storesExpressions reports whether stmt stores expressions to evaluate
// later (a view's query, a table's DEFAULT/CHECK/generated expressions, a
// functional key part), which must keep session functions and variables
// as written. CREATE TABLE ... AS SELECT runs its query now, with the
// session's values.
func storesExpressions(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.CreateViewStmt, *query.AlterTableStmt, *query.CreateIndexStmt:
		return true
	case *query.CreateTableStmt:
		return s.AsSelect == nil
	}
	return false
}

func annotateDDLRawSQL(stmt query.Statement, sql string, opts query.ParseOptions) {
	// The stored text is parsed again with query.Parse (on open, and an
	// event body when it runs): a MySQL session's "text", || and
	// backslashes are rewritten into what that parse reads the same way.
	normalized := query.EngineDialectText(query.StripExecutableComments(strings.TrimSpace(sql)), opts)
	switch s := stmt.(type) {
	case *query.CreateEventStmt:
		s.BodyText = query.EngineDialectText(s.BodyText, opts)
	case *query.AlterEventStmt:
		s.BodyText = query.EngineDialectText(s.BodyText, opts)
	case *query.CreateViewStmt:
		s.RawSQL = normalized
	case *query.CreateMaterializedViewStmt:
		s.RawSQL = normalized
	case *query.CreateTriggerStmt:
		s.RawSQL = normalized
	case *query.CreateProcedureStmt:
		s.RawSQL = normalized
	}
}

// evictLRUEntry removes the least recently used entry from the cache
// Must be called with stmtMu.Lock() held

func (db *DB) evictLRUEntry() {
	tail := db.stmtLRU.removeTail()
	if tail != nil {
		delete(db.stmtCache, tail.sql)
	}
}

func (db *DB) acquireConnection(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("connection timeout: %w", err)
	}

	if db.connLimit <= 0 {
		// No connection limit
		db.activeConns.Add(1)
		if db.metrics != nil {
			db.metrics.ConnectionAcquired()
		}
		return nil
	}

	// Fast path: atomic increment if under limit.
	for {
		n := db.connCount.Load()
		if n >= db.connLimit {
			break
		}
		if db.connCount.CompareAndSwap(n, n+1) {
			db.activeConns.Add(1)
			if db.metrics != nil {
				db.metrics.ConnectionAcquired()
			}
			return nil
		}
	}

	// Slow path: block until a slot opens or context is cancelled.
	ch := make(chan struct{}, 1)
	db.connWaitMu.Lock()
	// Double-check under lock to prevent lost wakeups.
	if db.connCount.Load() < db.connLimit {
		db.connCount.Add(1)
		db.connWaitMu.Unlock()
		db.activeConns.Add(1)
		if db.metrics != nil {
			db.metrics.ConnectionAcquired()
		}
		return nil
	}
	db.connWaiters = append(db.connWaiters, ch)
	db.connWaitMu.Unlock()

	// Apply timeout if the caller context has no deadline.
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := db.options.ConnectionPool.ConnectionTimeout
		if timeout == 0 {
			timeout = 30 * time.Second
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	select {
	case <-ch:
		db.activeConns.Add(1)
		if db.metrics != nil {
			db.metrics.ConnectionAcquired()
		}
		return nil
	case <-ctx.Done():
		db.connWaitMu.Lock()
		found := false
		for i, w := range db.connWaiters {
			if w == ch {
				db.connWaiters = append(db.connWaiters[:i], db.connWaiters[i+1:]...)
				found = true
				break
			}
		}
		db.connWaitMu.Unlock()
		if !found {
			// A releaseConnection already popped this waiter and handed it a
			// slot (the buffered channel send always succeeds, even though we
			// timed out). Reclaim the slot so connCount is not leaked — without
			// this, every timeout-racing-handoff permanently burns a slot and
			// the limiter eventually wedges. Every pop is followed by exactly
			// one send, so this receive cannot block forever.
			<-ch
			db.releaseHandedOffSlot()
		}
		return fmt.Errorf("connection timeout: %w", ctx.Err())
	case <-db.shutdownCh:
		return ErrDatabaseClosed
	}
}

// ConnectionQueueDepth returns the number of callers waiting for a connection
// slot. It is a race-safe admission signal for production load shedding.
func (db *DB) ConnectionQueueDepth() int {
	if db == nil {
		return 0
	}
	db.connWaitMu.Lock()
	depth := len(db.connWaiters)
	db.connWaitMu.Unlock()
	return depth
}

// releaseHandedOffSlot returns a connection slot that releaseConnection handed
// to a waiter which then abandoned it (timeout). It passes the slot to the next
// waiter, or decrements connCount if none. It must NOT touch activeConns: the
// releasing side already decremented it and this waiter never incremented it.
func (db *DB) releaseHandedOffSlot() {
	db.connWaitMu.Lock()
	if len(db.connWaiters) > 0 {
		next := db.connWaiters[0]
		db.connWaiters = db.connWaiters[1:]
		db.connWaitMu.Unlock()
		next <- struct{}{} // buffered cap-1; hand the slot to the next waiter
		return
	}
	db.connWaitMu.Unlock()
	db.connCount.Add(-1)
}

// releaseConnection releases a connection slot, waking a waiter if any.
func (db *DB) releaseConnection() {
	if db.connLimit > 0 {
		db.connWaitMu.Lock()
		if len(db.connWaiters) > 0 {
			ch := db.connWaiters[0]
			db.connWaiters = db.connWaiters[1:]
			db.connWaitMu.Unlock()
			ch <- struct{}{}
			db.activeConns.Add(-1)
			if db.metrics != nil {
				db.metrics.ConnectionReleased()
			}
			return
		}
		db.connWaitMu.Unlock()
		db.connCount.Add(-1)
	}
	db.activeConns.Add(-1)
	if db.metrics != nil {
		db.metrics.ConnectionReleased()
	}
}

// runStatement does the common setup for Exec and Query: panic recovery,
// query timeout, connection acquire, db closed check, and statement parsing.
// It returns the execution context, parsed statement, and a release-connection
// func; if err is non-nil the caller should return immediately.
func (db *DB) runStatement(ctx context.Context, methodName, sql string, args ...interface{}) (_ context.Context, _ query.Statement, start time.Time, release func(), err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Apply default query timeout only if the caller did not already set one.
	if db.options.ConnectionPool.QueryTimeout > 0 {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, db.options.ConnectionPool.QueryTimeout)
			release = func() {
				cancel()
				db.releaseConnection()
			}
		} else {
			release = db.releaseConnection
		}
	} else {
		release = db.releaseConnection
	}

	// Acquire connection
	if acquireErr := db.acquireConnection(ctx); acquireErr != nil {
		return ctx, nil, time.Time{}, func() {}, acquireErr
	}

	var stmt query.Statement
	if err := func() error {
		db.mu.RLock()
		defer db.mu.RUnlock()
		if db.closed.Load() {
			return ErrDatabaseClosed
		}
		var parseErr error
		if stmt, parseErr = db.parseForSession(ctx, sql, args); parseErr != nil {
			return parseErr
		}
		if stmt, parseErr = db.bindTemporaryTables(ctx, stmt); parseErr != nil {
			return parseErr
		}
		// t PARTITION (p, ...) (partition_selection.go).
		if mentionsPartition(sql) {
			if stmt, parseErr = db.applyPartitionSelection(stmt); parseErr != nil {
				return parseErr
			}
		}
		stmt = db.applyAutoIsNull(ctx, sql, stmt) // sql_auto_is_null (auto_is_null.go)
		// Feed statement to index advisor for pattern analysis
		if db.indexAdvisor != nil && !db.indexAdvisorDisabled.Load() {
			db.indexAdvisor.Analyze(stmt)
		}
		return nil
	}(); err != nil {
		release()
		return ctx, nil, time.Time{}, func() {}, err
	}

	start = time.Now()
	return ctx, stmt, start, release, nil
}

// Exec executes a SQL statement without returning rows

func (db *DB) Exec(ctx context.Context, sql string, args ...interface{}) (result Result, err error) {
	digestStart := time.Now()
	defer func() {
		affected := uint64(0)
		if result.RowsAffected > 0 {
			affected = uint64(result.RowsAffected)
		}
		db.recordDigest(ctx, sql, digestStart, err, affected, 0)
	}()
	defer func() { err = db.qualifiedMissingTable(ctx, sql, err) }() // qualified_missing_table.go
	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			err = fmt.Errorf("internal error in Exec: %v", r)
			db.recordRecoveredPanic("Exec", r, stack)
		}
	}()
	// Trees dropped while the statement runs keep their pages until it
	// ends (tree_readers.go).
	defer db.enterTreeReader().leave()

	runCtx, stmt, start, release, execErr := db.runStatement(ctx, "Exec", sql, args...)
	if execErr != nil {
		if errors.Is(execErr, ErrDatabaseClosed) {
			return Result{}, execErr
		}
		if db.metrics != nil {
			db.metrics.RecordError()
		}
		return Result{}, execErr
	}
	defer release()

	db.status.countStatement(sessionFrom(runCtx), stmt, 1)
	defer func() { db.status.observe(time.Since(start)) }()
	defer func() {
		if err == nil {
			db.status.countRows(stmt, result)
		}
	}()
	// Metrics
	if db.metrics != nil {
		defer func() {
			duration := time.Since(start)
			db.metrics.RecordQuery(duration, duration > 100*time.Millisecond)
		}()
	}

	// Slow query logging (Exec passes rows affected to Log)
	if db.slowQueryLog != nil {
		defer func() {
			db.slowQueryLog.Log(sql, time.Since(start), result.RowsAffected, 0)
		}()
	}

	sess := sessionFrom(runCtx)
	// The statement's warnings and notes (diagnostics.go), kept per
	// session.
	collectWarnings := noWarnings
	if sess != nil {
		var releaseWarnings func()
		collectWarnings, releaseWarnings = catalog.BindWarnings()
		defer releaseWarnings()
		collectWarnings = withParseWarnings(sql, stmt, collectWarnings)
	}
	if sess != nil {
		wasActive := db.catalog.IsTransactionActive()
		defer func() { db.endAutocommitStatement(sess, stmt, wasActive, err) }()
	}
	var after func(context.Context) error
	if sess != nil {
		var done bool
		if done, after, err = db.sessionTxnPrologue(runCtx, sess, stmt); err != nil || done {
			if err == nil {
				// COMMIT without a transaction and the like: still a
				// statement, which clears the diagnostics area.
				sess.recordResult(stmt, Result{})
				sess.recordConditions(collectWarnings())
			}
			return Result{}, err
		}
	}
	if sess != nil && sess.updateSetIsSequential() {
		// A MySQL session: MySQL refuses a subquery reading the table the
		// statement changes (update_target_subquery.go).
		if t := targetTableInSubquery(stmt); t != "" {
			return Result{}, errTargetTableInSubquery(t)
		}
		if err := updateSetQualifierError(stmt); err != nil {
			return Result{}, err
		}
	}
	if sess != nil && sess.safeUpdatesOn() {
		// Before the statement is rewritten (ORDER BY/LIMIT to keys).
		if err := db.checkSafeUpdate(stmt); err != nil {
			return Result{}, err
		}
	}
	// LAST_INSERT_ID(expr) in the statement sets the last insert id
	// (catalog_last_insert_id.go).
	explicitID, endExplicitID := catalog.BindExplicitLastInsertID()
	defer endExplicitID()
	if drop, ok := stmt.(*query.DropDatabaseStmt); ok {
		result, err = db.dropDatabase(runCtx, drop)
	} else if del, ok := stmt.(*query.DeleteStmt); ok && del.Truncate && strings.HasPrefix(del.Table, "information_schema.") {
		err = db.truncatePerformanceSchema(runCtx, strings.TrimPrefix(del.Table, "information_schema."))
	} else if db.autocommitRetryable(stmt) {
		result, err = db.executeAutocommitWithRetry(runCtx, sql, stmt, args)
	} else {
		result, err = db.executeInTransaction(runCtx, sql, stmt, args)
	}
	if err == nil && after != nil {
		err = after(runCtx)
	}
	// TRUNCATE restarts AUTO_INCREMENT once its delete is committed (in an
	// explicit transaction it is only a DELETE).
	if del, ok := stmt.(*query.DeleteStmt); ok && err == nil && del.Truncate && !db.catalog.IsTransactionActive() {
		db.catalog.RestartAutoIncrement(del.Table)
	}
	if id, ok := explicitID(); ok && err == nil && result.LastInsertID == 0 {
		// A generated id wins over LAST_INSERT_ID(expr) in the same
		// statement, as MySQL's THD::cleanup_after_query keeps it
		// (INSERT ... ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)
		// that also inserted rows).
		result.LastInsertID = id
	}
	if sess != nil && err == nil {
		sess.recordResult(stmt, result)
		if !readsDiagnostics(stmt) {
			sess.recordConditions(collectWarnings())
		} else {
			sess.noteDiagnosticsRead()
		}
	} else if sess != nil && !readsDiagnostics(stmt) {
		sess.recordFailureConditions(collectWarnings())
	}
	return result, err
}

// Query executes a SQL query and returns rows

func (db *DB) Query(ctx context.Context, sql string, args ...interface{}) (rows *Rows, err error) {
	digestStart := time.Now()
	defer func() {
		sent := uint64(0)
		if err == nil && rows != nil {
			sent = uint64(rows.rowCount())
		}
		db.recordDigest(ctx, sql, digestStart, err, 0, sent)
	}()
	defer func() { err = db.qualifiedMissingTable(ctx, sql, err) }() // qualified_missing_table.go
	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			err = fmt.Errorf("internal error in Query: %v", r)
			db.recordRecoveredPanic("Query", r, stack)
		}
	}()
	// Trees dropped while the statement runs keep their pages until it
	// ends (tree_readers.go).
	defer db.enterTreeReader().leave()

	runCtx, stmt, start, release, execErr := db.runStatement(ctx, "Query", sql, args...)
	if execErr != nil {
		if errors.Is(execErr, ErrDatabaseClosed) {
			return nil, execErr
		}
		if db.metrics != nil {
			db.metrics.RecordError()
		}
		return nil, execErr
	}
	defer release()

	defer func() { db.status.observe(time.Since(start)) }()
	// Metrics
	if db.metrics != nil {
		defer func() {
			duration := time.Since(start)
			db.metrics.RecordQuery(duration, duration > 100*time.Millisecond)
		}()
	}

	// Slow query logging (Query passes rowsAffected=0)
	if db.slowQueryLog != nil {
		defer func() {
			db.slowQueryLog.Log(sql, time.Since(start), 0, 0)
		}()
	}

	collectWarnings := noWarnings
	if sessionFrom(runCtx) != nil {
		var releaseWarnings func()
		collectWarnings, releaseWarnings = catalog.BindWarnings()
		defer releaseWarnings()
		collectWarnings = withParseWarnings(sql, stmt, collectWarnings)
		// A failing query's warnings stay ahead of its error (RecordError);
		// a statement that is no query runs again through Exec.
		defer func() {
			if sess := sessionFrom(runCtx); sess != nil && err != nil && !errors.Is(err, errNotAQuery) && !readsDiagnostics(stmt) {
				sess.recordFailureConditions(collectWarnings())
			}
		}()
	}
	if sess := sessionFrom(runCtx); sess != nil {
		wasActive := db.catalog.IsTransactionActive()
		defer func() { db.endAutocommitStatement(sess, stmt, wasActive, err) }()
	}
	if sess := sessionFrom(runCtx); sess != nil {
		// The after step only concerns SET, which is not a query (callers
		// fall back to Exec, which runs the prologue again).
		done, _, perr := db.sessionTxnPrologue(runCtx, sess, stmt)
		if perr != nil {
			return nil, perr
		}
		if done {
			db.status.countStatement(sess, stmt, 1)
			sess.recordConditions(collectWarnings())
			return NewRows(nil, nil), nil
		}
	}
	queryCtx := runCtx
	limit := maxExecutionTime(sql, stmt, sessionFrom(runCtx))
	if limit > 0 {
		var cancel context.CancelFunc
		queryCtx, cancel = context.WithTimeout(runCtx, limit)
		defer cancel()
	}
	// Counted before it runs, so SHOW STATUS counts itself as MySQL's
	// does; a statement that is no query is taken back (the caller runs
	// it again through Exec, which counts).
	db.status.countStatement(sessionFrom(runCtx), stmt, 1)
	rows, err = db.query(queryCtx, sql, stmt, args)
	if err != nil && limit > 0 && errors.Is(queryCtx.Err(), context.DeadlineExceeded) && runCtx.Err() == nil {
		err = errMaxExecutionTime
	}
	if errors.Is(err, errNotAQuery) {
		db.status.countStatement(sessionFrom(runCtx), stmt, -1)
	}
	if err == nil {
		if sess := sessionFrom(runCtx); sess != nil {
			if err = db.recordFoundRows(runCtx, sess, stmt, args, rows); err != nil {
				return nil, err
			}
			switch stmt.(type) {
			case *query.CallProcedureStmt, *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt:
				// A CALL keeps its body's last count; DML with RETURNING
				// records its rows where it runs.
			default:
				// ROW_COUNT() after a statement returning rows (SELECT,
				// UNION, SHOW, ...) is -1, as in MySQL.
				sess.recordRowsReturned()
			}
			if n, limited := sess.sqlSelectLimit(); limited && !statementHasLimit(stmt) && len(rows.rows) > n {
				rows.rows = rows.rows[:n] // sql_select_limit, as if LIMIT n were written
			}
			if !readsDiagnostics(stmt) {
				sess.recordConditions(collectWarnings())
			} else {
				sess.noteDiagnosticsRead()
			}
		}
	}
	return rows, err
}

// recordFoundRows stores FOUND_ROWS() for the session: the number of rows
// a SELECT returned or, with SQL_CALC_FOUND_ROWS and a LIMIT or OFFSET,
// the number it would return without them (the query runs again without
// them, as MySQL counts them).
func (db *DB) recordFoundRows(ctx context.Context, sess *Session, stmt query.Statement, args []interface{}, rows *Rows) error {
	n := rows.rowCount()
	if sel, ok := stmt.(*query.SelectStmt); ok && sel.CalcFoundRows && (sel.Limit != nil || sel.Offset != nil) {
		all := *sel
		all.Limit, all.Offset = nil, nil
		full, err := db.query(ctx, "", &all, args)
		if err != nil {
			return err
		}
		n = int64(len(full.rows))
		_ = full.Close()
	}
	sess.recordFoundRows(n)
	return nil
}

// ErrNoRows is returned by Row.Scan when QueryRow finds no rows.
var ErrNoRows = errors.New("no rows in result set")

// QueryRow executes a SQL query and returns a single row

func (db *DB) QueryRow(ctx context.Context, sql string, args ...interface{}) *Row {
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return &Row{err: err}
	}

	if !rows.Next() {
		if err := rows.Close(); err != nil {
			return &Row{err: err}
		}
		return &Row{err: ErrNoRows}
	}

	return &Row{rows: rows}
}

// Tables returns a list of all table names in the database

// Begin starts a new transaction

func (db *DB) Begin(ctx context.Context) (*Tx, error) {
	return db.BeginWith(ctx, nil)
}

// BeginWith starts a new transaction with options

func (db *DB) BeginWith(ctx context.Context, opts *txn.Options) (*Tx, error) {
	if opts != nil && opts.Isolation == txn.Serializable {
		return nil, fmt.Errorf("%w: SERIALIZABLE requested", ErrIsolationNotSupported)
	}
	// A second registration would replace the current transaction. Check
	// before waiting for a connection the caller may itself be holding.
	if !db.closed.Load() && db.catalog != nil && db.catalog.CurrentTransactionID() != 0 {
		return nil, catalog.ErrGoroutineHasTransaction
	}
	// Acquire connection
	if err := db.acquireConnection(ctx); err != nil {
		return nil, err
	}

	if db.closed.Load() {
		db.releaseConnection()
		return nil, ErrDatabaseClosed
	}

	effectiveOpts := opts
	if db.options.CoreStorage.ReadOnly {
		copied := txn.DefaultOptions()
		if opts != nil {
			*copied = *opts
		}
		copied.ReadOnly = true
		effectiveOpts = copied
	}

	transaction := db.txnMgr.Begin(effectiveOpts)

	// Begin transaction in catalog for WAL logging.
	// Pass the engine's manager transaction so the catalog shares the same
	// txn state for MVCC conflict detection instead of creating a duplicate.
	db.catalog.BeginTransactionWithTxn(transaction.ID, transaction)

	if effectiveOpts != nil && effectiveOpts.Isolation == txn.RepeatableRead {
		// Its read view is taken at its first consistent read, as
		// InnoDB's (read_view.go), and its locking reads, UPDATEs and
		// DELETEs lock gaps (catalog_gap_locks.go).
		db.catalog.DeferTransactionSnapshot()
		db.catalog.SetTransactionGapLocks()
	}

	return acquireTx(db, transaction), nil
}

// AbortConnTransaction rolls back any transaction left open on the CALLING
// goroutine — e.g. when a server connection drops mid-transaction (after a wire
// BEGIN with no COMMIT/ROLLBACK). It is a no-op if no transaction is active.
// Transaction state is goroutine-local, so this must run on the connection's
// own handler goroutine. Without it, the abandoned transaction kept its locks
// (blocking the single writer) and pinned MVCC version pruning.
func (db *DB) AbortConnTransaction() {
	if db.closed.Load() || db.catalog == nil {
		return
	}
	if db.catalog.IsTransactionActive() {
		txnID := db.catalog.CurrentTransactionID()
		db.txnSchemaDDL.Delete(txnID)
		_ = db.catalog.RollbackTransaction()
		db.replTxnDiscard(txnID)
	}
}

// auditUser extracts the username from context for audit logging.

// statementHasLimit reports whether a top-level SELECT or set operation has
// its own LIMIT, which sql_select_limit does not override.
func statementHasLimit(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		return s.Limit != nil
	case *query.UnionStmt:
		return s.Limit != nil
	case *query.SelectStmtWithCTE:
		return s.Select == nil || s.Select.Limit != nil
	}
	return true // other statements (SHOW, CALL, ...) are not limited
}

// errMaxExecutionTime is MySQL's 3024: a SELECT ran past
// max_execution_time (the session's, or a MAX_EXECUTION_TIME hint).
var errMaxExecutionTime = errors.New("Query execution was interrupted, maximum statement execution time exceeded") //nolint:staticcheck // MySQL's message (3024)

// maxExecutionTimeHint matches SELECT /*+ ... MAX_EXECUTION_TIME(n) ... */.
var maxExecutionTimeHint = regexp.MustCompile(`(?is)^\s*(?:\(\s*)*SELECT\s*/\*\+[^*]*?\bMAX_EXECUTION_TIME\s*\(\s*(\d+)\s*\)`)

// maxExecutionTime is the time limit of a top-level SELECT: its
// MAX_EXECUTION_TIME(n) hint, else the session's max_execution_time
// (milliseconds; 0 is none). Other statements have none, as in MySQL.
func maxExecutionTime(sql string, stmt query.Statement, sess *Session) time.Duration {
	switch stmt.(type) {
	case *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE:
	default:
		return 0
	}
	if m := maxExecutionTimeHint.FindStringSubmatch(sql); m != nil {
		if n, err := strconv.ParseInt(m[1], 10, 64); err == nil && n > 0 {
			return time.Duration(n) * time.Millisecond
		}
	}
	if sess == nil {
		return 0
	}
	return sess.maxExecutionTime()
}
