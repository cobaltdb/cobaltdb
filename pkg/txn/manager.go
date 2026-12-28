package txn

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/metrics"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

var (
	ErrTxnCommitted     = errors.New("transaction already committed")
	ErrTxnAborted       = errors.New("transaction already aborted")
	ErrConflict         = errors.New("transaction conflict")
	ErrTxnNotFound      = errors.New("transaction not found")
	ErrDeadlockDetected = errors.New("deadlock detected")
	ErrTxnTimeout       = errors.New("transaction timeout")
	ErrReadOnlyTxn      = errors.New("read-only transaction cannot write")
	// ErrTxnCancelled is returned when a transaction's context was cancelled by
	// the caller (as opposed to expiring via deadline, which is ErrTxnTimeout).
	// It wraps context.Canceled so errors.Is(err, context.Canceled) works.
	ErrTxnCancelled = fmt.Errorf("transaction cancelled: %w", context.Canceled)
)

const maxTxnWALRecordDataBytes = storage.WALMaxRecordDataSize

func txnWALRecordDataLen(keyLen, valueLen int) (int, error) {
	if keyLen < 0 {
		return 0, fmt.Errorf("WAL key length must be non-negative: %d", keyLen)
	}
	if valueLen < 0 {
		return 0, fmt.Errorf("WAL value length must be non-negative: %d", valueLen)
	}
	if keyLen > maxTxnWALRecordDataBytes-4 {
		return 0, fmt.Errorf("WAL record data size exceeds maximum (%d bytes): key length %d",
			maxTxnWALRecordDataBytes, keyLen)
	}
	if valueLen > maxTxnWALRecordDataBytes-4-keyLen {
		return 0, fmt.Errorf("WAL record data size exceeds maximum (%d bytes): key length %d, value length %d",
			maxTxnWALRecordDataBytes, keyLen, valueLen)
	}
	return 4 + keyLen + valueLen, nil
}

// walDataPool reuses small byte buffers for the WAL fast path, eliminating
// one heap allocation per single-write transaction commit.
var walDataPool = sync.Pool{
	New: func() interface{} {
		b := make([]byte, 256)
		return &b
	},
}

// IsolationLevel represents transaction isolation levels
type IsolationLevel uint8

// Despite its name, SnapshotIsolation does NOT give reads a snapshot: reads
// see the latest committed data (non-repeatable reads are possible). What it
// adds over ReadCommitted is commit-time write-conflict detection on the read
// set, which prevents lost updates. Serializable is not implemented; the
// engine refuses transactions that request it (engine.ErrIsolationNotSupported).
const (
	ReadCommitted     IsolationLevel = 0x01
	SnapshotIsolation IsolationLevel = 0x02 // Default: read committed + lost-update prevention
	Serializable      IsolationLevel = 0x03
	RepeatableRead    IsolationLevel = 0x04 // Consistent MVCC read snapshot across SELECTs in transaction
)

// TxnState represents transaction states
type TxnState uint8

const (
	TxnActive    TxnState = 0x01
	TxnCommitted TxnState = 0x02
	TxnAborted   TxnState = 0x03
)

// Options contains transaction options
type Options struct {
	Isolation       IsolationLevel
	ReadOnly        bool
	Timeout         time.Duration // Transaction timeout (0 = no timeout)
	LockWaitTimeout time.Duration // Max time to wait for a lock (0 = default 5s)
}

// defaultOptions is the shared read-only default configuration.
// Manager.Begin/BeginWithContext use it directly when opts is nil,
// avoiding a heap allocation on every transaction start.
var defaultOptions = Options{
	Isolation:       SnapshotIsolation,
	ReadOnly:        false,
	Timeout:         0,               // No default timeout
	LockWaitTimeout: 5 * time.Second, // 5 second lock wait timeout
}

// DefaultOptions returns a newly allocated copy of the default transaction
// options for callers that need to mutate the result.
func DefaultOptions() *Options {
	cp := defaultOptions
	return &cp
}

// WriteKey is a composite key that avoids string concatenation allocations.
type WriteKey struct {
	TreeName string
	Key      string
}

// Transaction represents a database transaction
type Transaction struct {
	ID        uint64
	State     TxnState
	Isolation IsolationLevel
	ReadOnly  bool
	// TemporaryWritesOnly lets a read-only transaction commit writes
	// that all go to temporary tables, which MySQL allows (set by the
	// catalog at COMMIT).
	TemporaryWritesOnly bool
	StartTS             uint64
	ReadSet             map[WriteKey]uint64 // key → version read
	WriteSet            map[WriteKey][]byte // key → new value (buffered writes)
	// writeSource, when set, gives the writes COMMIT logs and publishes
	// in place of WriteSet (SetWriteSource); readSource the read versions
	// it validates in place of ReadSet (SetReadSource).
	writeSource WriteSource
	readSource  ReadSource
	mu          sync.Mutex
	manager     *Manager

	// Deadlock detection and timeout fields
	ctx        context.Context    // Transaction context for timeout/cancellation
	cancel     context.CancelFunc // Cancel function for cleanup
	waitingFor uint64             // Transaction ID this txn is waiting for (deadlock detection)
	locksHeld  map[string]bool    // Keys this transaction currently holds locks on

	// beginSeq is the value of Manager.commitSeq observed when this transaction
	// began. Any version with commitSeq <= beginSeq was committed before this
	// transaction started, so a read of that key by this transaction records a
	// readVersion >= that version and can never conflict on it. pruneVersions
	// uses the minimum beginSeq across active transactions as its watermark.
	beginSeq uint64

	// lockWaitTimeout is the default lock wait applied by AcquireLockMode when
	// the caller passes timeout <= 0. Copied from Options at Begin.
	lockWaitTimeout time.Duration
}

// SetWaitingFor sets which transaction this one is waiting for (deadlock detection)
func (t *Transaction) SetWaitingFor(txnID uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.waitingFor = txnID
}

// setWaitingForID sets the wait-for edge only if the transaction still has the
// expected ID. Transactions are recycled through a sync.Pool, so a stale
// pointer may refer to a different (re-begun) transaction; the ID check
// prevents corrupting the new incarnation's deadlock-detection state.
func (t *Transaction) setWaitingForID(expectID, txnID uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ID != expectID {
		return
	}
	t.waitingFor = txnID
}

// GetWaitingFor returns which transaction this one is waiting for
func (t *Transaction) GetWaitingFor() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.waitingFor
}

// AddLockHeld records that this transaction holds a lock on a key
func (t *Transaction) AddLockHeld(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.locksHeld == nil {
		t.locksHeld = make(map[string]bool)
	}
	t.locksHeld[key] = true
}

// AddLockHeldIfActive records a lock only while the transaction is still active.
func (t *Transaction) AddLockHeldIfActive(key string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.addLockHeldIfActiveLocked(key)
}

// addLockHeldIfActiveID records a lock only while the transaction is still
// active AND still has the expected ID. Because transactions are recycled via
// a sync.Pool, a pointer captured before a wait can refer to a different,
// newer transaction by the time the lock is granted; without the ID check a
// lock could be recorded against (and a lock-table entry granted to) a dead
// transaction ID, orphaning the entry forever.
func (t *Transaction) addLockHeldIfActiveID(expectID uint64, key string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ID != expectID {
		return ErrTxnNotFound
	}
	return t.addLockHeldIfActiveLocked(key)
}

func (t *Transaction) addLockHeldIfActiveLocked(key string) error {
	switch t.State {
	case TxnActive:
	case TxnCommitted:
		return ErrTxnCommitted
	case TxnAborted:
		return ErrTxnAborted
	default:
		return ErrTxnNotFound
	}
	if t.locksHeld == nil {
		t.locksHeld = make(map[string]bool)
	}
	t.locksHeld[key] = true
	return nil
}

// RemoveLockHeld removes a lock record
func (t *Transaction) RemoveLockHeld(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.locksHeld, key)
}

// removeLockHeldIfID removes a lock record only if the transaction still has
// the expected ID (guards against sync.Pool recycling, see addLockHeldIfActiveID).
func (t *Transaction) removeLockHeldIfID(expectID uint64, key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ID != expectID {
		return
	}
	delete(t.locksHeld, key)
}

// GetLocksHeld returns all keys this transaction holds locks on
func (t *Transaction) GetLocksHeld() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	keys := make([]string, 0, len(t.locksHeld))
	for k := range t.locksHeld {
		keys = append(keys, k)
	}
	return keys
}

// Context returns the transaction context (for timeout/cancellation)
func (t *Transaction) Context() context.Context {
	return t.ctx
}

// IsTimedOut returns true if the transaction has exceeded its timeout
func (t *Transaction) IsTimedOut() bool {
	if t.ctx == nil {
		return false
	}
	return t.ctx.Err() != nil
}

// activeStateErrorForID returns nil if the transaction is active and still has
// the expected ID. A mismatched ID means the *Transaction was recycled through
// the sync.Pool and now belongs to a different logical transaction, so the
// original transaction is gone (ErrTxnNotFound).
func (t *Transaction) activeStateErrorForID(expectID uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.ID != expectID {
		return ErrTxnNotFound
	}
	switch t.State {
	case TxnActive:
		return nil
	case TxnCommitted:
		return ErrTxnCommitted
	case TxnAborted:
		return ErrTxnAborted
	default:
		return ErrTxnNotFound
	}
}

// Commit commits the transaction
func (t *Transaction) Commit() error {
	wait, err := t.CommitDeferred()
	if err != nil {
		return err
	}
	return wait()
}

// CommitDeferred commits like Commit but returns once the commit records
// are in the WAL, before they are durable: wait blocks until they are and
// reports a failed sync. Callers hold their commit locks across
// CommitDeferred and the apply, and call wait after releasing them, so a
// commit does not hold locks through an fsync. wait is never nil.
func (t *Transaction) CommitDeferred() (wait func() error, err error) {
	wait, err = t.commit()
	if wait == nil {
		wait = noWait
	}
	return wait, err
}

func noWait() error { return nil }

func (t *Transaction) commit() (func() error, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.State == TxnCommitted {
		return nil, ErrTxnCommitted
	}
	if t.State == TxnAborted {
		return nil, ErrTxnAborted
	}

	// Check for timeout / cancellation. Deadline expiry is a timeout; explicit
	// caller cancellation is reported distinctly so callers can tell "the
	// transaction ran too long" apart from "I cancelled it".
	if t.ctx != nil {
		ctxErr := t.ctx.Err()
		if ctxErr == nil {
			// A passed deadline is a timeout even before the context's
			// timer has fired (under load it fires late, and the
			// expired transaction committed).
			if dl, ok := t.ctx.Deadline(); ok && !time.Now().Before(dl) {
				ctxErr = context.DeadlineExceeded
			}
		}
		if ctxErr != nil {
			_ = t.rollbackLocked()
			if errors.Is(ctxErr, context.DeadlineExceeded) {
				metrics.GetTransactionMetrics().RecordTxnTimeout()
				return nil, ErrTxnTimeout
			}
			return nil, ErrTxnCancelled
		}
	}

	startTime := time.Now()

	// Apply writes atomically with conflict detection so no transaction
	// can sneak in between the read-check and the write.
	wait, err := t.manager.commitWithConflictDetection(t)
	if err != nil {
		// The transaction is active here, so rollbackLocked cannot fail: its only
		// error case is an already-committed transaction, rejected above.
		_ = t.rollbackLocked()
		return nil, err
	}

	t.State = TxnCommitted

	// Release all locks held by this transaction using the key list available
	// under the already-held t.mu. Calling ReleaseAllLocks(t.ID) here would not
	// work: it looks the transaction up in the active set (already racy once we
	// removeActive below) and its found-path calls GetLocksHeld, which would
	// self-deadlock on t.mu. The old code always fell through to ReleaseAllLocks'
	// O(entire-lock-table) fallback scan on every commit.
	if len(t.locksHeld) > 0 {
		locks := make([]string, 0, len(t.locksHeld))
		for k := range t.locksHeld {
			locks = append(locks, k)
		}
		clear(t.locksHeld)
		t.manager.releaseLockEntries(t.ID, locks)
	}

	t.manager.removeActive(t.ID)

	// Cancel context to release resources
	if t.cancel != nil {
		t.cancel()
	}

	// Record metrics
	recordTxnCommitMetrics(time.Since(startTime))

	// Periodically prune versions map to prevent unbounded memory growth
	if t.manager.commitCount.Add(1)%1000 == 0 {
		t.manager.pruneVersions()
	}

	return wait, nil
}

func recordTxnCommitMetrics(duration time.Duration) {
	metrics.GetTransactionMetrics().RecordTxnCommit(duration)
	if duration > time.Second {
		metrics.GetTransactionMetrics().RecordLongRunningTxn()
	}
}

// Rollback rolls back the transaction
func (t *Transaction) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.rollbackLocked()
}

// rollbackLocked performs rollback while caller already holds t.mu
func (t *Transaction) rollbackLocked() error {
	if t.State == TxnCommitted {
		return ErrTxnCommitted
	}
	if t.State == TxnAborted {
		return nil // Already aborted
	}

	// Get locks and manager reference before clearing state
	locks := make([]string, 0, len(t.locksHeld))
	for k := range t.locksHeld {
		locks = append(locks, k)
	}
	clear(t.locksHeld)
	mgr := t.manager

	t.State = TxnAborted
	// Clear maps so the backing storage can be reused by sync.Pool.
	clear(t.WriteSet)
	clear(t.ReadSet)
	t.writeSource = nil
	t.readSource = nil

	// Release all locks under a single lockMu acquisition. releaseLockEntries
	// acquires lockMu internally and never touches t.mu, so it is safe to call
	// with t.mu held (the global lock order is t.mu → lockMu; no code path
	// acquires t.mu while holding lockMu).
	if len(locks) > 0 {
		mgr.releaseLockEntries(t.ID, locks)
	}

	mgr.removeActive(t.ID)

	// Cancel context to release resources
	if t.cancel != nil {
		t.cancel()
	}

	// Record metrics
	metrics.GetTransactionMetrics().RecordTxnAbort()

	return nil
}

// Recycle returns the transaction to its Manager's sync.Pool for reuse.
// It is safe to call multiple times — subsequent calls are no-ops.
func (t *Transaction) Recycle() {
	if t.manager != nil {
		t.manager.RecycleTxn(t)
	}
}

// GetReadVersion returns the version read for a key
func (t *Transaction) GetReadVersion(treeName, key string) (uint64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	var wk WriteKey
	wk.TreeName = treeName
	wk.Key = key
	v, ok := t.ReadSet[wk]
	return v, ok
}

// SetReadVersion records a read version for a key
func (t *Transaction) SetReadVersion(treeName, key string, version uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.ReadSet == nil {
		t.ReadSet = make(map[WriteKey]uint64)
	}
	var wk WriteKey
	wk.TreeName = treeName
	wk.Key = key
	t.ReadSet[wk] = version
}

// DropRead forgets the read version of a key (a statement that read it
// was rolled back; a re-run records it again).
func (t *Transaction) DropRead(treeName, key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.ReadSet, WriteKey{TreeName: treeName, Key: key})
}

// GetWrite returns the buffered write for a key
func (t *Transaction) GetWrite(treeName, key string) ([]byte, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	var wk WriteKey
	wk.TreeName = treeName
	wk.Key = key
	v, ok := t.WriteSet[wk]
	return cloneBytes(v), ok
}

// SetWrite buffers a write for a key
func (t *Transaction) SetWrite(treeName, key string, value []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.WriteSet == nil {
		t.WriteSet = make(map[WriteKey][]byte)
	}
	var wk WriteKey
	wk.TreeName = treeName
	wk.Key = key
	t.WriteSet[wk] = cloneBytes(value)
}

// SetWriteNoCopy is SetWrite without the copy of value: the caller
// guarantees value is not modified until the transaction ends (the
// catalog's buffered INSERT rows, encoded into blocks a transaction never
// rewrites). A large transaction held every row twice.
func (t *Transaction) SetWriteNoCopy(treeName, key string, value []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.WriteSet == nil {
		t.WriteSet = make(map[WriteKey][]byte)
	}
	t.WriteSet[WriteKey{TreeName: treeName, Key: key}] = value
}

// WriteSource gives a transaction's writes, each key's last value, at
// COMMIT in place of WriteSet: a caller that keeps them itself (the
// catalog's pending writes) need not copy every write into WriteSet, which
// cost ~130 bytes a row of a large transaction (an UPDATE's values were
// cloned as well).
type WriteSource interface {
	WriteCount() int
	EachWrite(fn func(treeName, key string, value []byte) bool)
}

// SetWriteSource makes src the transaction's writes for COMMIT; WriteSet
// is then not read.
func (t *Transaction) SetWriteSource(src WriteSource) {
	t.mu.Lock()
	t.writeSource = src
	t.mu.Unlock()
}

// writeCount is the number of keys COMMIT writes.
func (t *Transaction) writeCount() int {
	if t.writeSource != nil {
		return t.writeSource.WriteCount()
	}
	return len(t.WriteSet)
}

// eachWrite calls fn with each key COMMIT writes and its value, until fn
// returns false.
func (t *Transaction) eachWrite(fn func(wk WriteKey, value []byte) bool) {
	if t.writeSource != nil {
		t.writeSource.EachWrite(func(treeName, key string, value []byte) bool {
			return fn(WriteKey{TreeName: treeName, Key: key}, value)
		})
		return
	}
	for wk, v := range t.WriteSet {
		if !fn(wk, v) {
			return
		}
	}
}

// ReadSource gives the versions a transaction read at COMMIT in place of
// ReadSet (the catalog keeps them with its read signatures).
type ReadSource interface {
	ReadCount() int
	EachRead(fn func(treeName, key string, version uint64) bool)
}

// SetReadSource makes src the transaction's read versions for COMMIT;
// ReadSet is then not read.
func (t *Transaction) SetReadSource(src ReadSource) {
	t.mu.Lock()
	t.readSource = src
	t.mu.Unlock()
}

// readCount is the number of read versions COMMIT validates.
func (t *Transaction) readCount() int {
	if t.readSource != nil {
		return t.readSource.ReadCount()
	}
	return len(t.ReadSet)
}

// eachRead calls fn with each key read and its version, until fn returns
// false.
func (t *Transaction) eachRead(fn func(wk WriteKey, version uint64) bool) {
	if t.readSource != nil {
		t.readSource.EachRead(func(treeName, key string, version uint64) bool {
			return fn(WriteKey{TreeName: treeName, Key: key}, version)
		})
		return
	}
	for wk, v := range t.ReadSet {
		if !fn(wk, v) {
			return
		}
	}
}

// ReplaceWrites makes writes (key -> last value) the transaction's whole
// WriteSet; the values are cloned.
func (t *Transaction) ReplaceWrites(writes map[WriteKey][]byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ws := make(map[WriteKey][]byte, len(writes))
	for wk, v := range writes {
		ws[wk] = cloneBytes(v)
	}
	t.WriteSet = ws
}

// RemoveWrite drops a buffered write from the WriteSet. Used by savepoint
// rollback so a key written only after the savepoint is not WAL-logged or
// version-published at commit (otherwise a rolled-back row would resurrect on
// crash recovery).
func (t *Transaction) RemoveWrite(treeName, key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.WriteSet == nil {
		return
	}
	delete(t.WriteSet, WriteKey{TreeName: treeName, Key: key})
}

const numVersionShards = 256
const numActiveShards = 64

type versionShard struct {
	mu       sync.Mutex
	versions map[WriteKey]uint64
	// peak is the most entries versions held since it was made: a map
	// keeps its buckets when entries are deleted, so pruneVersions makes a
	// new one once few of them are left.
	peak int
}

type activeShard struct {
	sync.RWMutex
	m map[uint64]*Transaction
}

func activeShardIdx(id uint64) int {
	return int(id & (numActiveShards - 1))
}

func (m *Manager) activeTxn(txnID uint64) (*Transaction, bool) {
	shard := activeShardIdx(txnID)
	m.activeShards[shard].RLock()
	txn, exists := m.activeShards[shard].m[txnID]
	m.activeShards[shard].RUnlock()
	return txn, exists
}

// versionShardIdx returns a deterministic shard index for the given treeName+key
// without allocating. It implements FNV-1a 32-bit inline.
func versionShardIdx(treeName, key string) int {
	var h uint32 = 2166136261
	for i := 0; i < len(treeName); i++ {
		h ^= uint32(treeName[i])
		h *= 16777619
	}
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return int(h & 0xFF)
}

// Manager manages all transactions
type Manager struct {
	counter       uint64 // atomic, monotonic transaction IDs
	commitSeq     uint64 // atomic, monotonic commit sequence numbers (used for versions)
	activeShards  [numActiveShards]activeShard
	versionShards [numVersionShards]versionShard
	versionStore  *VersionStore // MVCC version chain storage
	commitCount   atomic.Int64
	wal           interface{} // WAL

	// Deadlock detection
	deadlockCheckInterval time.Duration
	stopDeadlockDetector  chan struct{}
	deadlockDetectorOnce  sync.Once
	stopOnce              sync.Once

	// Lock management for deadlock detection
	lockEntries map[string]*lockEntry // key → lock state (shared + exclusive)
	lockMu      sync.RWMutex

	// Transaction recycling pool to eliminate per-txn heap allocations.
	txnPool sync.Pool
}

type lockEntry struct {
	shared    map[uint64]bool // txnIDs holding shared locks
	exclusive uint64          // txnID holding exclusive lock (0 if none)
}

// NewManager creates a new transaction manager
func NewManager(wal interface{}) *Manager {
	m := &Manager{
		versionStore:          NewVersionStore(),
		wal:                   wal,
		deadlockCheckInterval: 100 * time.Millisecond, // Check every 100ms
		stopDeadlockDetector:  make(chan struct{}),
		lockEntries:           make(map[string]*lockEntry),
	}
	for i := range m.versionShards {
		m.versionShards[i].versions = make(map[WriteKey]uint64, 128)
	}
	for i := range m.activeShards {
		m.activeShards[i].m = make(map[uint64]*Transaction, 64)
	}
	return m
}

// Start starts the deadlock detector background goroutine
func (m *Manager) Start() {
	m.deadlockDetectorOnce.Do(func() {
		go m.deadlockDetector()
	})
}

// Stop stops the deadlock detector
func (m *Manager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopDeadlockDetector)
	})
}

// deadlockDetector runs periodically to detect and resolve deadlocks
func (m *Manager) deadlockDetector() {
	ticker := time.NewTicker(m.deadlockCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.checkForDeadlocks()
		case <-m.stopDeadlockDetector:
			return
		}
	}
}

// checkForDeadlocks detects cycles in the wait-for graph and aborts transactions to break them
func (m *Manager) checkForDeadlocks() {
	// Snapshot active transaction pointers under the shard locks, but read the
	// t.mu-guarded waiting state only AFTER releasing the shard lock. Holding a
	// shard RLock while acquiring t.mu deadlocks against Commit/rollbackLocked,
	// which hold t.mu while calling removeActive (shard write lock).
	activeTxns := make(map[uint64]*Transaction)
	for i := range m.activeShards {
		m.activeShards[i].RLock()
		for id, txn := range m.activeShards[i].m {
			activeTxns[id] = txn
		}
		m.activeShards[i].RUnlock()
	}

	waitingMap := make(map[uint64]uint64, len(activeTxns))
	for id, txn := range activeTxns {
		// Validate the ID under t.mu: the pointer may have been recycled through
		// the sync.Pool between the snapshot and this read.
		txn.mu.Lock()
		w := txn.waitingFor
		if txn.ID != id {
			w = 0
		}
		txn.mu.Unlock()
		waitingMap[id] = w
	}

	// Find a cycle in the wait-for graph and break it by aborting the youngest
	// transaction on the cycle. Only one deadlock is resolved per pass.
	if cycle := findWaitCycle(waitingMap); len(cycle) > 0 {
		m.resolveDeadlock(cycle, activeTxns)
	}
}

// findWaitCycle returns the transaction IDs that form a cycle in the wait-for
// graph (txn -> the txn it is blocked on), or nil if there is none. Only nodes
// that lie ON the cycle are returned: transactions on a path leading INTO the
// cycle are excluded, so resolveDeadlock always picks a victim that is actually
// part of the deadlock. A waiting target of 0 means "not waiting" (a root).
func findWaitCycle(waitingMap map[uint64]uint64) []uint64 {
	visited := make(map[uint64]bool)
	recStack := make(map[uint64]bool)
	var cycle []uint64

	var dfs func(uint64) bool
	dfs = func(txnID uint64) bool {
		visited[txnID] = true
		recStack[txnID] = true

		if waitingFor := waitingMap[txnID]; waitingFor != 0 {
			if !visited[waitingFor] {
				if dfs(waitingFor) {
					return true
				}
			} else if recStack[waitingFor] {
				// The back-edge txnID -> waitingFor closes a cycle. waitingFor is an
				// ancestor on the current DFS path, so walking waitingMap from
				// waitingFor reaches txnID again; those nodes are exactly the cycle.
				cycle = cycle[:0]
				for n := waitingFor; ; n = waitingMap[n] {
					cycle = append(cycle, n)
					if n == txnID {
						return true
					}
				}
			}
		}

		recStack[txnID] = false
		return false
	}

	for txnID := range waitingMap {
		if !visited[txnID] {
			if dfs(txnID) {
				return cycle
			}
		}
	}
	return nil
}

// resolveDeadlock aborts the youngest transaction in the cycle
func (m *Manager) resolveDeadlock(cycle []uint64, activeTxns map[uint64]*Transaction) {
	if len(cycle) == 0 {
		return
	}

	// Record deadlock detection
	metrics.GetTransactionMetrics().RecordDeadlock()

	// Find the youngest transaction (highest ID) to abort
	var victimID uint64 = 0
	var maxStartTS uint64 = 0

	for _, txnID := range cycle {
		if txn, ok := activeTxns[txnID]; ok {
			txn.mu.Lock()
			startTS := txn.StartTS
			// Guard against sync.Pool recycling: the snapshot pointer may now
			// belong to a different (newer) transaction.
			if txn.ID != txnID {
				startTS = 0
			}
			txn.mu.Unlock()
			if startTS > maxStartTS {
				maxStartTS = startTS
				victimID = txnID
			}
		}
	}

	if victimID != 0 {
		// Re-fetch by ID from the active set rather than trusting the snapshot
		// pointer, then re-validate ID and state under t.mu before aborting.
		// A stale recycled pointer would otherwise abort an unrelated, newer
		// transaction (sync.Pool ABA).
		if victim, ok := m.activeTxn(victimID); ok {
			victim.mu.Lock()
			if victim.ID == victimID && victim.State == TxnActive {
				victim.waitingFor = 0       // Clear waiting state
				_ = victim.rollbackLocked() // Abort the victim
			}
			victim.mu.Unlock()
		}
	}
}

// AcquireLock acquires an exclusive lock (backward compatible).
func (m *Manager) AcquireLock(txnID uint64, key string, timeout time.Duration) error {
	return m.AcquireLockMode(txnID, key, LockExclusive, timeout)
}

// AcquireLockMode acquires a lock in the specified mode (shared or exclusive).
// A timeout <= 0 means "use the transaction's configured LockWaitTimeout"
// (Options.LockWaitTimeout, default 5s) — it does NOT mean fail immediately.
func validateLockWaiter(txn *Transaction, txnID uint64) error {
	if err := txn.activeStateErrorForID(txnID); err != nil {
		txn.setWaitingForID(txnID, 0)
		return err
	}
	return nil
}

func (m *Manager) recordGrantedLock(txn *Transaction, txnID uint64, key string) error {
	if err := txn.addLockHeldIfActiveID(txnID, key); err != nil {
		m.ReleaseLock(txnID, key)
		return err
	}
	return nil
}

func (m *Manager) AcquireLockMode(txnID uint64, key string, mode LockMode, timeout time.Duration) error {
	txn, exists := m.activeTxn(txnID)
	if !exists {
		return ErrTxnNotFound
	}
	if txn.IsTimedOut() {
		if errors.Is(txn.Context().Err(), context.Canceled) {
			return ErrTxnCancelled
		}
		return ErrTxnTimeout
	}

	if timeout <= 0 {
		// lockWaitTimeout is immutable after Begin; the activeTxn lookup above
		// provides the happens-before edge for reading it here.
		timeout = txn.lockWaitTimeout
		if timeout <= 0 {
			timeout = defaultOptions.LockWaitTimeout
		}
	}

	m.lockMu.Lock()

	entry := m.lockEntries[key]
	if entry == nil {
		entry = &lockEntry{shared: make(map[uint64]bool)}
		m.lockEntries[key] = entry
	}

	// Check if we can acquire immediately
	canAcquire := false
	switch mode {
	case LockShared:
		// Shared lock: allowed if no exclusive lock, or we hold the exclusive lock
		if entry.exclusive == 0 || entry.exclusive == txnID {
			canAcquire = true
		}
	case LockExclusive:
		// Exclusive lock: allowed if no holders, or we already hold exclusive
		if entry.exclusive == txnID {
			canAcquire = true
		} else if entry.exclusive == 0 && len(entry.shared) == 0 {
			canAcquire = true
		} else if len(entry.shared) == 1 && entry.shared[txnID] {
			// Upgrade: we hold the only shared lock → exclusive
			canAcquire = true
		}
	}

	if canAcquire {
		switch mode {
		case LockShared:
			entry.shared[txnID] = true
		case LockExclusive:
			entry.exclusive = txnID
		}
		m.lockMu.Unlock()

		return m.recordGrantedLock(txn, txnID, key)
	}

	// Determine who is blocking us
	blockerID := lockEntryBlocker(entry, txnID)
	m.lockMu.Unlock()

	// The wait-for graph is guarded by per-transaction mutexes, not lockMu, so
	// this check (and SetWaitingFor below) must run after lockMu is released:
	// the global lock order is t.mu → lockMu (Commit and rollbackLocked hold
	// t.mu while releasing lock entries), and wouldCauseDeadlock acquires t.mu
	// of chain members. The check is advisory — the background deadlock
	// detector remains the backstop for edges formed after this point.
	if m.wouldCauseDeadlock(txnID, blockerID) {
		return ErrDeadlockDetected
	}

	// Wait for the lock with timeout
	if _, ok := m.activeTxn(blockerID); ok {
		txn.setWaitingForID(txnID, blockerID)
	}
	if err := validateLockWaiter(txn, txnID); err != nil {
		return err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var txnDone <-chan struct{}
	if ctx := txn.Context(); ctx != nil {
		txnDone = ctx.Done()
	}

	for {
		select {
		case <-txnDone:
			txn.setWaitingForID(txnID, 0)
			if errors.Is(txn.Context().Err(), context.Canceled) {
				return ErrTxnCancelled
			}
			return ErrTxnTimeout
		case <-timer.C:
			txn.setWaitingForID(txnID, 0)
			return fmt.Errorf("lock acquisition timeout")
		case <-ticker.C:
			if err := txn.activeStateErrorForID(txnID); err != nil {
				txn.setWaitingForID(txnID, 0)
				return err
			}
			m.lockMu.Lock()
			e := m.lockEntries[key]
			if e == nil {
				e = &lockEntry{shared: make(map[uint64]bool)}
				m.lockEntries[key] = e
			}
			// Re-check if we can acquire
			ok := false
			switch mode {
			case LockShared:
				if e.exclusive == 0 || e.exclusive == txnID {
					ok = true
				}
			case LockExclusive:
				if e.exclusive == txnID || (e.exclusive == 0 && len(e.shared) == 0) || (len(e.shared) == 1 && e.shared[txnID]) {
					ok = true
				}
			}
			if ok {
				switch mode {
				case LockShared:
					e.shared[txnID] = true
				case LockExclusive:
					e.exclusive = txnID
				}
				m.lockMu.Unlock()
				txn.setWaitingForID(txnID, 0)
				return m.recordGrantedLock(txn, txnID, key)
			}
			// Still blocked: refresh the wait-for edge. The blocker recorded at
			// wait entry may have committed/aborted, with a different transaction
			// now holding the lock; a stale edge makes the deadlock detector chase
			// the wrong node and miss real deadlocks.
			newBlocker := lockEntryBlocker(e, txnID)
			m.lockMu.Unlock()
			txn.setWaitingForID(txnID, newBlocker)
		}
	}
}

// lockEntryBlocker returns the ID of a transaction blocking txnID on the
// given lock entry: the exclusive holder if any, otherwise any shared holder
// other than txnID, otherwise 0. Caller must hold lockMu.
func lockEntryBlocker(entry *lockEntry, txnID uint64) uint64 {
	if entry.exclusive != 0 && entry.exclusive != txnID {
		return entry.exclusive
	}
	for id := range entry.shared {
		if id != txnID {
			return id
		}
	}
	return 0
}

// wouldCauseDeadlock checks if txnID waiting for ownerID would create a cycle
func (m *Manager) wouldCauseDeadlock(txnID, ownerID uint64) bool {
	visited := make(map[uint64]bool)
	current := ownerID

	for {
		if current == txnID {
			// Found a cycle back to the original transaction
			return true
		}
		if visited[current] {
			// Already visited this node, no cycle
			return false
		}
		visited[current] = true

		txn, exists := m.activeTxn(current)
		if !exists {
			return false
		}

		// Read the edge with an ID re-validation: the pointer may have been
		// recycled (sync.Pool) into a different transaction after the lookup.
		txn.mu.Lock()
		waitingFor := txn.waitingFor
		if txn.ID != current {
			waitingFor = 0
		}
		txn.mu.Unlock()
		if waitingFor == 0 {
			// End of chain
			return false
		}
		current = waitingFor
	}
}

// ReleaseLock releases a lock held by a transaction
func (m *Manager) ReleaseLock(txnID uint64, key string) {
	m.lockMu.Lock()

	entry := m.lockEntries[key]
	if entry == nil {
		m.lockMu.Unlock()
		return
	}

	released := false
	if entry.exclusive == txnID {
		entry.exclusive = 0
		released = true
	}
	if entry.shared[txnID] {
		delete(entry.shared, txnID)
		released = true
	}

	if released && entry.exclusive == 0 && len(entry.shared) == 0 {
		delete(m.lockEntries, key)
	}
	// Update the transaction's locksHeld map only after releasing lockMu:
	// acquiring t.mu while holding lockMu would invert the global lock order
	// (t.mu → lockMu, see Commit/rollbackLocked) and allow an ABBA deadlock.
	m.lockMu.Unlock()

	if released {
		if txn, exists := m.activeTxn(txnID); exists {
			txn.removeLockHeldIfID(txnID, key)
		}
	}
}

// ReleaseAllLocks releases all locks held by a transaction
func (m *Manager) ReleaseAllLocks(txnID uint64) {
	shard := activeShardIdx(txnID)
	m.activeShards[shard].RLock()
	txn, exists := m.activeShards[shard].m[txnID]
	m.activeShards[shard].RUnlock()

	if !exists {
		m.lockMu.Lock()
		for key, entry := range m.lockEntries {
			if entry.exclusive == txnID {
				entry.exclusive = 0
			}
			delete(entry.shared, txnID)
			if entry.exclusive == 0 && len(entry.shared) == 0 {
				delete(m.lockEntries, key)
			}
		}
		m.lockMu.Unlock()
		return
	}

	locks := txn.GetLocksHeld()
	for _, key := range locks {
		m.ReleaseLock(txnID, key)
	}
}

// releaseLockEntries releases the lock-table entries for txnID for the given
// keys under a single lockMu acquisition. It never touches a transaction's mu,
// so callers may hold t.mu (Commit / rollbackLocked do); the caller is
// responsible for clearing the transaction's own locksHeld map.
//
// This replaces the old releaseAllLocksUnderLock, whose contract said "caller
// must hold lockMu" but whose only caller never acquired it — mutating
// m.lockEntries unsynchronized against AcquireLockMode/ReleaseLock.
func (m *Manager) releaseLockEntries(txnID uint64, keys []string) {
	if len(keys) == 0 {
		return
	}
	m.lockMu.Lock()
	defer m.lockMu.Unlock()
	for _, key := range keys {
		entry := m.lockEntries[key]
		if entry == nil {
			continue
		}
		if entry.exclusive == txnID {
			entry.exclusive = 0
		}
		delete(entry.shared, txnID)
		if entry.exclusive == 0 && len(entry.shared) == 0 {
			delete(m.lockEntries, key)
		}
	}
}

// RecycleTxn resets a transaction and returns it to the pool for reuse.
func (m *Manager) RecycleTxn(txn *Transaction) {
	if txn == nil {
		return
	}

	txn.mu.Lock()
	if txn.manager == nil {
		txn.mu.Unlock()
		return
	}
	if txn.State == TxnActive {
		_ = txn.rollbackLocked()
	}

	// Fields that Begin overwrites are left as-is so that post-commit/rollback
	// state inspection in tests and callers remains valid.
	txn.manager = nil
	cancel := txn.cancel
	txn.cancel = nil
	txn.ctx = nil
	txn.waitingFor = 0
	if txn.locksHeld != nil {
		clear(txn.locksHeld)
	}
	if txn.ReadSet != nil {
		clear(txn.ReadSet)
	}
	if txn.WriteSet != nil {
		clear(txn.WriteSet)
	}
	txn.writeSource = nil
	txn.readSource = nil
	txn.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	m.txnPool.Put(txn)
}

// acquireTxn retrieves a pooled Transaction or allocates a new one.
func (m *Manager) acquireTxn() *Transaction {
	if v := m.txnPool.Get(); v != nil {
		return v.(*Transaction)
	}
	return &Transaction{
		// Pre-allocate maps with capacity 1 for the common single-read/write
		// case. This avoids a separate bucket allocation on first insert.
		ReadSet:  make(map[WriteKey]uint64, 1),
		WriteSet: make(map[WriteKey][]byte, 1),
	}
}

// Begin starts a new transaction
func (m *Manager) Begin(opts *Options) *Transaction {
	if opts == nil {
		opts = &defaultOptions
	}

	id := atomic.AddUint64(&m.counter, 1)

	// Create context with timeout if specified
	var cancel func()
	ctx := context.Background()
	if opts.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
	}

	txn := m.initTxn(id, ctx, cancel, opts)

	return txn
}

// initTxn initializes a (possibly pool-recycled) transaction and publishes it
// in the active set. Fields are set under txn.mu so that ID re-validation by
// holders of stale recycled pointers (see setWaitingForID and friends) is
// well-defined under the race detector.
func (m *Manager) initTxn(id uint64, ctx context.Context, cancel context.CancelFunc, opts *Options) *Transaction {
	txn := m.acquireTxn()
	txn.mu.Lock()
	txn.ID = id
	txn.State = TxnActive
	txn.Isolation = opts.Isolation
	txn.ReadOnly = opts.ReadOnly
	txn.StartTS = id
	// Snapshot base for pruneVersions' watermark; see Transaction.beginSeq.
	txn.beginSeq = atomic.LoadUint64(&m.commitSeq)
	txn.lockWaitTimeout = opts.LockWaitTimeout
	txn.manager = m
	txn.ctx = ctx
	txn.cancel = cancel
	txn.mu.Unlock()

	shard := activeShardIdx(id)
	m.activeShards[shard].Lock()
	m.activeShards[shard].m[id] = txn
	m.activeShards[shard].Unlock()

	metrics.GetTransactionMetrics().RecordTxnStart()

	return txn
}

// BeginWithContext starts a new transaction with a user-provided context
func (m *Manager) BeginWithContext(ctx context.Context, opts *Options) *Transaction {
	if opts == nil {
		opts = &defaultOptions
	}

	id := atomic.AddUint64(&m.counter, 1)

	// Use provided context, optionally with timeout
	var cancel func()
	if opts.Timeout > 0 {
		var c context.CancelFunc
		ctx, c = context.WithTimeout(ctx, opts.Timeout)
		cancel = c
	}

	return m.initTxn(id, ctx, cancel, opts)
}

// commitWithConflictDetection atomically checks for conflicts, durably writes
// the WAL, then publishes version state. WAL must succeed before versions are
// visible; otherwise a failed commit can leave stale conflict state behind.
// commitWithConflictDetection validates and logs txn under its version
// shard locks. The returned wait (nil when there is no WAL) blocks until
// the log records are durable; it is called after the locks are released.
func (m *Manager) commitWithConflictDetection(txn *Transaction) (func() error, error) {
	nWrites := txn.writeCount()
	if txn.ReadOnly && nWrites > 0 && !txn.TemporaryWritesOnly {
		return nil, ErrReadOnlyTxn
	}

	// Fast path: single-shard transaction (the common case for single-row
	// INSERT, UPDATE, DELETE). Avoids shard-array collection, sorting,
	// and multi-shard lock/unlock loops.
	if nWrites == 1 {
		var writeWk WriteKey
		txn.eachWrite(func(wk WriteKey, _ []byte) bool {
			writeWk = wk
			return false
		})
		shard := versionShardIdx(writeWk.TreeName, writeWk.Key)
		nReads := txn.readCount()

		if nReads == 0 {
			m.versionShards[shard].mu.Lock()
			wait, err := m.writeWALForCommit(txn)
			if err != nil {
				m.versionShards[shard].mu.Unlock()
				return nil, err
			}
			seq := atomic.AddUint64(&m.commitSeq, 1)
			vs := &m.versionShards[shard]
			vs.versions[writeWk] = seq
			if n := len(vs.versions); n > vs.peak {
				vs.peak = n
			}
			vs.mu.Unlock()
			return wait, nil
		}

		if nReads == 1 {
			var readWk WriteKey
			var readVersion uint64
			txn.eachRead(func(wk WriteKey, rv uint64) bool {
				readWk, readVersion = wk, rv
				return false
			})
			if readWk == writeWk {
				m.versionShards[shard].mu.Lock()
				if txn.Isolation >= SnapshotIsolation {
					currentVersion, exists := m.versionShards[shard].versions[readWk]
					if exists && currentVersion > readVersion {
						m.versionShards[shard].mu.Unlock()
						return nil, ErrConflict
					}
				}
				wait, err := m.writeWALForCommit(txn)
				if err != nil {
					m.versionShards[shard].mu.Unlock()
					return nil, err
				}
				seq := atomic.AddUint64(&m.commitSeq, 1)
				vs := &m.versionShards[shard]
				vs.versions[writeWk] = seq
				if n := len(vs.versions); n > vs.peak {
					vs.peak = n
				}
				vs.mu.Unlock()
				return wait, nil
			}
		}
	}

	// 1. Collect all version shards touched by this transaction.
	// Use a small stack array for the common case (1-2 shards) to avoid a
	// map allocation per commit. A large transaction touches every shard
	// (2,048 random keys miss one of 256 with probability ~0.1%), and
	// collecting them read all its writes once more, decoded from the
	// spill files: it locks them all instead.
	if nWrites >= lockAllVersionShardsMin {
		return m.commitLockingAllShards(txn, nWrites)
	}
	var shardArr [8]int
	var shardExtra []int
	shardCount := 0
	addShard := func(s int) {
		for i := 0; i < shardCount; i++ {
			if shardArr[i] == s {
				return
			}
		}
		for i := range shardExtra {
			if shardExtra[i] == s {
				return
			}
		}
		if shardCount < len(shardArr) {
			shardArr[shardCount] = s
			shardCount++
		} else {
			shardExtra = append(shardExtra, s)
		}
	}
	txn.eachRead(func(wk WriteKey, _ uint64) bool {
		addShard(versionShardIdx(wk.TreeName, wk.Key))
		return true
	})
	txn.eachWrite(func(wk WriteKey, _ []byte) bool {
		addShard(versionShardIdx(wk.TreeName, wk.Key))
		return true
	})
	var sorted []int
	if len(shardExtra) == 0 {
		sorted = shardArr[:shardCount]
	} else {
		sorted = make([]int, 0, shardCount+len(shardExtra))
		sorted = append(sorted, shardArr[:shardCount]...)
		sorted = append(sorted, shardExtra...)
	}
	sort.Ints(sorted)

	return m.commitLockedShards(txn, nWrites, sorted)
}

// lockAllVersionShardsMin is the write count from which a commit locks
// every version shard rather than the ones its keys fall in.
const lockAllVersionShardsMin = 8 * numVersionShards

// allVersionShards lists every version shard, in lock order.
var allVersionShards = func() []int {
	s := make([]int, numVersionShards)
	for i := range s {
		s[i] = i
	}
	return s
}()

// commitLockingAllShards is commitLockedShards over every version shard.
func (m *Manager) commitLockingAllShards(txn *Transaction, nWrites int) (func() error, error) {
	return m.commitLockedShards(txn, nWrites, allVersionShards)
}

// commitLockedShards locks the version shards sorted lists (in that
// order, ascending), checks the transaction's reads, writes its WAL
// records and publishes its versions.
func (m *Manager) commitLockedShards(txn *Transaction, nWrites int, sorted []int) (func() error, error) {
	// 2. Lock shards in order to avoid deadlocks.
	for _, s := range sorted {
		m.versionShards[s].mu.Lock()
	}

	// 3. Conflict detection.
	if txn.Isolation >= SnapshotIsolation {
		conflict := false
		txn.eachRead(func(wk WriteKey, readVersion uint64) bool {
			currentVersion, exists := m.versionShards[versionShardIdx(wk.TreeName, wk.Key)].versions[wk]
			conflict = exists && currentVersion > readVersion
			return !conflict
		})
		if conflict {
			for i := len(sorted) - 1; i >= 0; i-- {
				m.versionShards[sorted[i]].mu.Unlock()
			}
			return nil, ErrConflict
		}
	}

	// 4. WAL durability. Keep version locks held until WAL succeeds so failed
	// commits cannot publish transient versions into conflict detection state.
	wait, err := m.writeWALForCommit(txn)
	if err != nil {
		for i := len(sorted) - 1; i >= 0; i-- {
			m.versionShards[sorted[i]].mu.Unlock()
		}
		return nil, err
	}

	// 5. Update versions. VersionStore is write-only in production (no callers
	// of GetAtSnapshot / GetCurrent / GetLatestVersion outside tests), so we
	// skip the per-commit allocation entirely.
	seq := atomic.AddUint64(&m.commitSeq, 1)
	// The versions are read only by transactions active now (a later one
	// reads them as they are, pruneVersions' watermark): with no other
	// active transaction a large commit's versions would be pruned unused,
	// and a 1M row commit left ~120 MB of them behind. A transaction
	// beginning during this check and reading a key before the catalog
	// applies it is still caught by the catalog's value validation.
	if nWrites < walStreamMinWrites || m.othersActive(txn.ID) {
		txn.eachWrite(func(wk WriteKey, _ []byte) bool {
			vs := &m.versionShards[versionShardIdx(wk.TreeName, wk.Key)]
			vs.versions[wk] = seq
			if n := len(vs.versions); n > vs.peak {
				vs.peak = n
			}
			return true
		})
	}

	for i := len(sorted) - 1; i >= 0; i-- {
		m.versionShards[sorted[i]].mu.Unlock()
	}

	return wait, nil
}

// writeWALForCommit writes WAL records for a committed transaction.
// It is extracted so that both the single-shard fast path and the general
// path can share the same WAL logic without a goto.
// walStreamMinWrites is the write count past which a commit's WAL records
// are streamed (AppendStreamDeferred) instead of built and formatted whole.
const walStreamMinWrites = 4096

func (m *Manager) writeWALForCommit(txn *Transaction) (func() error, error) {
	if m.wal == nil {
		return nil, nil
	}
	wal, ok := m.wal.(*storage.WAL)
	if !ok || wal == nil {
		return nil, nil
	}
	var wait func() error
	nWrites := txn.writeCount()
	if nWrites == 0 {
		return nil, nil
	}
	// Fast path: single-write transaction with stack-allocated records.
	// This avoids two heap-allocated WALRecord structs for the common case.
	if nWrites == 1 {
		var recArr [2]storage.WALRecord
		var records [2]*storage.WALRecord
		var walDataBuf *[]byte
		var fail error
		txn.eachWrite(func(wk WriteKey, value []byte) bool {
			tnLen := len(wk.TreeName)
			kLen := len(wk.Key)
			totalKeyLen := tnLen + 1 + kLen
			need, err := txnWALRecordDataLen(totalKeyLen, len(value))
			if err != nil {
				fail = err
				return false
			}
			var data []byte
			if need <= 256 {
				walDataBuf = walDataPool.Get().(*[]byte)
				data = (*walDataBuf)[:need]
				binary.LittleEndian.PutUint32(data[0:4], uint32(totalKeyLen)) // #nosec G115 -- txnWALRecordDataLen above bounds totalKeyLen to <= 65531.
				copy(data[4:4+tnLen], wk.TreeName)
				data[4+tnLen] = ':'
				copy(data[4+tnLen+1:], wk.Key)
				copy(data[4+totalKeyLen:], value)
			} else {
				data = make([]byte, need)
				binary.LittleEndian.PutUint32(data[0:4], uint32(totalKeyLen)) // #nosec G115 -- txnWALRecordDataLen above bounds totalKeyLen to <= 65531.
				copy(data[4:4+tnLen], wk.TreeName)
				data[4+tnLen] = ':'
				copy(data[4+tnLen+1:], wk.Key)
				copy(data[4+totalKeyLen:], value)
			}

			var commitTime int64
			if len(data) <= storage.WALMaxRecordDataSize-8 {
				commitTime = time.Now().UTC().UnixNano()
			}
			recArr[0] = storage.WALRecord{
				TxnID:      txn.ID,
				Type:       storage.WALUpdateCommit,
				Data:       data,
				CommitTime: commitTime,
			}
			records[0] = &recArr[0]
			return false
		})
		if fail != nil {
			return nil, fail
		}
		w, err := wal.AppendBatchDeferred(records[:1])
		if err != nil {
			if walDataBuf != nil {
				walDataPool.Put(walDataBuf)
			}
			return nil, fmt.Errorf("failed to append WAL records: %w", err)
		}
		wait = w
		if walDataBuf != nil {
			walDataPool.Put(walDataBuf)
		}
	} else if nWrites > walStreamMinWrites {
		// A large transaction's records are formatted and written as they
		// are built (AppendStreamDeferred), its sizes checked first so no
		// record fails once some are written.
		var fail error
		txn.eachWrite(func(wk WriteKey, value []byte) bool {
			_, fail = txnWALRecordDataLen(len(wk.TreeName)+1+len(wk.Key), len(value))
			return fail == nil
		})
		if fail != nil {
			return nil, fail
		}
		var data []byte
		w, err := wal.AppendStreamDeferred(func(emit func(*storage.WALRecord) error) error {
			rec := storage.WALRecord{TxnID: txn.ID, Type: storage.WALUpdate}
			var fail error
			txn.eachWrite(func(wk WriteKey, value []byte) bool {
				tnLen := len(wk.TreeName)
				totalKeyLen := tnLen + 1 + len(wk.Key)
				need, err := txnWALRecordDataLen(totalKeyLen, len(value))
				if err != nil {
					fail = err
					return false
				}
				if cap(data) < need {
					data = make([]byte, need)
				}
				data = data[:need]
				binary.LittleEndian.PutUint32(data[0:4], uint32(totalKeyLen)) // #nosec G115 -- txnWALRecordDataLen above bounds totalKeyLen to <= 65531.
				copy(data[4:4+tnLen], wk.TreeName)
				data[4+tnLen] = ':'
				copy(data[4+tnLen+1:], wk.Key)
				copy(data[4+totalKeyLen:], value)
				rec.Data = data
				fail = emit(&rec)
				return fail == nil
			})
			if fail != nil {
				return fail
			}
			return emit(&storage.WALRecord{TxnID: txn.ID, Type: storage.WALCommit, CommitTime: time.Now().UTC().UnixNano()})
		})
		if err != nil {
			return nil, fmt.Errorf("failed to append WAL records: %w", err)
		}
		wait = w
	} else {
		records := make([]*storage.WALRecord, 0, nWrites+1)
		var fail error
		txn.eachWrite(func(wk WriteKey, value []byte) bool {
			tnLen := len(wk.TreeName)
			kLen := len(wk.Key)
			totalKeyLen := tnLen + 1 + kLen
			need, err := txnWALRecordDataLen(totalKeyLen, len(value))
			if err != nil {
				fail = err
				return false
			}
			data := make([]byte, need)
			binary.LittleEndian.PutUint32(data[0:4], uint32(totalKeyLen)) // #nosec G115 -- txnWALRecordDataLen above bounds totalKeyLen to <= 65531.
			copy(data[4:4+tnLen], wk.TreeName)
			data[4+tnLen] = ':'
			copy(data[4+tnLen+1:], wk.Key)
			copy(data[4+totalKeyLen:], value)

			records = append(records, &storage.WALRecord{
				TxnID: txn.ID,
				Type:  storage.WALUpdate,
				Data:  data,
			})
			return true
		})
		if fail != nil {
			return nil, fail
		}
		records = append(records, &storage.WALRecord{
			TxnID:      txn.ID,
			Type:       storage.WALCommit,
			CommitTime: time.Now().UTC().UnixNano(),
		})
		w, err := wal.AppendBatchDeferred(records)
		if err != nil {
			return nil, fmt.Errorf("failed to append WAL records: %w", err)
		}
		wait = w
	}
	return wait, nil
}

// pruneVersions removes version entries that are no longer needed by any
// active transaction, using a commit-sequence watermark.
//
// Safety argument (see the conflict checks in detectConflicts and
// commitWithConflictDetection): a stored entry {key: V} triggers a conflict
// for a committing transaction iff V > readVersion(key); an ABSENT entry is
// treated as "no conflict". Removing {key: V} is therefore only safe when,
// for every transaction that could still commit, "absent" yields the same
// decision as "present with V" — i.e. V <= its recorded readVersion. A
// transaction whose beginSeq >= V began after V was committed, so any read it
// performs on key observes version >= V (readVersion >= V), making V > read
// impossible either way. Hence entries with V <= min(beginSeq of all active
// transactions) can be deleted without changing any conflict decision.
//
// The watermark is loaded from commitSeq BEFORE scanning the active shards.
// The scan is shard-by-shard, so a transaction that begins in an
// already-scanned shard is invisible to the scan — but its beginSeq is >= the
// pre-scan commitSeq (commitSeq is monotonic), so it is still protected by the
// watermark. This closes the old race where a Begin during the scan could be
// missed and ALL version state cleared while that transaction held
// readVersions, silently disabling conflict detection (lost update).
func (m *Manager) pruneVersions() {
	// Load the watermark candidates BEFORE scanning active shards (see above).
	watermark := atomic.LoadUint64(&m.commitSeq)
	minActiveStartTS := atomic.LoadUint64(&m.counter)

	for i := range m.activeShards {
		m.activeShards[i].RLock()
		for _, txn := range m.activeShards[i].m {
			// beginSeq/StartTS are immutable after Begin publishes the txn into
			// this shard map, so reading them under the shard RLock is race-free.
			if txn.beginSeq < watermark {
				watermark = txn.beginSeq
			}
			if txn.StartTS < minActiveStartTS {
				minActiveStartTS = txn.StartTS
			}
		}
		m.activeShards[i].RUnlock()
	}

	// Delete every version entry at or below the watermark. This also runs
	// while transactions are active (the old code never pruned the
	// versionShards maps in that case, so they grew by one entry per distinct
	// key ever written — unbounded memory growth under a steady workload).
	for i := range m.versionShards {
		s := &m.versionShards[i]
		s.mu.Lock()
		for wk, v := range s.versions {
			if v <= watermark {
				delete(s.versions, wk)
			}
		}
		if s.peak > 256 && len(s.versions) < s.peak/4 {
			kept := make(map[WriteKey]uint64, len(s.versions)*2)
			for wk, v := range s.versions {
				kept[wk] = v
			}
			s.versions, s.peak = kept, len(kept)
		}
		s.mu.Unlock()
	}

	// Skip pruning when versionStore is empty (the production commit path
	// does not populate VersionStore, avoiding wasted mutex acquisition every
	// 1,000 commits).
	if m.versionStore != nil && m.versionStore.Len() > 0 {
		m.versionStore.Prune(minActiveStartTS)
	}
}

// othersActive reports whether a transaction other than id is active.
func (m *Manager) othersActive(id uint64) bool {
	for i := range m.activeShards {
		sh := &m.activeShards[i]
		sh.RLock()
		n := len(sh.m)
		_, self := sh.m[id]
		sh.RUnlock()
		if n > 1 || (n == 1 && !self) {
			return true
		}
	}
	return false
}

// removeActive removes a transaction from the active set
func (m *Manager) removeActive(id uint64) {
	shard := activeShardIdx(id)
	m.activeShards[shard].Lock()
	delete(m.activeShards[shard].m, id)
	m.activeShards[shard].Unlock()
}

// Get retrieves an active transaction
func (m *Manager) Get(id uint64) (*Transaction, error) {
	shard := activeShardIdx(id)
	m.activeShards[shard].RLock()
	defer m.activeShards[shard].RUnlock()

	txn, ok := m.activeShards[shard].m[id]
	if !ok {
		return nil, ErrTxnNotFound
	}
	return txn, nil
}

// GetTransaction retrieves an active transaction (alias for Get)
func (m *Manager) GetTransaction(id uint64) *Transaction {
	shard := activeShardIdx(id)
	m.activeShards[shard].RLock()
	defer m.activeShards[shard].RUnlock()

	txn, ok := m.activeShards[shard].m[id]
	if !ok {
		return nil
	}
	return txn
}

// GetCurrentVersion returns the current version of a key
func (m *Manager) GetCurrentVersion(treeName, key string) uint64 {
	var wk WriteKey
	wk.TreeName = treeName
	wk.Key = key
	idx := versionShardIdx(treeName, key)
	m.versionShards[idx].mu.Lock()
	defer m.versionShards[idx].mu.Unlock()
	return m.versionShards[idx].versions[wk]
}

// GetVersionStore returns the MVCC version store for snapshot reads.
func (m *Manager) GetVersionStore() *VersionStore {
	return m.versionStore
}
