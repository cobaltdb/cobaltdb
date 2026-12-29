package catalog

import "sync/atomic"

// DefaultTransactionIsolation is the server's transaction isolation level
// unless it is configured or set: REPEATABLE-READ, matching MySQL 8.4
// (each transaction reads one consistent view, catalog_read_view.go).
const DefaultTransactionIsolation = "REPEATABLE-READ"

// serverIsolation and serverReadOnly are @@GLOBAL.transaction_isolation and
// @@GLOBAL.transaction_read_only: the values sessions start with, set by
// the server's configuration (engine.SetServerTransactionIsolation) or SET
// GLOBAL, as in MySQL. A change applies to sessions created afterwards.
var (
	serverIsolation atomic.Pointer[string]
	serverReadOnly  atomic.Bool
)

// SetServerTransactionIsolation sets @@GLOBAL.transaction_isolation to
// level, already normalized (READ-COMMITTED, REPEATABLE-READ, ...).
func SetServerTransactionIsolation(level string) {
	serverIsolation.Store(&level)
}

// ServerTransactionIsolation is @@GLOBAL.transaction_isolation.
func ServerTransactionIsolation() string {
	if p := serverIsolation.Load(); p != nil {
		return *p
	}
	return DefaultTransactionIsolation
}

// SetServerTransactionReadOnly sets @@GLOBAL.transaction_read_only.
func SetServerTransactionReadOnly(on bool) { serverReadOnly.Store(on) }

// ServerTransactionReadOnly is @@GLOBAL.transaction_read_only.
func ServerTransactionReadOnly() bool { return serverReadOnly.Load() }
