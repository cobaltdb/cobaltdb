package catalog

import "sync/atomic"

// serverSQLMode is @@GLOBAL.sql_mode, the sql_mode sessions start with:
// MySQL 8.4's default (DefaultSQLMode) unless the server sets another
// (engine.SetServerSQLMode, cobaltdb-server's -sql-mode), as MySQL's
// my.cnf sql_mode does.
var serverSQLMode atomic.Pointer[string]

// SetServerSQLMode sets @@GLOBAL.sql_mode to mode, already normalized.
func SetServerSQLMode(mode string) {
	serverSQLMode.Store(&mode)
}

// ServerSQLMode is @@GLOBAL.sql_mode.
func ServerSQLMode() string {
	if p := serverSQLMode.Load(); p != nil {
		return *p
	}
	return DefaultSQLMode
}
