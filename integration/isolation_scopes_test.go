package integration

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// Transaction isolation and access mode at their three scopes, as MySQL
// 8.4 binds them: SET GLOBAL sets the server's value, which sessions
// created afterwards start with; SET [SESSION] the session's; SET
// TRANSACTION and SET @@transaction_isolation (no scope) the next
// transaction's only (1568 inside one), used up by the next transaction
// or autocommit statement that reads or writes a table. Values are a
// level's name or number, DEFAULT, else 1231. The transcript holds MySQL
// 8.4.13's answers; it sets the server's level to REPEATABLE-READ first,
// MySQL's default.
func TestIsolationScopesMatchMySQL(t *testing.T) {
	t.Cleanup(func() {
		catalog.SetServerTransactionIsolation(catalog.DefaultTransactionIsolation)
		catalog.SetServerTransactionReadOnly(false)
	})
	runMySQLTranscript(t, "testdata/isolation_scopes.txt")
}
