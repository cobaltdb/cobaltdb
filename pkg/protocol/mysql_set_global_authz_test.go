package protocol

import (
	"errors"
	"testing"
)

// SET GLOBAL of a variable that changes the server's values needs
// SYSTEM_VARIABLES_ADMIN in MySQL (1227): only administrators may run it;
// session-scope SETs stay open to every user.
func TestSetGlobalTransactionVariablesNeedAdmin(t *testing.T) {
	a := newTestAuthorizer(t)
	server := NewMySQLServer(nil, "test")
	server.SetAuthenticator(a)
	reader := &MySQLClient{server: server, username: "reader"}
	boss := &MySQLClient{server: server, username: "boss"}
	for _, sql := range []string{
		"SET GLOBAL transaction_isolation = 'REPEATABLE-READ'",
		"SET @@global.transaction_read_only = 1",
		"SET PERSIST transaction_isolation = 'SERIALIZABLE'",
		"SET GLOBAL TRANSACTION ISOLATION LEVEL SERIALIZABLE",
		"SET GLOBAL TRANSACTION READ ONLY",
	} {
		err := reader.authorizeStatement(sql)
		var coded *mysqlCodeError
		if !errors.As(err, &coded) || coded.code != 1227 {
			t.Errorf("reader %q: got %v, want 1227", sql, err)
		}
		if err := boss.authorizeStatement(sql); err != nil {
			t.Errorf("admin %q: %v", sql, err)
		}
	}
	for _, sql := range []string{
		"SET SESSION transaction_isolation = 'REPEATABLE-READ'",
		"SET @@transaction_isolation = 'SERIALIZABLE'",
		"SET TRANSACTION READ ONLY",
		"SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
		"SET GLOBAL sql_mode = ''",
	} {
		if err := reader.authorizeStatement(sql); err != nil {
			t.Errorf("reader %q: %v", sql, err)
		}
	}
}
