package engine

import (
	"errors"
	"testing"
)

// TestServerAdminStatements: RESET PERSIST, PURGE BINARY LOGS, ALTER
// INSTANCE, INSTALL/UNINSTALL PLUGIN|COMPONENT and CLONE answer as a
// MySQL 8.4 server without a binary log, keyring or clone plugin.
func TestServerAdminStatements(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"PURGE BINARY LOGS BEFORE NOW()",
		"PURGE BINARY LOGS TO 'binlog.000001'",
		"RESET BINARY LOGS AND GTIDS",
		"ALTER INSTANCE RELOAD TLS NO ROLLBACK ON ERROR",
		"ALTER INSTANCE DISABLE INNODB REDO_LOG",
		"RESET PERSIST",
		"RESET PERSIST IF EXISTS nope",
		"SET PERSIST sort_buffer_size = 262144",
		"RESET PERSIST SORT_BUFFER_SIZE")
	for _, c := range []struct {
		q    string
		code uint16
		msg  string
	}{
		{"RESET PERSIST sort_buffer_size", 3615, "Variable sort_buffer_size does not exist in persisted config file"},
		{"ALTER INSTANCE ROTATE INNODB MASTER KEY", 3185, ""},
		{"ALTER INSTANCE ROTATE BINLOG MASTER KEY", 3805, ""},
		{"ALTER INSTANCE RELOAD KEYRING", 4035, ""},
		{"INSTALL COMPONENT 'file://component_x'", 1126, "Can't open shared library '/usr/lib64/mysql/plugin/component_x.so' (errno: 11 /usr/lib64/mysql/plugin/component_x.so: cannot open shared object file: No such file or directory)"},
		{"INSTALL COMPONENT 'x'", 3527, ""},
		{"INSTALL COMPONENT 'http://x'", 3528, ""},
		{"INSTALL COMPONENT 'file://a/b'", 3529, ""},
		{"UNINSTALL COMPONENT 'file://a', 'file://b'", 3537, "Component specified by URN 'file://a' to unload has not been loaded before."},
		{"INSTALL PLUGIN InnoDB SONAME 'x.so'", 1125, "Function 'InnoDB' already exists"},
		{"INSTALL PLUGIN x SONAME 'a/b.so'", 1124, ""},
		{"UNINSTALL PLUGIN ngram", 1619, ""},
		{"UNINSTALL PLUGIN nope", 1305, "PLUGIN nope does not exist"},
		{"CLONE LOCAL DATA DIRECTORY = '/tmp/x'", 1524, "Plugin 'clone' is not loaded"},
	} {
		_, err := db.Exec(ctx, c.q)
		var coded *CodedError
		if !errors.As(err, &coded) || coded.Code != c.code || (c.msg != "" && coded.Msg != c.msg) {
			t.Errorf("%s: %v, want %d %s", c.q, err, c.code, c.msg)
		}
	}
	if got := queryRowsText(t, db, ctx, "SHOW STATUS WHERE Variable_name IN ('Com_purge', 'Com_reset', 'Com_clone')"); got != "Com_clone,1 Com_purge,2 Com_reset,5" {
		t.Errorf("counters: %s", got)
	}
	for _, q := range []string{"ALTER INSTANCE RELOAD TLS junk", "SHOW PLUGINS LIKE 'x'", "SHOW PROCESSLIST WHERE 1", "INSTALL PLUGIN x"} {
		if _, err := db.Exec(ctx, q); err == nil {
			t.Errorf("%s: no error", q)
		}
	}
}
