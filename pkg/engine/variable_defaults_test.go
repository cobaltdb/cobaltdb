package engine

import (
	"testing"
)

// System variables the server has no meaning of its own for read MySQL
// 8.4's defaults (they were NULL), SHOW VARIABLES lists them in MySQL's
// byte order with switches as ON/OFF, and @@identity is LAST_INSERT_ID().
func TestMySQLVariableDefaults(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT @@innodb_flush_method, @@ft_min_word_len, @@optimizer_trace, @@admin_address IS NULL, @@max_join_size, @@lc_time_names",
		"O_DIRECT,4,enabled=off,one_line=off,true,18446744073709551615,en_US")
	check("SHOW VARIABLES LIKE 'innodb_flush%'",
		"innodb_flush_log_at_timeout,1 innodb_flush_log_at_trx_commit,1 innodb_flush_method,O_DIRECT innodb_flush_neighbors,0 innodb_flush_sync,ON innodb_flushing_avg_loops,30")
	check("SELECT @@identity", "0")
}
