package engine

import "testing"

// TestStatusVariablesAsMySQL: SHOW STATUS lists MySQL 8.4's variables in
// its order (session-only ones not in GLOBAL), and counts the statement
// kinds MySQL counts.
func TestStatusVariablesAsMySQL(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sv (id INT PRIMARY KEY)",
		"CREATE PROCEDURE svp() BEGIN SELECT 1; END",
		"CALL svp()",
		"INSERT INTO sv SELECT 1",
		"TRUNCATE sv",
		"CHECKSUM TABLE sv")
	for _, c := range []struct{ q, want string }{
		{"SHOW STATUS WHERE Variable_name IN ('Compression', 'Last_query_cost', 'Innodb_page_size', 'Aborted_clients')",
			"Aborted_clients,0 Compression,OFF Innodb_page_size,16384 Last_query_cost,0.000000"},
		{"SHOW GLOBAL STATUS LIKE 'Last_query%'", ""},
		{"SHOW STATUS WHERE Variable_name IN ('Com_call_procedure', 'Com_create_procedure', 'Com_insert_select', 'Com_truncate', 'Com_checksum')",
			"Com_call_procedure,1 Com_checksum,1 Com_create_procedure,1 Com_insert_select,1 Com_truncate,1"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
