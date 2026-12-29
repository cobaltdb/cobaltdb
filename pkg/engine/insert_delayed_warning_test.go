package engine

import "testing"

// INSERT/REPLACE DELAYED run as the plain statement with MySQL's warning
// 3005 (the code is the protocol's, TestMySQLSetValueErrorCodes).
func TestInsertDelayedWarns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE iu (a INT PRIMARY KEY, b INT)")
	for _, c := range []struct{ sql, want string }{
		{"INSERT DELAYED INTO iu VALUES (1, 2)", "Warning,0,INSERT DELAYED is no longer supported. The statement was converted to INSERT."},
		{"REPLACE LOW_PRIORITY DELAYED INTO iu SELECT 1, 3", "Warning,0,REPLACE DELAYED is no longer supported. The statement was converted to REPLACE."},
		{"INSERT LOW_PRIORITY IGNORE INTO iu VALUES (2, 2)", ""},
	} {
		execAll(t, db, ctx, c.sql)
		if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != c.want {
			t.Errorf("%s: warnings %q, want %q", c.sql, got, c.want)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT * FROM iu"); got != "1,3 2,2" {
		t.Errorf("rows: %s", got)
	}
}
