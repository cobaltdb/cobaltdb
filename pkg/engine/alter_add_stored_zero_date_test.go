package engine

import (
	"strings"
	"testing"
)

// ALTER TABLE ... ADD COLUMN of a STORED generated column copies the
// table, so a strict session refuses the zero dates other columns hold
// (1292), as MySQL 8.4 does; a plain ADD COLUMN (INSTANT) does not.
func TestAlterAddStoredColumnChecksZeroDates(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"SET sql_mode = ''",
		"CREATE TABLE zd (id INT PRIMARY KEY, c0 DATETIME NOT NULL)",
		"INSERT INTO zd (id) VALUES (1)",
		"SET sql_mode = DEFAULT",
		"ALTER TABLE zd ADD COLUMN p INT")
	_, err := db.Exec(ctx, "ALTER TABLE zd ADD COLUMN g VARCHAR(40) AS (CONCAT(c0, 'x')) STORED")
	if err == nil || !strings.Contains(err.Error(), "Incorrect datetime value: '0000-00-00 00:00:00' for column 'c0' at row 1") {
		t.Fatalf("ADD STORED: got %v, want 1292", err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'zd'"); got != "3" {
		t.Errorf("columns after the failed ALTER: %s", got)
	}
	execAll(t, db, ctx, "SET sql_mode = ''", "ALTER TABLE zd ADD COLUMN g VARCHAR(40) AS (CONCAT(c0, 'x')) STORED")
	if got := queryRowsText(t, db, ctx, "SELECT g FROM zd"); got != "0000-00-00 00:00:00x" {
		t.Errorf("g = %q", got)
	}
}
