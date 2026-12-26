package engine

import "testing"

// A number DEFAULT of a character column is stored as MySQL stores it: a
// decimal keeps its scale, a double is MySQL's text of it and a negative
// zero is 0.0 (the literal as written went into SHOW CREATE TABLE and the
// float's text into rows: '1.5e3', '1.5').
func TestNumericDefaultOfTextColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ntd (id INT PRIMARY KEY, a VARCHAR(20) DEFAULT 1.5e3, b VARCHAR(20) DEFAULT 1.50, c VARCHAR(20) DEFAULT -0.0, d VARCHAR(20) DEFAULT 1e20)",
		"ALTER TABLE ntd ALTER COLUMN d SET DEFAULT 2.5E-3",
		"INSERT INTO ntd (id) VALUES (1)")
	if got := queryRowsText(t, db, ctx, "SELECT a, b, c, d FROM ntd"); got != "1500,1.50,0.0,0.0025" {
		t.Errorf("defaults: %s", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT GROUP_CONCAT(COLUMN_DEFAULT ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ntd'"); got != "1500,1.50,0.0,0.0025" {
		t.Errorf("COLUMN_DEFAULT: %s", got)
	}
}
