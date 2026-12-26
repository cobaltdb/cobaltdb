package engine

import (
	"strings"
	"testing"
)

// A DOUBLE written to BINARY(n)/VARBINARY(n) is MySQL's my_gcvt text in n
// characters, as for CHAR(n) (-2.5e0 into BINARY(3) is '-2' padded, it
// was 1406), and PI()'s fixed-decimal DOUBLEs count as DOUBLEs there
// (PI() into CHAR(6) is '3.1416', it was 1406).
func TestDoubleIntoBinaryAndCharColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE dbc (id INT PRIMARY KEY, b BINARY(3), v VARBINARY(4), c CHAR(6))",
		"INSERT INTO dbc VALUES (1, -2.5e0, 123.25e0, PI())",
		"INSERT INTO dbc VALUES (2, 1.25e0, PI(), PI() / 3)")
	if got := queryRowsText(t, db, ctx, "SELECT id, HEX(b), v, c FROM dbc ORDER BY id"); got != "1,2D3200,123,3.1416 2,312E32,3.14,1.0472" {
		t.Errorf("got %s", got)
	}
}

// A DOUBLE past BIGINT written to a BIT column saturates as MySQL
// converts it: BIT(64) stores 0x7FFFFFFFFFFFFFFF, a narrower BIT is too
// long (1406; it was 1264).
func TestHugeDoubleIntoBitColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE hb (id INT PRIMARY KEY, b BIT(64), n BIT(4))",
		"INSERT INTO hb VALUES (1, 1e20, NULL)", "INSERT INTO hb VALUES (2, -1e19, NULL)")
	if got := queryRowsText(t, db, ctx, "SELECT id, HEX(b) FROM hb ORDER BY id"); got != "1,7FFFFFFFFFFFFFFF 2,8000000000000000" {
		t.Errorf("got %s", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO hb VALUES (3, NULL, 1e19)"); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("BIT(4): err = %v", err)
	}
}
