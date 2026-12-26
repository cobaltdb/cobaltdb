package engine

import (
	"strings"
	"testing"
)

// Date arithmetic whose date operand is not temporal is a string in
// MySQL (CHAR(29) on the wire, VARCHAR(29) in CREATE TABLE ... AS
// SELECT), while a DATE, DATETIME or TIME operand keeps its type.
func TestDateArithmeticStringType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE das (id INT PRIMARY KEY, t TIME, dd DATE, s VARCHAR(10), n INT)",
		"INSERT INTO das VALUES (1, '01:00:00', '2024-01-01', '2024-01-01', 20240101)")
	q := "SELECT DATE_ADD('2024-01-01', INTERVAL 1 DAY), '2024-01-01' + INTERVAL 1 HOUR, ADDDATE(s, 1), " +
		"TIMESTAMPADD(DAY, 1, n), ADDTIME('1:00', '1:00'), DATE_ADD(dd, INTERVAL 1 DAY), ADDTIME(t, 1), DATE_ADD(NOW(), INTERVAL 1 DAY) FROM das"
	rows, err := db.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	got := strings.Join(rows.ColumnTypeHints(), ",")
	_ = rows.Close()
	if want := "CHAR(29),CHAR(29),CHAR(29),CHAR(29),CHAR(29),DATE,TIME,DATETIME"; got != want {
		t.Errorf("hints %s, want %s", got, want)
	}
	execAll(t, db, ctx, "CREATE TABLE das2 AS SELECT DATE_ADD(s, INTERVAL 1 DAY) a, DATE_ADD(dd, INTERVAL 1 DAY) b FROM das")
	def, err := db.catalog.GetTable("das2")
	if err != nil {
		t.Fatal(err)
	}
	if a, b := strings.ToUpper(def.Columns[0].SQLType), strings.ToUpper(def.Columns[1].SQLType); a != "VARCHAR(29)" || b != "DATE" {
		t.Errorf("CTAS types %s, %s", a, b)
	}
	if got := queryRowsText(t, db, ctx, "SELECT a, b FROM das2"); got != "2024-01-02,2024-01-02" {
		t.Errorf("CTAS rows %s", got)
	}
}

// CREATE TABLE ... AS SELECT is a data change: in a strict session the
// conversions strict mode refuses fail it (1365, 1292, 3020), as MySQL
// does, and no table is left.
func TestCreateTableAsSelectIsStrict(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, e := range []string{"1/0", "CAST('x' AS SIGNED)", "DATE_ADD('abc', INTERVAL 1 DAY)", "LOG(0)"} {
		if _, err := db.Exec(ctx, "CREATE TABLE cts AS SELECT "+e+" v"); err == nil {
			t.Errorf("%s: CTAS succeeded", e)
			execAll(t, db, ctx, "DROP TABLE cts")
		} else if _, err := db.catalog.GetTable("cts"); err == nil {
			t.Errorf("%s: table left after the error", e)
			execAll(t, db, ctx, "DROP TABLE cts")
		}
	}
	execAll(t, db, ctx, "SET sql_mode = ''", "CREATE TABLE cts AS SELECT 1/0 v, CAST('x' AS SIGNED) w")
	if got := queryRowsText(t, db, ctx, "SELECT v, w FROM cts"); got != "<nil>,0" {
		t.Errorf("lenient CTAS rows %s", got)
	}
}
