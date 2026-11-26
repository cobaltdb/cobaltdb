package integration

import "testing"

// DATE, DATETIME and TIME values written to numeric columns are their
// numbers, as in MySQL 8.4 (they failed with 1265): INSERT ... SELECT,
// UPDATE (also of a joined table's column) and INSERT VALUES of a
// temporal function. A DATE column copied into an integer column is its
// YYYYMMDD000000 date-time number, MySQL's field conversion.
func TestTemporalValuesIntoNumericColumns(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE tsrc (dt DATE, t DATETIME, tm TIME, t3 DATETIME(3))",
		"INSERT INTO tsrc VALUES ('2000-01-01', '2024-02-29 12:30:45', '10:30:00', '2024-02-29 12:30:45.125')",
		"CREATE TABLE tn (id INT PRIMARY KEY AUTO_INCREMENT, b BIGINT, d DECIMAL(20,3), f DOUBLE, v VARCHAR(30))",
		"INSERT INTO tn (b) SELECT dt FROM tsrc",
		"INSERT INTO tn (b) SELECT t FROM tsrc",
		"INSERT INTO tn (b) SELECT tm FROM tsrc",
		"INSERT INTO tn (d) SELECT t3 FROM tsrc",
		"INSERT INTO tn (f) SELECT dt FROM tsrc",
		"INSERT INTO tn (v) SELECT dt FROM tsrc",
		"INSERT INTO tn (b) VALUES (DATE('2000-01-01'))",
	} {
		mustExec(t, db, ctx, s)
	}
	want := "1|20000101000000|NULL|NULL|NULL;2|20240229123045|NULL|NULL|NULL;3|103000|NULL|NULL|NULL;" +
		"4|NULL|20240229123045.125|NULL|NULL;5|NULL|NULL|20000101|NULL;6|NULL|NULL|NULL|2000-01-01;7|20000101|NULL|NULL|NULL"
	if got := rowsToStr(t, db, ctx, "SELECT * FROM tn ORDER BY id"); got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "UPDATE tn, tsrc SET tn.b = tsrc.t WHERE tn.id = 1")
	mustExec(t, db, ctx, "UPDATE tn SET b = CURDATE() - INTERVAL 0 DAY WHERE id = 2")
	if got := rowsToStr(t, db, ctx, "SELECT b = CURDATE() + 0 FROM tn WHERE id = 2"); got != "true" {
		t.Errorf("CURDATE() into BIGINT = %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT b FROM tn WHERE id = 1"); got != "20240229123045" {
		t.Errorf("updated = %q", got)
	}
}
