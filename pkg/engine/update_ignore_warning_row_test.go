package engine

import "testing"

// UPDATE IGNORE runs row by row but names each row in its warnings as
// one statement does (they all said "at row 1"). Results are MySQL 8.4's.
func TestUpdateIgnoreWarningsNameTheirRow(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE wy (id INT PRIMARY KEY, c YEAR, n TINYINT)",
		"INSERT INTO wy VALUES (1, NULL, 0), (2, NULL, 0), (3, NULL, 0), (4, NULL, 0)",
		"UPDATE IGNORE wy SET c = ELT(id, '2001', '15abc', '1e400', '2.5e1'), n = id * 60",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// The engine's wording; the protocol sends MySQL's (Out of range
	// value for column 'c' at row 3).
	want := "Warning,0,Data truncated for column 'c' at row 2 " +
		"Warning,0,column 'c': value 1.7976931348623157e+308 is out of range for INTEGER at row 3 " +
		"Warning,0,column 'n': value 180 is out of range for TINYINT at row 3 " +
		"Warning,0,column 'n': value 240 is out of range for TINYINT at row 4"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("SHOW WARNINGS = %q, want %q", got, want)
	}
}
