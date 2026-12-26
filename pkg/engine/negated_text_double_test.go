package engine

import "testing"

// The negation of text (a string function's result, a character column)
// is a DOUBLE, as in MySQL 8.4, so window and grouped AVG/SUM of it add
// doubles rather than DECIMALs at the text's scale.
func TestNegatedTextIsDouble(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE dq (id INT PRIMARY KEY, b DECIMAL(20,6), s VARCHAR(20))",
		"INSERT INTO dq VALUES (1, -27.29377, '-27.29377'), (2, '-98819231801790', '-98819231801790')")
	got := queryRowsText(t, db, ctx, "SELECT id, AVG(-CONCAT(b)) OVER (ORDER BY id), SUM(-CONCAT(b)) OVER (), AVG(-s) OVER () FROM dq ORDER BY id")
	want := "1,27.29377,9.88192318018173e+13,4.940961590090865e+13 2,4.940961590090865e+13,9.88192318018173e+13,4.940961590090865e+13"
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
