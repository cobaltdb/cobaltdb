package engine

import "testing"

// MODIFY of an ENUM or SET column to YEAR converts each value's position
// or bit mask, as MySQL 8.4 does ('a' is 2001; the empty SET 0000).
func TestModifyEnumSetToYear(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ey (id INT PRIMARY KEY, e ENUM('a','b','10'), s SET('x','y'))",
		"INSERT INTO ey VALUES (1,'a','x'),(2,'10','x,y'),(3,NULL,''),(4,'b','y')",
		"ALTER TABLE ey MODIFY e YEAR, MODIFY s YEAR")
	got := queryRowsText(t, db, ctx, "SELECT id, e, CONCAT(s, '') FROM ey ORDER BY id")
	if want := "1,2001,2001 2,2003,2003 3,<nil>,0000 4,2002,2002"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
