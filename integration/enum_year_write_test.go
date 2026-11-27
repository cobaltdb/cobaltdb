package integration

import (
	"context"
	"testing"
)

// TestEnumAndSetIntoYearColumn pins MySQL 8.4: an ENUM column written to a
// YEAR column is its position and a SET column its bit mask, read as a
// year (1 is 2001), in INSERT ... SELECT and UPDATE; an aggregate of an
// ENUM is its text (1366). They failed with 1366.
func TestEnumAndSetIntoYearColumn(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE es (id INT PRIMARY KEY, e ENUM('a','b','c'), st SET('x','y'))",
		"INSERT INTO es VALUES (1,'a','x'),(2,NULL,'y'),(3,'c','x,y')",
		"CREATE TABLE ey (id INT PRIMARY KEY AUTO_INCREMENT, c YEAR)",
		"INSERT INTO ey (c) SELECT e FROM es ORDER BY id",
		"INSERT INTO ey (c) SELECT st FROM es ORDER BY id",
		"INSERT INTO ey (c) SELECT e + 0 FROM es ORDER BY id",
		"UPDATE ey JOIN es ON es.id = ey.id SET ey.c = es.e",
	} {
		mustExec(t, db, ctx, q)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ey (c) SELECT MAX(e) FROM es"); err == nil {
		t.Error("INSERT of MAX(e) into a YEAR column succeeded, want 1366")
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT c FROM ey ORDER BY id"), "2001;NULL;2003;2001;2002;2003;2001;NULL;2003"; got != want {
		t.Errorf("ey = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE e2 (id INT PRIMARY KEY, e ENUM('a','b','c'), st SET('x','y'), y YEAR)")
	mustExec(t, db, ctx, "INSERT INTO e2 VALUES (1,'b','y',NULL),(2,'c','x,y',NULL)")
	mustExec(t, db, ctx, "UPDATE e2 SET y = e WHERE id = 1")
	mustExec(t, db, ctx, "UPDATE e2 SET y = st WHERE id = 2")
	if got, want := rowsToStr(t, db, ctx, "SELECT y FROM e2 ORDER BY id"), "2002;2003"; got != want {
		t.Errorf("e2 = %s, want %s", got, want)
	}
}
