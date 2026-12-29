package engine

import (
	"strings"
	"testing"
)

// BINARY x of a number is the binary string of its text, as CAST(x AS
// BINARY) and MySQL 8.4 give it: HEX(BINARY 5) is 35, a DECIMAL keeps its
// scale, and the column is a VARBINARY.
func TestBinaryOperatorOfNumber(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE bq (id INT PRIMARY KEY, d DECIMAL(6,2))",
		"INSERT INTO bq VALUES (1, 2.5)")
	got := queryRowsText(t, db, ctx, "SELECT BINARY 5, BINARY (1+1), BINARY 1.5, BINARY FIND_IN_SET(3, 'x'), HEX(BINARY 5), LENGTH(BINARY 12), BINARY 1e0, BINARY d, HEX(BINARY d) FROM bq")
	if want := "5,2,1.5,0,35,2,1,2.50,322E3530"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	rows, err := db.Query(ctx, "SELECT BINARY 5, BINARY d, BINARY 1e0 FROM bq")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for i, h := range rows.ColumnTypeHints() {
		if !strings.HasPrefix(h, "VARBINARY(") {
			t.Errorf("column %d: hint %s, want VARBINARY", i, h)
		}
	}
}
