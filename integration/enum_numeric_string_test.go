package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestEnumNumericStringIsPosition pins MySQL's reading of a string that
// names no ENUM member but is a whole number: a position ('2' stores the
// second value), as drivers that send every parameter as text (PDO) rely
// on. It failed with 1265. A member spelled like a number stays a member,
// '0' is the index of the error value (the empty string, stored without
// an error), and positions out of range or fractions still fail.
func TestEnumNumericStringIsPosition(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE en (id INT PRIMARY KEY, e ENUM('a','b','3'))")
	mustExec(t, db, ctx, "INSERT INTO en VALUES (1, '2'), (2, '3'), (3, ' 1'), (4, '1 ')")
	if _, err := db.Exec(ctx, "INSERT INTO en VALUES (5, ?)", "2"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT e, e + 0 FROM en ORDER BY id"); got != "b|2;3|3;a|1;a|1;b|2" {
		t.Errorf("got %s", got)
	}
	for _, v := range []string{"4", "1.0"} {
		if _, err := db.Exec(ctx, "INSERT INTO en VALUES (9, ?)", v); err == nil || !strings.Contains(err.Error(), "Data truncated") {
			t.Errorf("%q: err = %v", v, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO en VALUES (6, ?)", "0"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT e + 0 FROM en WHERE id = 6"); got != "0" {
		t.Errorf("'0' = %s", got)
	}
	mustExec(t, db, ctx, "UPDATE en SET e = '1' WHERE id = 2")
	if got := rowsToStr(t, db, ctx, "SELECT e FROM en WHERE id = 2"); got != "a" {
		t.Errorf("update = %s", got)
	}
}
