package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestExtractTimeUnits pins MySQL 8.4's EXTRACT of time units: the
// MICROSECOND composites (DAY_MICROSECOND, ...) were an unknown function,
// a negative TIME made HOUR/MINUTE/composite results positive, and
// DAY_SECOND of a TIME was NULL.
func TestExtractTimeUnits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	checks := []struct{ sql, want string }{
		{"SELECT EXTRACT(DAY_MICROSECOND FROM '2024-02-29 23:59:59.999'), EXTRACT(HOUR_MICROSECOND FROM '2024-02-29 23:59:59.5'), EXTRACT(MINUTE_MICROSECOND FROM '10:05:03.000007'), EXTRACT(SECOND_MICROSECOND FROM '10:05:03.25'), EXTRACT(MICROSECOND FROM '10:05:03.25')",
			"29235959999000|235959500000|503000007|3250000|250000"},
		{"SELECT EXTRACT(HOUR FROM CAST('-12:30:00' AS TIME)), EXTRACT(HOUR_MINUTE FROM CAST('-12:30:00' AS TIME)), EXTRACT(MINUTE FROM CAST('-12:30:00' AS TIME)), HOUR(CAST('-12:30:00' AS TIME)), EXTRACT(DAY_SECOND FROM CAST('-12:30:05' AS TIME)), EXTRACT(HOUR FROM CAST('838:59:59' AS TIME))",
			"-12|-1230|-30|12|-123005|838"},
		{"SELECT EXTRACT(DAY_HOUR FROM CAST('838:59:59' AS TIME)), EXTRACT(HOUR FROM 20240229235959), EXTRACT(HOUR_SECOND FROM '2024-01-01 05:06:07'), EXTRACT(DAY_HOUR FROM '2024-01-15 05:06:07'), EXTRACT(SECOND FROM 1.5), EXTRACT(HOUR FROM '12:30')",
			"838|23|50607|1505|1|12"},
		{"SELECT EXTRACT(YEAR_MONTH FROM '2024-07-04'), EXTRACT(DAY FROM '2024-07-04')", "202407|4"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
	// Stored in a view, the call reads back.
	mustExec(t, db, ctx, "CREATE VIEW ev AS SELECT EXTRACT(DAY_MICROSECOND FROM '2024-02-29 23:59:59.999') AS x")
	if got := rowsToStr(t, db, ctx, "SELECT x FROM ev"); got != "29235959999000" {
		t.Errorf("view = %s", got)
	}
}

// TestCharsetOfColumns pins CHARSET(col): the column's character set
// (utf8mb4 for VARCHAR, binary for VARBINARY). A scanned VARCHAR value was
// reported as 'binary'.
func TestCharsetOfColumns(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cs (a VARCHAR(5), b VARBINARY(5))")
	mustExec(t, db, ctx, "INSERT INTO cs VALUES ('x', 'y')")
	if got := rowsToStr(t, db, ctx, "SELECT CHARSET(a), CHARSET(b), CHARSET(NULL), CHARSET(1), CHARSET(CONCAT(a)) FROM cs"); got != "utf8mb4|binary|binary|binary|utf8mb4" {
		t.Errorf("got %s", got)
	}
}
