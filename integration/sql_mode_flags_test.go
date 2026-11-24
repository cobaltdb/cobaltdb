package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// sql_mode NO_UNSIGNED_SUBTRACTION makes a subtraction with an UNSIGNED
// operand signed, and TIME_TRUNCATE_FRACTIONAL cuts fractional seconds
// written to TIME/DATETIME columns instead of rounding them, as in MySQL
// 8.4 (both modes were accepted and ignored).
func TestNoUnsignedSubtractionAndTimeTruncation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE sm (id INT PRIMARY KEY, u INT UNSIGNED, t TIME(1), dt DATETIME(1))")
	mustExec(t, db, ctx, "INSERT INTO sm VALUES (1, 1, NULL, NULL)")
	if _, err := db.Query(ctx, "SELECT u - 2 FROM sm"); err == nil {
		t.Error("u - 2 succeeded without NO_UNSIGNED_SUBTRACTION")
	}
	mustExec(t, db, ctx, "SET sql_mode = 'NO_UNSIGNED_SUBTRACTION'")
	if got := rowsToStr(t, db, ctx, "SELECT u - 2, CAST(1 AS UNSIGNED) - 2 FROM sm"); got != "-1|-1" {
		t.Errorf("NO_UNSIGNED_SUBTRACTION: %q", got)
	}
	mustExec(t, db, ctx, "SET sql_mode = 'TIME_TRUNCATE_FRACTIONAL'")
	mustExec(t, db, ctx, "INSERT INTO sm VALUES (2, 1, '10:00:00.19', '2024-01-01 00:00:00.99')")
	mustExec(t, db, ctx, "SET sql_mode = DEFAULT")
	mustExec(t, db, ctx, "INSERT INTO sm VALUES (3, 1, '10:00:00.19', '2024-01-01 00:00:00.99')")
	if got := rowsToStr(t, db, ctx, "SELECT t, dt FROM sm WHERE id > 1 ORDER BY id"); got != "10:00:00.1|2024-01-01 00:00:00.9;10:00:00.2|2024-01-01 00:00:01.0" {
		t.Errorf("TIME_TRUNCATE_FRACTIONAL: %q", got)
	}
}
