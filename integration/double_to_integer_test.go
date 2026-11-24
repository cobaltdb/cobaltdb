package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDoubleToIntegerRoundsHalfEven pins MySQL 8.4's conversion of a
// DOUBLE to an integer column or CAST AS SIGNED: half to even (rint), so
// 2.5e0 stores 2 and 3.5e0 4, while the DECIMAL 2.5 and the string '2.5'
// store 3. Every half was rounded away from zero. DOUBLE values are
// exponent literals, FLOAT/DOUBLE columns (also read by INSERT ...
// SELECT), DOUBLE functions and float64 placeholders (the binary
// protocol's DOUBLE parameters).
func TestDoubleToIntegerRoundsHalfEven(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dh (id INT AUTO_INCREMENT PRIMARY KEY, i INT, f DOUBLE, fl FLOAT)")
	mustExec(t, db, ctx, "INSERT INTO dh(i) VALUES (2.5e0), (3.5e0), (2.5), (-2.5e0), ('2.5'), ('3.5'), (SQRT(6.25)), (2.5e0 + 1)")
	mustExec(t, db, ctx, "INSERT INTO dh(f, fl) VALUES (2.5, 0.5), (0.5, 1.5)")
	mustExec(t, db, ctx, "INSERT INTO dh(i) SELECT f FROM dh WHERE f IS NOT NULL ORDER BY id")
	if _, err := db.Exec(ctx, "INSERT INTO dh(i) VALUES (?), (?)", 4.5, "4.5"); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "UPDATE dh SET i = f * 1 WHERE f IS NOT NULL")
	mustExec(t, db, ctx, "UPDATE dh SET i = fl WHERE fl = 1.5")
	// The INSERT ... SELECT reserves three ids for its two rows (InnoDB's
	// batches of 1 and 2), so the last rows are 14 and 15, as in MySQL.
	want := "1|2;2|4;3|3;4|-2;5|3;6|4;7|2;8|4;9|2;10|2;11|2;12|0;14|4;15|5"
	if got := rowsToStr(t, db, ctx, "SELECT id, i FROM dh ORDER BY id"); got != want {
		t.Errorf("stored integers\n got  %s\n want %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT CAST(2.5e0 AS SIGNED), CAST(-3.5e0 AS SIGNED), CAST(2.5 AS SIGNED), CAST(1.5e0 AS UNSIGNED), CAST(f AS SIGNED) FROM dh WHERE id = 9"); got != "2|-4|3|2|2" {
		t.Errorf("CAST = %s, want 2|-4|3|2|2", got)
	}
}
