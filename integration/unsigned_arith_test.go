package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUnsignedArithmetic pins MySQL 8.4: integer + - * with an UNSIGNED
// operand is BIGINT UNSIGNED, so a negative result is 1690 (UPDATE ...
// SET stock = stock - 1 at 0 stored -1); DIV and % of a value past BIGINT
// are exact (DIV failed as out of range, % went through float64).
func TestUnsignedArithmetic(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE u300 (id INT PRIMARY KEY, stock INT UNSIGNED NOT NULL, t TINYINT UNSIGNED, s INT, bg BIGINT UNSIGNED)")
	mustExec(t, db, ctx, "INSERT INTO u300 VALUES (1, 0, 5, -3, 0), (2, 5, 0, 4, 18446744073709551615)")
	for _, q := range []string{
		"SELECT stock - 1 FROM u300 WHERE id = 1",
		"SELECT t - 6 FROM u300 WHERE id = 1",
		"SELECT stock + s FROM u300 WHERE id = 1",
		"SELECT CAST(1 AS UNSIGNED) - 2",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), "BIGINT UNSIGNED value is out of range") {
			t.Errorf("%s: %v, want 1690", q, err)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE u300 SET stock = stock - 1 WHERE id = 1"); err == nil || !strings.Contains(err.Error(), "BIGINT UNSIGNED value is out of range") {
		t.Errorf("UPDATE below zero: %v", err)
	}
	mustExec(t, db, ctx, "UPDATE u300 SET stock = stock - 1 WHERE id = 2")
	for _, c := range []struct{ q, want string }{
		{"SELECT id, stock FROM u300 ORDER BY id", "1|0;2|4"},
		{"SELECT id, s - 1, CAST(stock AS SIGNED) - 1, stock - 1.5 FROM u300 ORDER BY id", "1|-4|-1|-1.5;2|3|3|2.5"},
		{"SELECT bg % 7, bg DIV 2, 18446744073709551615 % 10, 18446744073709551615 DIV 4, CAST(-1 AS UNSIGNED) DIV 3 FROM u300 WHERE id = 2", "1|9223372036854775807|5|4611686018427387903|6148914691236517205"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
