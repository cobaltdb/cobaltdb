package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBitRangeAndExactTemporalNumber pins MySQL 8.4's results: a BIT(4)
// column refuses 16 ("Data too long", 1406; it stored the value), and a
// TIMESTAMP(6) in arithmetic is its exact number (ts + 0 was
// 20240101000000.125, the nearest float64).
func TestBitRangeAndExactTemporalNumber(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ty (id INT PRIMARY KEY, f BIT(4), g BIT, ts TIMESTAMP(6) NULL)")
	mustExec(t, db, ctx, "INSERT INTO ty VALUES (1, 15, 1, '2024-01-01 00:00:00.123456')")
	for _, q := range []string{
		"INSERT INTO ty (id, f) VALUES (2, 16)",
		"INSERT INTO ty (id, g) VALUES (3, 2)",
		"UPDATE ty SET f = 31 WHERE id = 1",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(strings.ToLower(err.Error()), "data too long") {
			t.Errorf("%s: err = %v, want data too long", q, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT f + 0, g + 0, ts + 0 FROM ty"), "15|1|20240101000000.123456"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
