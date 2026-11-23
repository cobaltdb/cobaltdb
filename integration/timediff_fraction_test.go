package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TIMEDIFF's result keeps the wider argument's fractional digits, as in
// MySQL 8.4.
func TestTimediffKeepsFractionDigits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE q (id INT PRIMARY KEY, tm TIME(2))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO q VALUES (1, '-12:30:00.5')"); err != nil {
		t.Fatal(err)
	}
	got := rowsToStr(t, db, ctx, "SELECT TIMEDIFF(tm, '01:00:00'), TIMEDIFF('10:00:00.50', '01:00:00'), "+
		"TIMEDIFF('10:00:00.5', '01:00:00.000'), TIMEDIFF('2024-01-01 10:00:00.10', '2024-01-01 09:00:00'), TIMEDIFF('10:00:00', '01:00:00') FROM q")
	want := "-13:30:00.50|09:00:00.50|09:00:00.500|01:00:00.10|09:00:00"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
