package integration

import (
	"context"
	"testing"
)

// TestGreatestLeastMixedTypes pins MySQL 8.4's results: when GREATEST or
// LEAST mixes strings and numbers, every argument compares as a string
// (GREATEST('11', 5, 2) is 5, LEAST is '11'); they compared as numbers.
// Numbers alone still compare numerically.
func TestGreatestLeastMixedTypes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, context.Background(),
		"SELECT GREATEST('11', 5, 2), LEAST('11', 5, 2), GREATEST('10', 9.5), GREATEST(11, 5), GREATEST(2, 10.5), LEAST(-1, '0')")
	if want := "5|11|9.5|11|10.5|-1"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
