package integration

import (
	"context"
	"testing"
)

// TestTypedTemporalLiteralComparisons pins MySQL 8.4's results: a string
// compared with a typed literal or temporal CAST (=, <, BETWEEN, IN) is
// read as a value of that type, so '2024-3-5' = DATE '2024-03-05' is true;
// the texts were compared. A TIME literal has no date, and MySQL compares
// it with a string as strings: '10:5:3' = TIME '10:05:03' is false.
func TestTypedTemporalLiteralComparisons(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, context.Background(),
		"SELECT '2024-3-5' = DATE '2024-03-05', DATE '2024-03-05' < '2024-3-6', '10:5:3' = TIME '10:05:03', "+
			"CAST('2024-03-05' AS DATE) = '2024-3-5', '2024-3-5' BETWEEN DATE '2024-01-01' AND DATE '2024-12-31', DATE '2024-03-05' IN ('2024-3-5')")
	if want := "true|true|false|true|true|true"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
