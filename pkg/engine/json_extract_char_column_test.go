package engine

import (
	"context"
	"testing"
)

// TestJSONExtractionIntoCharColumn: an extracted JSON number written to a
// CHAR/TEXT column is its JSON text, as in MySQL 8.4; 1 was stored as
// '"1"' and 2.5 refused as too long for CHAR(4).
func TestJSONExtractionIntoCharColumn(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx,
		"CREATE TABLE jc (id INT PRIMARY KEY, c CHAR(4), t TEXT)",
		"INSERT INTO jc VALUES (1, JSON_EXTRACT('[1, 2.5]', '$[0]'), JSON_EXTRACT('[1, 2.5]', '$[1]'))",
		"INSERT INTO jc SELECT 2, JSON_EXTRACT('[2.0]', '$[0]'), JSON_EXTRACT('[\"ab\"]', '$[0]')",
		"UPDATE jc SET c = JSON_EXTRACT('[1, 2.5]', '$[1]') WHERE id = 1")
	if got, want := queryRowsText(t, db, ctx, "SELECT c, t FROM jc ORDER BY id"), `2.5,2.5 2.0,"ab"`; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
}
