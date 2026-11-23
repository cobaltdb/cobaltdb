package engine

import (
	"context"
	"strings"
	"testing"
)

// MySQL names an unaliased hex or bit literal and a window function over
// a named window after their text as written.
func TestHexLiteralAndNamedWindowColumnNames(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	rows, err := db.Query(ctx, "SELECT X'41', b'101', 0x42, ROW_NUMBER() OVER w, SUM(1) OVER w, COUNT(*) OVER (w ORDER BY 1+0), 'a' FROM (SELECT 1 AS x) d WINDOW w AS ()")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := strings.Join(rows.Columns(), "|")
	want := "X'41'|b'101'|0x42|ROW_NUMBER() OVER w|SUM(1) OVER w|COUNT(*) OVER (w ORDER BY 1+0)|a"
	if got != want {
		t.Errorf("columns = %q, want %q", got, want)
	}
}
