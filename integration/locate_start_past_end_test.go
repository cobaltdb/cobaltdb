package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestLocateStartPastEnd pins MySQL 8.4's LOCATE with a start position:
// a start past the string's end finds nothing, an empty substring
// included (LOCATE(”, 'abc', 5) was 4), and an empty substring is found
// at the start's byte offset + 1, as Item_func_locate answers it.
func TestLocateStartPastEnd(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT LOCATE('', 'abc', 3), LOCATE('', 'abc', 4), LOCATE('', 'abc', 5)": "3|4|0",
		"SELECT LOCATE('', '', 1), LOCATE('', '', 2), LOCATE('', 'abc', 0)":       "1|0|0",
		"SELECT LOCATE('', 'ğü', 3), LOCATE('', 'ğü', 4), LOCATE('x', 'ğüx', 3)":  "5|0|3",
		"SELECT LOCATE('c', 'abc', 4), LOCATE('b', 'abcb', 3), INSTR('', '')":     "0|4|1",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
