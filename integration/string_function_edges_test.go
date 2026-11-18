package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestStringFunctionEdges pins three MySQL details: FORMAT of text counts
// its leading number (FORMAT('abc', 2) is 0.00; it was NULL), LOWER/UPPER
// leave binary strings as they are (hex literals, BINARY x, VARBINARY
// columns; they were converted), and COERCIBILITY exists (it was an
// unknown function).
func TestStringFunctionEdges(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE bc (b VARBINARY(5), s VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO bc VALUES ('aBc', 'aBc')")
	for q, want := range map[string]string{
		"SELECT FORMAT('abc', 2), FORMAT('12x', 1)":             "0.00|12.0",
		"SELECT LOWER(0x41), UPPER(BINARY 'abc'), UPPER('abc')": "A|abc|ABC",
		"SELECT UPPER(b), LOWER(b), UPPER(s) FROM bc":           "aBc|aBc|ABC",
		"SELECT COERCIBILITY(s), COERCIBILITY('a'), COERCIBILITY(1), COERCIBILITY(NULL), COERCIBILITY(s COLLATE utf8mb4_bin) FROM bc": "2|4|5|6|0",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
