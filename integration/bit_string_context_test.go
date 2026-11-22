package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBitColumnInStringContext pins MySQL 8.4: a BIT(n) column read by a
// string function, LIKE, CAST AS CHAR/BINARY, an IF branch next to a
// string or GROUP_CONCAT is its big-endian bytes ((n+7)/8 of them), not
// its number: CONCAT(b) of b'01000001' is 'A' (it was '65').
func TestBitColumnInStringContext(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (b BIT(8), c BIT(12), e BIT(1))")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (65, 66, 1)")
	for q, want := range map[string]string{
		"SELECT CAST(b AS CHAR), HEX(CAST(c AS CHAR)), b LIKE 'A', HEX(CAST(b AS BINARY)) FROM t": "A|0042|true|41",
		"SELECT LENGTH(c), HEX(CONCAT(e)), UPPER(b), IF(1, b, 'x') FROM t":                        "2|01|A|A",
		"SELECT b + 0, CONCAT(b + 0), b = 65, HEX(b) FROM t":                                      "65|65|true|41",
		"SELECT HEX(GROUP_CONCAT(c)) FROM t":                                                      "0042",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
