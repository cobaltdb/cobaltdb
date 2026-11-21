package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCharUsingUTF8AndCoalesceArity pins MySQL 8.4: CHAR(n ... USING
// utf8mb4) is NULL when its bytes are not valid UTF-8 (warning 1300),
// hex literals are its numbers, COALESCE() is a syntax error, and 1690
// messages write negative operands as -(n).
func TestCharUsingUTF8AndCoalesceArity(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	q := "SELECT CHAR(233 USING utf8mb4) IS NULL, HEX(CHAR(0xC3A9 USING utf8mb4)), CHAR(72, 105 USING utf8), HEX(CHAR(0x41)), HEX(CHAR(233 USING latin1))"
	if got, want := rowsToStr(t, db, ctx, q), "true|C3A9|Hi|41|E9"; got != want {
		t.Errorf("%s = %q, want %q", q, got, want)
	}
	for q, want := range map[string]string{
		"SELECT COALESCE()":               "syntax error",
		"SELECT POW(-2, 2000)":            "out of range in 'pow(-(2),2000)'",
		"SELECT -9223372036854775807 - 2": "out of range in '(-(9223372036854775807) - 2)'",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
}
