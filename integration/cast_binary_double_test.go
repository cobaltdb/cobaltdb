package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCastBinaryAndDoubleSaturation pins MySQL 8.4: CAST(x AS BINARY(N))
// is x's bytes cut or 0x00-padded to N (the value came back unchanged,
// a number as a number), a binary cast compares byte-wise against a
// case-insensitive column, and a DOUBLE past BIGINT cast to an integer
// saturates (CAST(1e19 AS SIGNED) wrapped to -8446744073709551616).
func TestCastBinaryAndDoubleSaturation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE bc (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci)")
	mustExec(t, db, ctx, "INSERT INTO bc VALUES (1, 'abc'), (2, 'ABC')")
	for _, c := range []struct{ q, want string }{
		{"SELECT HEX(CAST('a' AS BINARY(3))), HEX(CAST('abcd' AS BINARY(2))), LENGTH(CAST('a' AS BINARY(3))), HEX(CAST(12 AS BINARY(4))), HEX(CAST('ab' AS BINARY)), CAST(1.50 AS BINARY)", "610000|6162|3|31320000|6162|1.50"},
		{"SELECT id FROM bc WHERE s = CAST('abc' AS BINARY)", "1"},
		{"SELECT id FROM bc WHERE CAST(s AS BINARY) = 'ABC'", "2"},
		{"SELECT CAST(1e19 AS SIGNED), CAST(1e19 AS UNSIGNED), CAST(2e19 AS UNSIGNED), CAST(9.3e18 AS UNSIGNED)", "9223372036854775807|9223372036854775807|9223372036854775807|9223372036854775807"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
