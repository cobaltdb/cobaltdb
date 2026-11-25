package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A collation-keeping string function of literals (TRIM('ABC'),
// CONCAT('AB', 'C')) compares under the connection collation like the
// literals themselves, as in MySQL 8.4: TRIM('ABC') = 'abc' and
// REGEXP_SUBSTR(TRIM('ABC'), 'a') match case-insensitively under a _ci
// default. They compared byte-wise.
func TestLiteralFunctionsTakeConnectionCollation(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{DefaultCollation: "utf8mb4_0900_ai_ci"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	got := rowsToStr(t, db, ctx, `SELECT TRIM('ABC') = 'abc', CONCAT('AB', 'C') REGEXP 'a', REGEXP_SUBSTR(UPPER('abc'), 'a'),
		LEFT('ABC', 2) = 'ab', IF(1 > 0, 'ABC', 'x') = 'abc', 'ABC' = 'abc'`)
	if got != "true|true|A|true|true|true" {
		t.Fatalf("got %q", got)
	}
}
