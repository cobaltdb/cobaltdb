package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A DECIMAL wider than BIGINT stays exact in arithmetic, as in MySQL 8.4:
// CAST(x AS DECIMAL(30,0)) * n, a DECIMAL(30,0) column past BIGINT and a
// recursive CTE computing 25! failed with 1690 "BIGINT value is out of
// range". A subquery may start with WITH (it was a syntax error).
func TestWideDecimalAndWithSubquery(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"SELECT CAST(2432902008176640000 AS DECIMAL(30,0)) * 21", "51090942171709440000"},
		{"SELECT CAST(1 AS DECIMAL(30,0)) * 9223372036854775807 * 10", "92233720368547758070"},
		{"WITH RECURSIVE f (n, v) AS (SELECT 1, CAST(1 AS DECIMAL(30,0)) UNION ALL SELECT n + 1, v * (n + 1) FROM f WHERE n < 25) SELECT v FROM f WHERE n = 25", "15511210043330985984000000"},
		{"SELECT 1 IN (WITH b AS (SELECT 1 y) SELECT y FROM b)", "true"},
		{"SELECT (WITH c AS (SELECT 2 z) SELECT z FROM c)", "2"},
		{"SELECT EXISTS (WITH d AS (SELECT 1) SELECT * FROM d)", "true"},
		{"SELECT 3 IN (WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r)", "true"},
		{"SELECT 2 > ALL (WITH v AS (SELECT 1 UNION SELECT 0) SELECT * FROM v)", "true"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE dd (v DECIMAL(30,0))")
	mustExec(t, db, ctx, "INSERT INTO dd VALUES (9223372036854775807)")
	if got := rowsToStr(t, db, ctx, "SELECT v * 10, v + v FROM dd"); got != "92233720368547758070|18446744073709551614" {
		t.Errorf("DECIMAL(30,0) column: %s", got)
	}
}
