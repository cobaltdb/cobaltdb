package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A DOUBLE of 1e15 or more converts to text in MySQL's exponent form
// (CONCAT('a', 1e20) is 'a1e20', JSON_ARRAY(1e20) is [1e20]); an integer
// literal past BIGINT is a DECIMAL and keeps its digits.
func TestDoubleTextMatchesMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE j (id INT PRIMARY KEY, d DOUBLE, doc JSON)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO j VALUES (1, 1e20, '[1e20, 100]')`); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ sql, want string }{
		{`SELECT CONCAT('a', 1e20), CAST(1.5e20 AS CHAR), CONCAT(2.5e-3)`, "a1e20|1.5e20|0.0025"},
		{`SELECT JSON_ARRAY(1e20, 100000000000000000000)`, "[1e20, 100000000000000000000]"},
		{`SELECT CONCAT('a', 100000000000000000000)`, "a100000000000000000000"},
		{`SELECT CONCAT(d, ''), CAST(doc AS CHAR) FROM j`, "1e20|[1e20, 100]"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
