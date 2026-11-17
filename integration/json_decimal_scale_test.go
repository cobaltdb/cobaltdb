package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONBuildersKeepDecimalScale pins MySQL 8.4's results: a DECIMAL
// value embedded by JSON_OBJECT, JSON_ARRAY, JSON_ARRAYAGG or
// JSON_OBJECTAGG keeps its scale (10.50, not 10.5), as do decimal
// literals and arithmetic over them; integers and doubles are unchanged.
// (The engine returns compact JSON; the MySQL protocol adds the spaces.)
func TestJSONBuildersKeepDecimalScale(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE jd (id INT PRIMARY KEY, a DECIMAL(10,2), b DECIMAL(5,0), d DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO jd VALUES (1, 10.5, 3, 1.5), (2, 0, 0, 2)")
	cases := []struct{ q, want string }{
		{"SELECT JSON_ARRAY(a, b, 1.50, 2.0*3, d, id) FROM jd WHERE id = 1", "[10.50, 3, 1.50, 6.0, 1.5, 1]"},
		{"SELECT JSON_OBJECT('k', a) FROM jd WHERE id = 2", `{"k": 0.00}`},
		{"SELECT JSON_ARRAYAGG(a) FROM jd", "[10.50, 0.00]"},
		{"SELECT JSON_OBJECTAGG(b, a) FROM jd WHERE id = 1", `{"3": 10.50}`},
		{"SELECT JSON_ARRAY(SUM(a)) FROM jd", "[10.50]"},
		{"SELECT JSON_ARRAY(1.50) = JSON_ARRAY(1.5)", "true"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
