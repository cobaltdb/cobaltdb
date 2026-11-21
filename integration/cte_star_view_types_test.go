package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTEStarOverViewKeepsTypes pins MySQL 8.4's result types through
// `WITH x AS (SELECT * FROM view)`: the view's expression columns keep
// their DECIMAL scale (3.00 on the wire, not 3), also through MAX in a
// second CTE and a star over an earlier CTE.
func TestCTEStarOverViewKeepsTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE a (id INT PRIMARY KEY, g VARCHAR(3), v DECIMAL(6,2))")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (1,'x',1.5),(2,'y',2.25)")
	mustExec(t, db, ctx, "CREATE VIEW vb AS SELECT id, v * 2 AS v2, g FROM a")
	for _, q := range []string{
		"WITH x AS (SELECT * FROM vb) SELECT v2 FROM x",
		"WITH x AS (SELECT * FROM vb), y AS (SELECT g, MAX(v2) m FROM x GROUP BY g) SELECT m FROM y",
		"WITH x AS (SELECT * FROM vb), z AS (SELECT * FROM x) SELECT v2 FROM z",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		if len(hints) != 1 || !strings.HasPrefix(hints[0], "DECIMAL") || !strings.HasSuffix(hints[0], ",2)") {
			t.Errorf("%s: hints = %v, want DECIMAL(..,2)", q, hints)
		}
	}
}
