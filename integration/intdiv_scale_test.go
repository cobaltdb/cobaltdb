package integration

import (
	"context"
	"strings"
	"testing"
)

// TestAvgOfIntegerDivisionScale pins MySQL 8.4's result type: a DIV b is an
// integer, so AVG(a DIV b) is a DECIMAL with scale 4 (1.3333 on the wire)
// and SUM(a DIV b) a DECIMAL with scale 0; both were untyped and sent as
// doubles (1.333333).
func TestAvgOfIntegerDivisionScale(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dv (id INT PRIMARY KEY, a INT)")
	mustExec(t, db, ctx, "INSERT INTO dv VALUES (1,1),(2,1),(5,3)")
	rows, err := db.Query(ctx, "SELECT AVG(id DIV a), SUM(id DIV a) FROM dv")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	hints := rows.ColumnTypeHints()
	if len(hints) != 2 || !strings.HasSuffix(hints[0], ",4)") || !strings.HasSuffix(hints[1], ",0)") {
		t.Fatalf("type hints = %v", hints)
	}
}
