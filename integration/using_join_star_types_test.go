package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUsingJoinStarTypes pins MySQL 8.4's SELECT * over USING and NATURAL
// joins: the common column comes first, then the left table's other
// columns, then the right table's, and each result column keeps its own
// declared type. The types were those of the tables' columns
// concatenated, so after the common column every type was its
// neighbor's (a DECIMAL(8,2) column went out as VARCHAR: 100, not
// 100.00).
func TestUsingJoinStarTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE e (id INT PRIMARY KEY, n VARCHAR(10), sal DECIMAL(8,2))")
	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, name VARCHAR(10), amt DECIMAL(5,1))")
	mustExec(t, db, ctx, "INSERT INTO e VALUES (1, 'a', 100)")
	mustExec(t, db, ctx, "INSERT INTO d VALUES (1, 'eng', 1.5)")
	for _, q := range []string{
		"SELECT * FROM e JOIN d USING (id)",
		"SELECT * FROM e NATURAL JOIN d",
		"SELECT * FROM e LEFT JOIN d USING (id)",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		want := []string{"", "VARCHAR(10)", "DECIMAL(8,2)", "VARCHAR(10)", "DECIMAL(5,1)"}
		if len(hints) != len(want) {
			t.Errorf("%s: hints = %v", q, hints)
			continue
		}
		for i, w := range want {
			if w != "" && !strings.EqualFold(hints[i], w) {
				t.Errorf("%s: column %d hint = %q, want %q", q, i, hints[i], w)
			}
		}
	}
}
