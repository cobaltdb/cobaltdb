package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestWindowFramePlaceholderBounds pins MySQL's `? PRECEDING` and
// `? FOLLOWING` window frame bounds in prepared statements: the offsets
// come from the arguments, through the embedded API and SQL PREPARE. The
// parser refused a placeholder there ("invalid window frame bound at ?").
func TestWindowFramePlaceholderBounds(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1, 1), (2, 10), (3, 100), (4, 1000)")
	q := "SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN ? PRECEDING AND ? FOLLOWING) FROM t1 ORDER BY id"
	rows, err := db.Query(ctx, q, 1, 0)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	var got []int64
	for rows.Next() {
		var id, s int64
		if err := rows.Scan(&id, &s); err != nil {
			t.Fatal(err)
		}
		got = append(got, s)
	}
	_ = rows.Close()
	if want := []int64{1, 11, 110, 1100}; len(got) != 4 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("1 PRECEDING .. 0 FOLLOWING = %v, want %v", got, want)
	}
	mustExec(t, db, ctx, "PREPARE p FROM 'SELECT SUM(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND ? FOLLOWING) FROM t1 ORDER BY id'")
	mustExec(t, db, ctx, "SET @n = 2")
	if got, want := rowsToStr(t, db, ctx, "EXECUTE p USING @n"), "111;1110;1100;1000"; got != want {
		t.Fatalf("EXECUTE = %s, want %s", got, want)
	}
}
