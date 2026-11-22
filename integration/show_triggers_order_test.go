package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestShowTriggersOrder pins MySQL 8.4's SHOW TRIGGERS order: by table,
// event (INSERT, UPDATE, DELETE), timing (BEFORE, AFTER) and action
// order. Triggers came in creation order.
func TestShowTriggersOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE acc (id INT PRIMARY KEY, n INT)")
	mustExec(t, db, ctx, "CREATE TABLE lg (m INT)")
	for _, q := range []string{
		"CREATE TRIGGER t_ad AFTER DELETE ON acc FOR EACH ROW INSERT INTO lg VALUES (1)",
		"CREATE TRIGGER t_au AFTER UPDATE ON acc FOR EACH ROW INSERT INTO lg VALUES (2)",
		"CREATE TRIGGER t_bu BEFORE UPDATE ON acc FOR EACH ROW SET NEW.n = 1",
		"CREATE TRIGGER t_bi BEFORE INSERT ON acc FOR EACH ROW SET NEW.n = 2",
	} {
		mustExec(t, db, ctx, q)
	}
	rows, err := db.Query(ctx, "SHOW TRIGGERS")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		vals := make([]interface{}, len(rows.Columns()))
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		got = append(got, vals[0].(string))
	}
	rows.Close()
	want := []string{"t_bi", "t_bu", "t_au", "t_ad"}
	if len(got) != len(want) {
		t.Fatalf("triggers = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("triggers = %v, want %v", got, want)
		}
	}
}
