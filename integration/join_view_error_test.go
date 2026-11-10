package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A view that fails inside a JOIN reports its own error; it fell through to
// a table lookup of the view's name and reported a bare "table not found".
func TestJoinedViewReportsItsError(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY, j TEXT)",
		"CREATE TABLE b (id INT PRIMARY KEY)",
		"INSERT INTO a VALUES (1, 'not json')",
		"INSERT INTO b VALUES (1)",
		"CREATE VIEW v AS SELECT id, CAST(j AS JSON) AS doc FROM a",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	_, err = db.Query(ctx, "SELECT b.id FROM b JOIN v ON v.id = b.id")
	if err == nil || strings.Contains(err.Error(), "table not found") {
		t.Errorf("err = %v, want the view's own error", err)
	}
}
