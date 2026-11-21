package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSelectDefaultFunction pins MySQL 8.4's DEFAULT(col) in a SELECT:
// the column's literal default (NULL without one), 1364 for a NOT NULL
// column without one, 3773 for an expression default, 1054 for an unknown
// column. It failed as an unknown function DEFAULT.
func TestSelectDefaultFunction(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE d (id INT PRIMARY KEY, a INT DEFAULT 5, b VARCHAR(5) DEFAULT 'x', c INT, n INT NOT NULL, e INT DEFAULT (a + 1), en ENUM('p','q') NOT NULL)")
	mustExec(t, db, ctx, "INSERT INTO d (id, a, n) VALUES (1, 10, 0), (2, NULL, 0)")
	for q, want := range map[string]string{
		"SELECT id, DEFAULT(a), DEFAULT(b), DEFAULT(c) FROM d ORDER BY id": "1|5|x|NULL;2|5|x|NULL",
		"SELECT id, a + DEFAULT(a) FROM d ORDER BY id":                     "1|15;2|NULL",
		"SELECT id FROM d WHERE a <> DEFAULT(d.a)":                         "1",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT DEFAULT(n) FROM d":      "doesn't have a default value",
		"SELECT DEFAULT(e) FROM d":      "DEFAULT function cannot be used with default value expressions",
		"SELECT DEFAULT(nosuch) FROM d": "Unknown column 'nosuch'",
		"SELECT DEFAULT(en) FROM d":     "doesn't have a default value",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
}
