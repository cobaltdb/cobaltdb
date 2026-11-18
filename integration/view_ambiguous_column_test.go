package integration

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCreateViewRefusesAmbiguousColumn pins MySQL's check of a view body
// at CREATE VIEW: an unqualified name two joined tables have is 1052,
// also when one of them is a view (only bodies over base tables were
// probed, so such a view was stored and failed at every SELECT). SHOW
// CREATE VIEW of a missing view is 1146 (it was a bare "view not found").
func TestCreateViewRefusesAmbiguousColumn(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g (id INT PRIMARY KEY, a INT, b VARCHAR(20))")
	mustExec(t, db, ctx, "CREATE VIEW v1 AS SELECT id, a + 1 AS a1, b FROM g")
	_, err = db.Exec(ctx, "CREATE VIEW v3 AS SELECT g.id, UPPER(b) ub FROM g JOIN v1 ON v1.id = g.id")
	if err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("ambiguous view body: %v", err)
	}
	if _, err := db.Query(ctx, "SELECT g.id FROM g JOIN v1 ON v1.id = g.id WHERE b = 'x'"); err == nil || !strings.Contains(err.Error(), "in where clause") {
		t.Errorf("WHERE ambiguity: %v", err)
	}
	mustExec(t, db, ctx, "CREATE VIEW v4 AS SELECT g.id, UPPER(g.b) ub FROM g JOIN v1 ON v1.id = g.id")
	if _, err := db.Query(ctx, "SHOW CREATE VIEW v3"); !errors.Is(err, catalog.ErrTableNotFound) && (err == nil || !strings.Contains(err.Error(), "v3")) {
		t.Errorf("SHOW CREATE VIEW of a missing view: %v", err)
	}
}
