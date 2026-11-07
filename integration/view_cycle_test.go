package integration

import (
	"strings"
	"testing"
)

// A view defined over itself, directly or through other views, was
// accepted and the first SELECT recursed until the Go stack overflowed,
// killing the server. As in MySQL, a view does not exist while it is
// (re)defined, so the definition fails with "table not found" (1146).
func TestCyclicViewDefinitionIsRefused(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE t (n INT)",
		"INSERT INTO t VALUES (1)",
		"CREATE VIEW va AS SELECT n FROM t",
		"CREATE VIEW vb AS SELECT n FROM va",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		"CREATE OR REPLACE VIEW va AS SELECT n FROM vb",
		"CREATE VIEW vc AS SELECT n FROM vc",
		"CREATE OR REPLACE VIEW va AS SELECT n FROM t WHERE n IN (SELECT n FROM vb)",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Errorf("%s: err = %v, want table not found", q, err)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT n FROM vb"); got != "1" {
		t.Errorf("vb = %q", got)
	}
}
