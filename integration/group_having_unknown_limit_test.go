package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGroupHavingUnknownColumnAndNegativeLimit pins MySQL 8.4: an unknown
// name in GROUP BY or HAVING is 1054 naming the clause, even over an
// empty table (it went unreported), while aliases and positions resolve;
// and LIMIT/OFFSET of a negative number is a syntax error (1064), not a
// run-time one.
func TestGroupHavingUnknownColumnAndNegativeLimit(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE gb (id INT)")
	for q, want := range map[string]string{
		"SELECT 1 FROM gb GROUP BY nope":                "Unknown column 'nope' in 'group statement'",
		"SELECT id FROM gb GROUP BY id HAVING nope > 1": "Unknown column 'nope' in 'having clause'",
		// HAVING without grouping filters rows, still under its name.
		"SELECT 1 FROM gb HAVING nope > 0":               "Unknown column 'nope' in 'having clause'",
		"SELECT id FROM gb WHERE id > 0 HAVING nope = 1": "Unknown column 'nope' in 'having clause'",
		"SELECT id FROM gb LIMIT -1":                     "parse error",
		"SELECT id FROM gb LIMIT 1 OFFSET -1":            "parse error",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	for _, q := range []string{
		"SELECT id AS x FROM gb GROUP BY x HAVING x > 1",
		"SELECT id, COUNT(*) c FROM gb GROUP BY 1 HAVING c > 0 AND MAX(id) > 0",
		"SELECT id AS x FROM gb HAVING x > 1",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		rows.Close()
	}
}
