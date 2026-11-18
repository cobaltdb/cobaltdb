package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestNonDeterministicPrimaryKeyValues pins that a row whose primary key
// value is non-deterministic (RAND()) is keyed by the value it stores.
// INSERT evaluated the expression once for the key and again for the
// row, so the row sat under another number: CHECK TABLE reported it and
// a lookup by its id missed it (found by the DDL+DML stress workload).
func TestNonDeterministicPrimaryKeyValues(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "nd.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE s (id INT PRIMARY KEY, v INT)")
		for i := 0; i < 20; i++ {
			mustExec(t, db, ctx, "INSERT INTO s VALUES (FLOOR(RAND() * 1000000000), 1)")
		}
		mustExec(t, db, ctx, "INSERT INTO s (v, id) VALUES (2, FLOOR(RAND() * 1000000000) + 1), (3, CAST(RAND() * 1000000000 AS SIGNED))")
		mustExec(t, db, ctx, "UPDATE s SET id = FLOOR(RAND() * 1000000000) WHERE v = 2")
		if got := rowsToStr(t, db, ctx, "CHECK TABLE s"); !strings.HasSuffix(got, "|OK") {
			t.Errorf("%s: CHECK TABLE = %s", path, got)
		}
		ids := rowsToStr(t, db, ctx, "SELECT id FROM s")
		for _, id := range strings.Split(ids, ";") {
			if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM s WHERE id = "+id); got != "1" {
				t.Errorf("%s: lookup of id %s found %s rows", path, id, got)
			}
		}
		_ = db.Close()
	}
}
