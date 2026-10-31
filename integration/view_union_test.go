package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CREATE VIEW ... AS SELECT ... UNION SELECT ... was refused ("UNION is not
// supported in CREATE VIEW"), so schemas and dumps with such views did not
// load. The view now holds the set operation and survives a reopen.
func TestCreateViewWithUnion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vu.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY, n VARCHAR(10))",
		"CREATE TABLE b (id INT PRIMARY KEY, n VARCHAR(10))",
		"INSERT INTO a VALUES (1,'x'),(2,'y')",
		"INSERT INTO b VALUES (2,'y'),(3,'z')",
		"CREATE VIEW v AS SELECT id, n FROM a UNION SELECT id, n FROM b",
		"CREATE VIEW v2 (k, label) AS SELECT id, n FROM a UNION ALL SELECT id, n FROM b ORDER BY 1 DESC LIMIT 3",
		"CREATE VIEW v3 AS SELECT id FROM a EXCEPT SELECT id FROM b",
	} {
		mustExec(t, db, ctx, sql)
	}
	check := func(stage string) {
		t.Helper()
		for _, tc := range []struct{ sql, want string }{
			{"SELECT * FROM v ORDER BY id", "1|x;2|y;3|z"},
			{"SELECT k, label FROM v2", "3|z;2|y;2|y"},
			{"SELECT COUNT(*) FROM v2 WHERE k = 2", "2"},
			{"SELECT * FROM v3", "1"},
			{"SELECT a.n FROM v JOIN a ON a.id = v.id ORDER BY a.id", "x;y"},
		} {
			if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
				t.Errorf("%s: %s = %q, want %q", stage, tc.sql, got, tc.want)
			}
		}
	}
	check("created")
	if _, err := db.Exec(ctx, "CREATE VIEW bad (a, b, c) AS SELECT id, n FROM a UNION SELECT id, n FROM b"); err == nil {
		t.Error("a view column list longer than the union's columns was accepted")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	check("reopened")
}
