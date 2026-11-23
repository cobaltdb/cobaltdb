package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A value an ENUM, SET or UNSIGNED column refuses in a multi-row INSERT
// is reported with its row, as MySQL 8.4 words it (row 1 was named for
// every row; the protocol drops an engine "column 'c': " prefix).
func TestImpliedCheckErrorRow(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE ce (e ENUM('a','b'), u INT UNSIGNED, s SET('x','y'))")
	for q, want := range map[string]string{
		"INSERT INTO ce (e) VALUES ('a'), ('b'), ('')":        "Data truncated for column 'e' at row 3",
		"INSERT INTO ce (e) VALUES ('c')":                     "Data truncated for column 'e'",
		"INSERT INTO ce (u) VALUES (1), (2), (3), (-1)":       "Out of range value for column 'u' at row 4",
		"INSERT INTO ce (s) VALUES ('x'), ('z')":              "Data truncated for column 's' at row 2",
		"INSERT INTO ce (e) SELECT 'a' UNION ALL SELECT 'zz'": "Data truncated for column 'e' at row 2",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.HasSuffix(err.Error(), want) || strings.Contains(err.Error(), "at row 1") {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
}
