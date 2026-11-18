package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestNullTextPrimaryKey pins MySQL's handling of a NULL or missing value
// for a primary key that is not an integer: strict mode refuses it (1048
// for NULL, 1364 for a column left out), IGNORE stores the type's implicit
// default ” with a warning. The value was replaced by a generated row
// number ('1', '2', ...) and stored, in strict mode too.
func TestNullTextPrimaryKey(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE pk1 (k VARCHAR(5) PRIMARY KEY, v INT)")
	for q, want := range map[string]string{
		"INSERT INTO pk1 (k, v) VALUES (NULL, 1)":    "cannot be null",
		"INSERT INTO pk1 (v) VALUES (2)":             "doesn't have a default value",
		"INSERT INTO pk1 VALUES (NULL, 3), ('x', 4)": "cannot be null",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	mustExec(t, db, ctx, "INSERT IGNORE INTO pk1 (k, v) VALUES (NULL, 5)")
	mustExec(t, db, ctx, "INSERT IGNORE INTO pk1 (k, v) VALUES (NULL, 6)")
	if got := rowsToStr(t, db, ctx, "SELECT CONCAT('[', k, ']'), v FROM pk1"); got != "[]|5" {
		t.Errorf("rows = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT v FROM pk1 WHERE k = ''"); got != "5" {
		t.Errorf("lookup by the stored key = %s", got)
	}
	// An integer key left out still gets a generated value (as in SQLite).
	mustExec(t, db, ctx, "CREATE TABLE pk5 (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO pk5 (v) VALUES (1)")
	if got := rowsToStr(t, db, ctx, "SELECT id, v FROM pk5"); got != "1|1" {
		t.Errorf("integer key = %s", got)
	}
}
