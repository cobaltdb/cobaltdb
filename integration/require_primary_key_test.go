package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSQLRequirePrimaryKey pins MySQL 8.4's sql_require_primary_key (on in
// managed MySQL services): CREATE TABLE without a primary key (temporary
// and CREATE ... AS SELECT too; a NOT NULL UNIQUE column does not count)
// and DROP PRIMARY KEY fail with 3750, while CREATE TABLE ... LIKE a table
// with one and replacing a primary key in one ALTER pass. It was ignored.
func TestSQLRequirePrimaryKey(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "SET sql_require_primary_key = ON")
	for _, q := range []string{
		"CREATE TABLE nopk (a INT)",
		"CREATE TEMPORARY TABLE tnopk (a INT)",
		"CREATE TABLE nopkb AS SELECT 1 AS a",
		"CREATE TABLE uq (a INT NOT NULL UNIQUE)",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "sql_require_primary_key") {
			t.Errorf("%s: %v, want 3750", q, err)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE pk (a INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE pkb LIKE pk")
	mustExec(t, db, ctx, "CREATE TABLE cpk (a INT, b INT, PRIMARY KEY (a, b))")
	mustExec(t, db, ctx, "ALTER TABLE cpk DROP PRIMARY KEY, ADD PRIMARY KEY (a)")
	if _, err := db.Exec(ctx, "ALTER TABLE pk DROP PRIMARY KEY"); err == nil || !strings.Contains(err.Error(), "sql_require_primary_key") {
		t.Errorf("DROP PRIMARY KEY: %v, want 3750", err)
	}
	mustExec(t, db, ctx, "SET sql_require_primary_key = OFF")
	mustExec(t, db, ctx, "CREATE TABLE nopk (a INT)")
}
