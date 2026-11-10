package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Statements on a missing table name it in their error, so the MySQL
// protocol sends "Table 'db.t' doesn't exist" (1146) as MySQL does;
// SHOW COLUMNS, DESCRIBE, SHOW INDEX, SHOW CREATE TABLE, ALTER TABLE,
// CREATE INDEX, RENAME TABLE and LOCK TABLES said only "table not found"
// (LimeSurvey probes its settings table with SHOW FULL COLUMNS). CREATE
// VIEW over a missing table fails, as in MySQL, instead of storing a view
// every SELECT of which fails.
func TestMissingTableErrorsNameTheTable(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE present (a INT)`); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"SHOW FULL COLUMNS FROM `nosuch`",
		"DESCRIBE nosuch",
		"SHOW INDEX FROM nosuch",
		"SHOW CREATE TABLE nosuch",
		"ALTER TABLE nosuch ADD COLUMN x INT",
		"CREATE INDEX i ON nosuch (a)",
		"RENAME TABLE nosuch TO other",
		"CREATE VIEW vns AS SELECT * FROM present JOIN nosuch ON 1",
	} {
		_, err := db.Query(ctx, sql)
		if err != nil && strings.Contains(err.Error(), "not a query") {
			_, err = db.Exec(ctx, sql)
		}
		if err == nil || !strings.Contains(err.Error(), "'nosuch'") {
			t.Errorf("%s: err = %v, want it to name 'nosuch'", sql, err)
		}
	}
	if _, err := db.Query(ctx, "SELECT * FROM vns"); err == nil {
		t.Error("view over a missing table was created")
	}
}
