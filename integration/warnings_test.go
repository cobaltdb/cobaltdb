package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/cobaltdb/cobaltdb/pkg/protocol" // registers MySQL codes for conditions
)

// TestSessionWarnings pins MySQL 8.4's diagnostics area (SHOW WARNINGS was
// always empty and SHOW COUNT(*) WARNINGS did not parse): each statement
// replaces the session's conditions except the statements reading them,
// with MySQL's codes and texts for division by zero (1365), strings read
// as numbers (1292), rows INSERT IGNORE skips (1062), values a non-strict
// write stores as the nearest one (1264, 1265, 1048), and the notes of
// IF [NOT] EXISTS DDL (1050, 1051, 1305). Values were taken from MySQL 8.4.
func TestSessionWarnings(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	run := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			if _, qerr := db.Query(ctx, q); qerr != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	steps := []struct{ q, want string }{
		{"SELECT 1/0, 2/0", "Warning|1365|Division by 0;Warning|1365|Division by 0"},
		{"SELECT 1", ""},
		{"SELECT 'x' + 1", "Warning|1292|Truncated incorrect DOUBLE value: 'x'"},
		{"SELECT CAST('12x' AS SIGNED)", "Warning|1292|Truncated incorrect INTEGER value: '12x'"},
		{"DROP TABLE IF EXISTS nope", "Note|1051|Unknown table 'cobaltdb.nope'"},
		{"CREATE TABLE t (id INT PRIMARY KEY, c TINYINT, s VARCHAR(3) NOT NULL, e ENUM('a','b'))", ""},
		{"CREATE TABLE IF NOT EXISTS t (id INT)", "Note|1050|Table 't' already exists"},
		{"INSERT IGNORE INTO t VALUES (1, 1, 'a', 'a'), (1, 2, 'b', 'b')", "Warning|1062|Duplicate entry '1' for key 't.PRIMARY'"},
		{"SET sql_mode = ''", ""},
		{"INSERT INTO t VALUES (2, 300, 'abcdef', 'z')", "Warning|1264|Out of range value for column 'c' at row 1;Warning|1265|Data truncated for column 's' at row 1;Warning|1265|Data truncated for column 'e' at row 1"},
		{"INSERT INTO t (id, s) VALUES (3, NULL), (4, 'x')", "Warning|1048|Column 's' cannot be null"},
		// The stored '' of e is not reported again.
		{"UPDATE t SET c = 1000 WHERE id = 2", "Warning|1264|Out of range value for column 'c' at row 1"},
		{"DROP PROCEDURE IF EXISTS pp", "Note|1305|PROCEDURE cobaltdb.pp does not exist"},
	}
	for _, s := range steps {
		run(s.q)
		if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); got != s.want {
			t.Errorf("after %s: SHOW WARNINGS = %q, want %q", s.q, got, s.want)
		}
	}
	// Reading the conditions keeps them; @@warning_count is read before
	// the statement replaces them. (Under sql_mode '' a division by zero
	// raises nothing, as in MySQL: ERROR_FOR_DIVISION_BY_ZERO is back with
	// the default mode.)
	run("SET sql_mode = DEFAULT")
	run("SELECT 1/0, 2/0, 3/0")
	for _, c := range []struct{ q, want string }{
		{"SHOW COUNT(*) WARNINGS", "3"},
		{"SHOW WARNINGS LIMIT 1", "Warning|1365|Division by 0"},
		{"SHOW WARNINGS LIMIT 2, 5", "Warning|1365|Division by 0"},
		{"SHOW COUNT(*) ERRORS", "0"},
		{"SHOW ERRORS", ""},
		{"SELECT @@warning_count", "3"},
		{"SELECT @@warning_count", "0"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}
