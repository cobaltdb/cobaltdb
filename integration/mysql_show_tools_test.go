package integration

import (
	"context"
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Statements admin tools and drivers send on connect or when browsing a
// schema were parse errors: SHOW OPEN TABLES, PRIVILEGES, PLUGINS,
// MASTER/REPLICA STATUS, BINARY LOGS, SHOW DATABASES LIKE,
// performance_schema.session_variables and EXPLAIN FORMAT=...
func TestShowStatementsForTools(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE sh (id INT PRIMARY KEY)")
	for _, tc := range []struct{ sql, want string }{
		{"SHOW OPEN TABLES LIKE 'sh'", "cobaltdb|sh|0|0"},
		{"SHOW DATABASES LIKE 'info%'", "information_schema"},
		{"SELECT VARIABLE_VALUE FROM performance_schema.session_variables WHERE VARIABLE_NAME = 'autocommit'", "ON"}, // MySQL 8.4 writes switches as ON/OFF
		{"SHOW MASTER STATUS", ""},
		{"SHOW BINARY LOG STATUS", ""},
		{"SHOW REPLICA STATUS", ""},
		{"SHOW REPLICAS", ""}, // no replicas registered
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, sql := range []string{"SHOW PRIVILEGES", "SHOW PLUGINS", "SHOW STORAGE ENGINES", "EXPLAIN FORMAT=JSON SELECT * FROM sh", "EXPLAIN FORMAT = TREE SELECT * FROM sh"} {
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if !rows.Next() {
			t.Errorf("%s: no rows", sql)
		}
		_ = rows.Close()
	}
	if _, err := db.Query(ctx, "SHOW BINARY LOGS"); !errors.Is(err, engine.ErrNoBinaryLogging) {
		t.Errorf("SHOW BINARY LOGS: %v, want ErrNoBinaryLogging (MySQL 1381)", err)
	}
}
