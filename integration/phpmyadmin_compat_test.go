package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Statements phpMyAdmin's server pages run: CAST(... AS CHAR CHARACTER SET
// utf8) (its database list; a parse error), information_schema.PLUGINS
// (missing) and SHOW BINLOG EVENTS (a parse error; with no binary log it
// returns no rows).
func TestPhpMyAdminServerPageQueries(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, tc := range []struct{ q, want string }{
		{"SELECT CAST('abc' AS CHAR CHARACTER SET utf8), CAST(42 AS CHAR CHARSET utf8mb4), CONVERT('x', CHAR CHARACTER SET latin1)", "abc|42|x"},
		{"SELECT PLUGIN_NAME, PLUGIN_STATUS, PLUGIN_TYPE FROM information_schema.PLUGINS ORDER BY PLUGIN_NAME", "caching_sha2_password|ACTIVE|AUTHENTICATION;InnoDB|ACTIVE|STORAGE ENGINE;mysql_native_password|ACTIVE|AUTHENTICATION"},
		{"SHOW BINLOG EVENTS", ""},
		{"SHOW BINLOG EVENTS IN 'binlog.000001' FROM 4 LIMIT 0, 10", ""},
	} {
		got := rowsToStr(t, db, ctx, tc.q)
		if got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
	rows, err := db.Query(ctx, "SHOW BINLOG EVENTS")
	if err != nil {
		t.Fatal(err)
	}
	if cols := strings.Join(rows.Columns(), ","); cols != "Log_name,Pos,Event_type,Server_id,End_log_pos,Info" {
		t.Errorf("SHOW BINLOG EVENTS columns %s", cols)
	}
	_ = rows.Close()
}
