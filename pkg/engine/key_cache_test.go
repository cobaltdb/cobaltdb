package engine

import (
	"strings"
	"testing"
)

// CACHE INDEX and LOAD INDEX INTO CACHE answer like MySQL's InnoDB: a
// note per table, errors for missing tables and views, 1284 for a key
// cache other than the default one.
func TestKeyCacheStatements(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE ci (a INT PRIMARY KEY)", "CREATE VIEW civ AS SELECT 1")
	if got := queryRowsText(t, db, ctx, "CACHE INDEX ci KEY (PRIMARY), nope IN default"); got != "cobaltdb.ci,assign_to_keycache,note,The storage engine for the table doesn't support assign_to_keycache cobaltdb.nope,assign_to_keycache,Error,Table 'cobaltdb.nope' doesn't exist cobaltdb.nope,assign_to_keycache,status,Operation failed" {
		t.Errorf("CACHE INDEX: %q", got)
	}
	if got := queryRowsText(t, db, ctx, "LOAD INDEX INTO CACHE ci IGNORE LEAVES, civ"); got != "cobaltdb.ci,preload_keys,note,The storage engine for the table doesn't support preload_keys cobaltdb.civ,preload_keys,Error,'cobaltdb.civ' is not BASE TABLE cobaltdb.civ,preload_keys,status,Operation failed" {
		t.Errorf("LOAD INDEX INTO CACHE: %q", got)
	}
	if _, err := db.Query(ctx, "CACHE INDEX ci IN k1"); err == nil || !strings.Contains(err.Error(), "Unknown key cache 'k1'") {
		t.Errorf("unknown key cache: %v", err)
	}
}
