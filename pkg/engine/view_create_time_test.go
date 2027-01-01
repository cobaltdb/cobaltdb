package engine

import (
	"path/filepath"
	"testing"
	"time"
)

// TestViewCreateTime: information_schema.TABLES.CREATE_TIME is NOT NULL
// in MySQL, and a view's is its creation time, which CREATE OR REPLACE,
// ALTER VIEW and RENAME TABLE keep and a reopen reads back; a system
// view has one too.
func TestViewCreateTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	exec := func(sql string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	createTime := func(name string) string {
		t.Helper()
		rows, err := db.Query(ctx, "SELECT CREATE_TIME FROM information_schema.TABLES WHERE TABLE_NAME = ?", name)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("%s: no TABLES row", name)
		}
		var v interface{}
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		s, ok := v.(string)
		if !ok || len(s) != len("2006-01-02 15:04:05") {
			t.Fatalf("%s: CREATE_TIME %#v", name, v)
		}
		return s
	}
	exec("CREATE TABLE t (id INT PRIMARY KEY)")
	exec("CREATE VIEW v AS SELECT id FROM t")
	created := createTime("v")
	createTime("COLUMNS") // a system view
	time.Sleep(1100 * time.Millisecond)
	exec("CREATE OR REPLACE VIEW v AS SELECT id + 1 AS x FROM t")
	exec("ALTER VIEW v AS SELECT id FROM t")
	exec("RENAME TABLE v TO w")
	if got := createTime("w"); got != created {
		t.Errorf("CREATE_TIME after REPLACE/ALTER/RENAME: %s, want %s", got, created)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := createTime("w"); got != created {
		t.Errorf("CREATE_TIME after reopen: %s, want %s", got, created)
	}
	exec("DROP VIEW w")
	exec("CREATE VIEW w AS SELECT id FROM t")
	if got := createTime("w"); got == created {
		t.Errorf("a view created again kept its old CREATE_TIME %s", got)
	}
}
