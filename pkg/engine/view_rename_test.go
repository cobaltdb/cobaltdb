package engine

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// TestRenameTableRenamesViews: MySQL's RENAME TABLE renames views too
// (ALTER TABLE v RENAME is 1347): a view and a table swap names in one
// statement, a failing rename undoes the ones before it, and the renamed
// view's stored definition reads back under its new name after a reopen.
func TestRenameTableRenamesViews(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	exec := func(sql string) error {
		_, err := db.Exec(ctx, sql)
		return err
	}
	must := func(sql string) {
		t.Helper()
		if err := exec(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	one := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, strings.TrimSpace(strings.ReplaceAll(fmt.Sprint(v), "\n", " ")))
		}
		return strings.Join(out, ",")
	}
	must("CREATE TABLE t (id INT PRIMARY KEY)")
	must("INSERT INTO t VALUES (1), (2)")
	must("CREATE VIEW v AS SELECT id FROM t WHERE id > 1")
	must("CREATE TABLE v_new (id INT)")

	must("RENAME TABLE v TO v_old, v_new TO v")
	if got := one("SELECT id FROM v_old"); got != "2" {
		t.Errorf("v_old: %q", got)
	}
	if got := one("SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_NAME = 'v'"); got != "BASE TABLE" {
		t.Errorf("v is %q", got)
	}

	// A failing rename (the target exists) undoes the one before it.
	if err := exec("RENAME TABLE v_old TO w, t TO v"); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("rename onto an existing table: %v", err)
	}
	if got := one("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_NAME IN ('v_old', 'w')"); got != "1" {
		t.Errorf("v_old/w after the failed rename: %q rows", got)
	}
	if got := one("SELECT id FROM v_old"); got != "2" {
		t.Errorf("v_old after the failed rename: %q", got)
	}
	if err := exec("ALTER TABLE v_old RENAME TO w"); err == nil || !strings.Contains(err.Error(), "is not BASE TABLE") {
		t.Errorf("ALTER TABLE of a view: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got := one("SELECT id FROM v_old"); got != "2" {
		t.Errorf("v_old after reopen: %q", got)
	}
	rows, err := db.Query(ctx, "SHOW CREATE VIEW v_old")
	if err != nil {
		t.Fatal(err)
	}
	rows.Next()
	var name, create, cs, coll interface{}
	if err := rows.Scan(&name, &create, &cs, &coll); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if !strings.Contains(fmt.Sprint(create), "VIEW `v_old` AS") {
		t.Errorf("SHOW CREATE VIEW v_old: %s", fmt.Sprint(create))
	}
}
