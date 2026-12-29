package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestMySQLFKNonUniqueParentError6125(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	for _, stmt := range []string{
		`CREATE TABLE fk_parent (id INT PRIMARY KEY, k INT, u INT UNIQUE, KEY (k))`,
		`CREATE TABLE fk_ok_pk (pid INT, FOREIGN KEY (pid) REFERENCES fk_parent (id))`,
		`CREATE TABLE fk_ok_u (uid INT, FOREIGN KEY (uid) REFERENCES fk_parent (u))`,
	} {
		if _, err := db.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// Non-unique parent key must fail with MySQL 8.4 error 6125 / HY000.
	_, err = db.Exec(ctx, `CREATE TABLE fk_child (k INT, CONSTRAINT fk_c FOREIGN KEY (k) REFERENCES fk_parent (k))`)
	if err == nil {
		t.Fatal("expected error 6125 for FK referencing non-unique key")
	}
	if code := mysqlErrorCode(err); code != 6125 {
		t.Fatalf("error code = %d (%v), want 6125", code, err)
	}
	if state := mysqlSQLState(6125); state != "HY000" {
		t.Fatalf("SQLSTATE(6125) = %q, want HY000", state)
	}

	// @@restrict_fk_on_non_standard_key reports 1 (ON).
	var val int64
	if err := db.QueryRow(ctx, `SELECT @@restrict_fk_on_non_standard_key`).Scan(&val); err != nil || val != 1 {
		t.Fatalf("@@restrict_fk_on_non_standard_key = (%d, %v), want (1, nil)", val, err)
	}
}
