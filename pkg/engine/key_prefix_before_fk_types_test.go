package engine

import (
	"context"
	"strings"
	"testing"
)

// TestKeyPrefixErrorBeforeForeignKeyTypes: MySQL 8.4 prepares a CREATE
// TABLE's keys before its foreign keys, so a bad prefix length (1089) is
// reported before a column type mismatch (3780).
func TestKeyPrefixErrorBeforeForeignKeyTypes(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx, "CREATE TABLE kp (u INT PRIMARY KEY)")
	_, err = db.Exec(ctx, "CREATE TABLE kc (id INT PRIMARY KEY, b BIGINT, c INT, FOREIGN KEY (b) REFERENCES kp (u), KEY (c(3)))")
	if err == nil || !strings.Contains(err.Error(), "Incorrect prefix key") {
		t.Fatalf("got %v, want 1089", err)
	}
}
