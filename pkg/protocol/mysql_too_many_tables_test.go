package protocol

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A query block, multi-table UPDATE or multi-table DELETE joining more than
// 61 tables is MySQL's 1116; 61 tables, or views and subqueries whose
// tables add up past 61, still run. Query blocks nest 64 deep (1473).
func TestTooManyTablesInJoin(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE tm (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO tm VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	list := func(n int, sep, prefix string) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf("tm %s%d", prefix, i)
		}
		return strings.Join(parts, sep)
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM " + list(62, " JOIN ", "a"),
		"SELECT COUNT(*) FROM " + list(62, ", ", "a"),
		"SELECT (SELECT COUNT(*) FROM " + list(62, ", ", "a") + ")",
		"UPDATE " + list(62, ", ", "u") + " SET u0.id = 1",
		"DELETE u0 FROM " + list(62, ", ", "u") + " WHERE u0.id = 5",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil {
			t.Errorf("%.50s: no error", q)
			continue
		}
		if code, msg := mysqlErrorText(err, ""); code != 1116 || msg != "Too many tables; MySQL can only use 61 tables in a join" {
			t.Errorf("%.50s: %d %q", q, code, msg)
		}
	}
	// 64 nested query blocks, not 65 (1473).
	nested := func(n int) string {
		q := "SELECT 1"
		for i := 0; i < n; i++ {
			q = fmt.Sprintf("SELECT * FROM (%s) d%d", q, i)
		}
		return q
	}
	if rows, err := db.Query(ctx, nested(63)); err != nil {
		t.Errorf("63 derived tables: %v", err)
	} else {
		rows.Close()
	}
	if _, err := db.Query(ctx, nested(64)); err == nil {
		t.Error("64 derived tables: no error")
	} else if code, msg := mysqlErrorText(err, ""); code != 1473 || msg != "Too high level of nesting for select" {
		t.Errorf("64 derived tables: %d %q", code, msg)
	}
	if _, err := db.Exec(ctx, "CREATE VIEW tmv AS SELECT a0.id FROM "+list(40, " JOIN ", "a")); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM " + list(61, " JOIN ", "a"),
		"SELECT COUNT(*) FROM tmv x JOIN tmv y USING (id)",
		"SELECT COUNT(*) FROM tm WHERE id IN (SELECT a0.id FROM " + list(31, ", ", "a") + ") AND id IN (SELECT a0.id FROM " + list(31, ", ", "a") + ")",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%.50s: %v", q, err)
			continue
		}
		rows.Close()
	}
}
