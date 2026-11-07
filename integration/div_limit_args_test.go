package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL's integer division operator (a DIV b) did not parse, and LIMIT ? /
// OFFSET ? failed when the driver sent the numbers as strings, as Node's
// mysql2 does for every execute() parameter.
func TestDivOperatorAndTextLimitArgs(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for q, want := range map[string]string{
		"SELECT 7 DIV 2":                   "3",
		"SELECT -7 DIV 2":                  "-3",
		"SELECT 7.9 DIV 2":                 "3",
		"SELECT 10 DIV 3 * 2":              "6",
		"SELECT NULL DIV 2":                "<nil>",
		"SELECT 2 + 9 DIV 4":               "4",
		"SELECT 100 DIV 7 MOD 4":           "2",
		"SELECT 9223372036854775807 DIV 2": "4611686018427387903",
	} {
		var got interface{}
		if err := db.QueryRow(ctx, q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		if fmt.Sprint(got) != want {
			t.Errorf("%s = %v, want %s", q, got, want)
		}
	}
	// A query divides by zero to NULL, as MySQL does; a data change fails.
	var div interface{}
	if err := db.QueryRow(ctx, "SELECT 1 DIV 0").Scan(&div); err != nil || div != nil {
		t.Errorf("SELECT 1 DIV 0: %v, %v; want NULL", div, err)
	}

	for _, s := range []string{
		"CREATE TABLE n (id INTEGER PRIMARY KEY)",
		"INSERT INTO n VALUES (1), (2), (3), (4), (5), (6), (7), (8)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT id FROM n ORDER BY id LIMIT ? OFFSET ?", "3", " 2")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, fmt.Sprint(id))
	}
	rows.Close()
	if strings.Join(ids, ",") != "3,4,5" {
		t.Errorf("LIMIT '3' OFFSET ' 2' = %v, want 3,4,5", ids)
	}
	if _, err := db.Query(ctx, "SELECT id FROM n LIMIT ?", "three"); err == nil {
		t.Error("LIMIT 'three' was accepted")
	}
}
