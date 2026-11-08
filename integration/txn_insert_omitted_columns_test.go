package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Inside an explicit transaction INSERT builds rows in a per-transaction
// scratch buffer. A column the INSERT left out and that has no default
// kept the value the previous INSERT of the transaction had put in that
// position - of another table, or of the same table with another column
// list - instead of NULL. Keycloak's first start failed on it: a role
// row got the ID of the row inserted just before into another table in
// its REALM column, which then failed its foreign key.
func TestTransactionInsertOmittedColumnsAreNull(t *testing.T) {
	db, err := engine.Open(t.TempDir()+"/omit.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE a (c1 TEXT, c2 TEXT, c3 TEXT, id TEXT PRIMARY KEY)",
		"CREATE TABLE b (id TEXT PRIMARY KEY, x TEXT, y TEXT, z TEXT)",
		"CREATE TABLE r (id TEXT PRIMARY KEY)",
		"CREATE TABLE c (id TEXT PRIMARY KEY, name TEXT, realm TEXT REFERENCES r (id), note TEXT DEFAULT 'd')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		"INSERT INTO a (c1, c2, c3, id) VALUES ('p', 'q', 'r', 'A-ID')",
		"INSERT INTO b (id, x) VALUES ('B1', 'xx')",
		"INSERT INTO b (id, x, y, z) VALUES ('B2', 'x2', 'y2', 'z2')",
		"INSERT INTO b (id) VALUES ('B3')",
		"INSERT INTO c (id, name) VALUES ('C1', 'n')", // realm omitted: NULL passes its foreign key
	} {
		if _, err := tx.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]string{
		"SELECT id, x, y, z FROM b ORDER BY id": "B1 xx <nil> <nil>|B2 x2 y2 z2|B3 <nil> <nil> <nil>",
		"SELECT id, name, realm, note FROM c":   "C1 n <nil> d",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		cols := rows.Columns()
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, fmt.Sprint(v))
			}
			got = append(got, strings.Join(parts, " "))
		}
		rows.Close()
		if strings.Join(got, "|") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, "|"), want)
		}
	}
}
