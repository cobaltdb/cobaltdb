package engine

import (
	"context"
	"strings"
	"testing"
)

// `col TEXT BINARY` is the binary collation of the column's character set
// in MySQL. The attribute was ignored, so under a case-insensitive table
// default OpenEMR's lang_constants.constant_name matched 'Patient',
// 'PATIENT' and 'patient' and every translation lookup returned the wrong
// rows.
func TestBinaryColumnAttributeIsBinaryCollation(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE lc (id INT, n MEDIUMTEXT BINARY, c CHAR(36) BINARY, KEY (n(100))) COLLATE=utf8mb4_0900_ai_ci",
		"INSERT INTO lc VALUES (1, 'Patient', 'A'), (2, 'PATIENT', 'a'), (3, 'patient', 'b')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	ids := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return strings.Join(out, ",")
	}
	if got := ids("SELECT id FROM lc WHERE n = 'Patient'"); got != "1" {
		t.Errorf("n = 'Patient': %s", got)
	}
	if got := ids("SELECT id FROM lc WHERE c = 'a'"); got != "2" {
		t.Errorf("c = 'a': %s", got)
	}
	rows, err := db.Query(ctx, "SHOW CREATE TABLE lc")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var name, ddl string
	if !rows.Next() || rows.Scan(&name, &ddl) != nil {
		t.Fatal("SHOW CREATE TABLE returned nothing")
	}
	if !strings.Contains(ddl, "`n` mediumtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin") {
		t.Errorf("SHOW CREATE TABLE: %s", ddl)
	}
}
