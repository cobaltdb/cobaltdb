package engine

import (
	"context"
	"strings"
	"testing"
)

// DEFAULTs MySQL 8.4 refuses: a literal DEFAULT of a TEXT, BLOB or JSON
// column (1101; outside strict mode an empty string is dropped with a
// warning), any ALTER COLUMN SET DEFAULT of one, a negative DEFAULT of an
// UNSIGNED column, an empty TIME DEFAULT, a zero date given as a number or a
// short string where NO_ZERO_DATE holds, and DECIMAL DEFAULT '12abc'
// (1366 when strict, else the number with a note).
func TestColumnDefaultsMySQLRefuses(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	if _, err := db.Exec(ctx, "CREATE TABLE a1 (id INT PRIMARY KEY, t TEXT, j JSON, dc DECIMAL(8,2))"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ q, want string }{
		{"CREATE TABLE b1 (id INT, c TEXT DEFAULT 'x')", "can't have a default value"},
		{"CREATE TABLE b2 (id INT, c BLOB DEFAULT '')", "can't have a default value"},
		{"ALTER TABLE a1 ALTER COLUMN t SET DEFAULT 'x'", "can't have a default value"},
		{"ALTER TABLE a1 ALTER COLUMN t SET DEFAULT NULL", "can't have a default value"},
		{"ALTER TABLE a1 ALTER COLUMN j SET DEFAULT ('[]')", "can't have a default value"},
		{"ALTER TABLE a1 MODIFY t TEXT DEFAULT 'x'", "can't have a default value"},
		{"CREATE TABLE b3 (id INT, c INT UNSIGNED DEFAULT -1)", "Invalid default value for 'c'"},
		{"CREATE TABLE b4 (id INT, c TIME DEFAULT '')", "Invalid default value for 'c'"},
		{"CREATE TABLE b5 (id INT, c DATE DEFAULT 0)", "Invalid default value for 'c'"},
		{"CREATE TABLE b6 (id INT, c DATETIME DEFAULT '0')", "Invalid default value for 'c'"},
		{"CREATE TABLE b7 (id INT, c DECIMAL(8,2) DEFAULT '12abc')", "invalid decimal value"},
		{"ALTER TABLE a1 ALTER COLUMN dc SET DEFAULT '1.5x'", "invalid decimal value"},
	} {
		_, err := db.Exec(ctx, tc.q)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %q", tc.q, err, tc.want)
		}
	}
	for _, q := range []string{
		"CREATE TABLE ok1 (id INT, c TEXT DEFAULT ('x'), d TEXT DEFAULT NULL)",
		"ALTER TABLE a1 ALTER COLUMN t DROP DEFAULT",
		"CREATE TABLE ok2 (id INT, c DECIMAL(8,2) DEFAULT -0.0)",
		"SET SESSION sql_mode = ''",
		"CREATE TABLE ok3 (id INT, c TEXT NOT NULL DEFAULT '', d DECIMAL(8,2) DEFAULT '10:20:30', e DATE DEFAULT 0)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := db.Exec(ctx, "CREATE TABLE b8 (id INT, c TEXT DEFAULT 'x')"); err == nil {
		t.Error("TEXT DEFAULT 'x' outside strict mode was accepted")
	}
	for q, want := range map[string]string{
		"SHOW CREATE TABLE ok2": "DEFAULT '0.00'",
		"SHOW CREATE TABLE ok3": "`d` decimal(8,2) DEFAULT '10.00'",
	} {
		got := ""
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var name, text string
			if err := rows.Scan(&name, &text); err != nil {
				t.Fatal(err)
			}
			got = text
		}
		rows.Close()
		if !strings.Contains(got, want) {
			t.Errorf("%s: %s, want %q", q, got, want)
		}
	}
	// The embedded API keeps TEXT defaults.
	if _, err := db.Exec(context.Background(), "CREATE TABLE emb (id INT, c TEXT DEFAULT 'x')"); err != nil {
		t.Errorf("embedded TEXT DEFAULT: %v", err)
	}
}
