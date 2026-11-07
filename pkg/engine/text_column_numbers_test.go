package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A number written to a CHAR/VARCHAR/TEXT column was stored as the number.
// Because numbers and numeric strings compare as numbers, `s = '01'`
// matched a stored 1, ORDER BY s sorted such rows numerically, and
// MAX/MIN compared them as numbers. MySQL stores the number's text. This
// is checked for primary keys, secondary indexes, UPDATE and VARCHAR's
// length limit. Results are MySQL 8.4's.
func TestTextColumnsStoreNumbersAsText(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE ti (id INT PRIMARY KEY, s VARCHAR(10))",
		"INSERT INTO ti VALUES (1, 1), (2, 'abc'), (3, 10), (4, '01')",
		"CREATE TABLE pk (code VARCHAR(10) PRIMARY KEY, v INT)",
		"INSERT INTO pk VALUES (1, 1), (2.5, 2), ('03', 3)",
		"CREATE TABLE ix (id INT PRIMARY KEY, s VARCHAR(10), KEY ix_s (s))",
		"INSERT INTO ix VALUES (1, 7), (2, '7'), (3, 70)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM ti WHERE s = '01' ORDER BY id", "4"},
		{"SELECT id FROM ti WHERE s = 1 ORDER BY id", "1|4"},
		{"SELECT id FROM ti ORDER BY s, id", "4|1|3|2"},
		{"SELECT MAX(s), MIN(s) FROM ti", "abc 01"},
		{"SELECT code FROM pk WHERE code = '1'", "1"},
		{"SELECT code FROM pk WHERE code = '2.5'", "2.5"},
		{"SELECT code FROM pk ORDER BY code", "03|1|2.5"},
		{"SELECT id FROM ix WHERE s = '7' ORDER BY id", "1|2"},
		{"SELECT id FROM ix WHERE s = 7 ORDER BY id", "1|2"},
		{"SELECT id FROM ix WHERE s LIKE '7%' ORDER BY id", "1|2|3"},
		{"SELECT id FROM ix WHERE s > '65' ORDER BY id", "1|2|3"},
	} {
		if got := query(c.sql); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE ix SET s = 8 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if got := query("SELECT id FROM ix WHERE s = '8'"); got != "1" {
		t.Errorf("updated number: got %s, want 1", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO ix VALUES (4, 12345678901)"); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("11-digit number in VARCHAR(10): error %v, want data too long", err)
	}
}
