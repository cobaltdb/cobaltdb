package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// BLOB, BINARY and VARBINARY columns have no collation. Since their
// lengths were reported (426325b) they counted as text columns and took
// the table's default collation: SHOW CREATE TABLE wrote `blob COLLATE
// utf8mb4_unicode_ci`, which MySQL refuses (1253; dumps of Kimai,
// Metabase and Mautic lost those tables when loaded into MySQL), and a
// _ci table default made them compare case-insensitively.
func TestBinaryColumnsHaveNoCollation(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE sb (id varchar(9) NOT NULL, data blob NOT NULL, vb varbinary(5), t text, PRIMARY KEY (id)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
		"INSERT INTO sb VALUES ('x', 'Abc', 'Q', 'z')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	one := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var a, b interface{}
			if len(rows.Columns()) == 2 {
				if err := rows.Scan(&a, &b); err != nil {
					t.Fatal(err)
				}
			} else if err := rows.Scan(&a); err != nil {
				t.Fatal(err)
			}
			if len(rows.Columns()) == 2 {
				out = append(out, toText(a)+" "+toText(b))
			} else {
				out = append(out, toText(a))
			}
		}
		return strings.Join(out, ",")
	}
	if got := one("SELECT COUNT(*) FROM sb WHERE data = 'abc'"); got != "0" {
		t.Errorf("blob compared case-insensitively: %s", got)
	}
	if got := one("SELECT COUNT(*) FROM sb WHERE t = 'Z'"); got != "1" {
		t.Errorf("text column lost the table collation: %s", got)
	}
	ddl := one("SHOW CREATE TABLE sb")
	if !strings.Contains(ddl, "`data` blob NOT NULL,") || !strings.Contains(ddl, "`vb` varbinary(5) DEFAULT NULL,") {
		t.Errorf("SHOW CREATE TABLE: %s", ddl)
	}
	if got := one("SELECT COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'sb' AND COLUMN_NAME IN ('data', 'vb') ORDER BY ORDINAL_POSITION"); got != "data NULL,vb NULL" {
		t.Errorf("COLLATION_NAME: %s", got)
	}
}

func toText(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		return string(x)
	case string:
		return x
	default:
		return fmt.Sprint(x)
	}
}
