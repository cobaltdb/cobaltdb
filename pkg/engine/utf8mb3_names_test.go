package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// utf8mb3 (and MySQL's old name utf8) collations were reported as
// utf8mb4 ones. A dump of such a table then declared utf8mb4 columns, and
// a long key (Joomla's varchar(1000) primary key, 3000 bytes in utf8mb3)
// went past MySQL's 3072-byte key limit: the table did not load into
// MySQL. The PRIMARY KEY's prefix length (id(100)) was dropped as well.
func TestUTF8MB3NamesAndPrimaryKeyPrefix(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE m3 (id varchar(1000) NOT NULL, name varchar(50) COLLATE utf8_unicode_ci, n varchar(9), PRIMARY KEY (id(100))) DEFAULT CHARSET=utf8mb3",
		"INSERT INTO m3 VALUES ('a', 'Ab', 'x')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	text := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		n := len(rows.Columns())
		for rows.Next() {
			vals := make([]interface{}, n)
			ptrs := make([]interface{}, n)
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, n)
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return strings.Join(out, ";")
	}
	ddl := text("SHOW CREATE TABLE m3")
	for _, want := range []string{
		"`name` varchar(50) CHARACTER SET utf8mb3 COLLATE utf8mb3_unicode_ci DEFAULT NULL,",
		"`n` varchar(9) DEFAULT NULL,",
		"PRIMARY KEY (`id`(100))",
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb3",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, ddl)
		}
	}
	if strings.Contains(ddl, "COLLATE=") {
		t.Errorf("default utf8mb3 collation named: %s", ddl)
	}
	if got := text("SELECT COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME, CHARACTER_OCTET_LENGTH FROM information_schema.COLUMNS WHERE TABLE_NAME = 'm3' ORDER BY ORDINAL_POSITION"); got != "id|utf8mb3|utf8mb3_general_ci|3000;name|utf8mb3|utf8mb3_unicode_ci|150;n|utf8mb3|utf8mb3_general_ci|27" {
		t.Errorf("COLUMNS: %s", got)
	}
	// Comparisons still fold under the _ci collations.
	if got := text("SELECT COUNT(*) FROM m3 WHERE name = 'ab' AND n = 'X'"); got != "1" {
		t.Errorf("case-insensitive match: %s", got)
	}
}
