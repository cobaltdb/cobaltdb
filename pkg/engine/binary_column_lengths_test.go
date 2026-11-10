package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Prisma's introspection (db pull) panicked on any table with a bit(1)
// column (mysql.rs: `Option::unwrap()` on a `None` value): COLUMNS had
// NULL NUMERIC_PRECISION for BIT, and NULL lengths for BINARY, VARBINARY
// and BLOB columns, where MySQL reports the width and byte lengths. A
// BINARY default's COLUMN_DEFAULT drops its 0x00 padding (0x), as MySQL's.
func TestBinaryAndBitColumnLengths(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE bl (a tinyblob, b blob, e binary(4) DEFAULT 'a', f varbinary(10), g bit(5), h bit, i binary)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH, NUMERIC_PRECISION, COLUMN_TYPE, COLUMN_DEFAULT "+
		"FROM information_schema.COLUMNS WHERE TABLE_NAME = 'bl' ORDER BY ORDINAL_POSITION")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		vals := make([]interface{}, 6)
		ptrs := make([]interface{}, 6)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			if v == nil {
				parts[i] = "NULL"
			} else {
				parts[i] = fmt.Sprint(v)
			}
		}
		got = append(got, strings.Join(parts, "|"))
	}
	want := []string{
		"a|255|255|NULL|tinyblob|NULL",
		"b|65535|65535|NULL|blob|NULL",
		"e|4|4|NULL|binary(4)|0x61",
		"f|10|10|NULL|varbinary(10)|NULL",
		"g|NULL|NULL|5|bit(5)|NULL",
		"h|NULL|NULL|1|bit(1)|NULL",
		"i|1|1|NULL|binary(1)|NULL",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("COLUMNS:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
