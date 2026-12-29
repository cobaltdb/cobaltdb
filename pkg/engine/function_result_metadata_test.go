package engine

import (
	"context"
	"strings"
	"testing"
)

// Over an empty table (a COM_STMT_PREPARE probe reads no rows) results
// take MySQL 8.4's types and NOT NULL flags from the statement alone:
// RAND() and CAST AS DOUBLE are DOUBLE, NULLIF of a VARCHAR column its
// VARCHAR(n), IS_IPV4/IS_UUID integers, and FIELD, INTERVAL, IS_IPV4 and
// predicates or number casts of NOT NULL operands are NOT NULL.
func TestFunctionResultMetadataWithoutRows(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE fm (a VARCHAR(5) NOT NULL, b VARCHAR(5), n INT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SELECT RAND(), CAST(a AS DOUBLE), IS_IPV4(a), IS_UUID(a), FIELD(b, 'x'), INTERVAL(NULL, 1), "+
		"a LIKE 'x', n IN (1, 2), REGEXP_LIKE(a, 'x'), LOCATE('x', a), CAST(a AS SIGNED), NULLIF(a, 'x'), FIND_IN_SET(b, 'x') FROM fm")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	origins := rows.ColumnOrigins()
	_ = rows.Close()
	if got, want := strings.Join(hints[:4], "|"), "DOUBLE|DOUBLE|BIGINT(1)|BIGINT(1)"; got != want {
		t.Errorf("hints\n got  %s\n want %s", got, want)
	}
	if hints[11] != "VARCHAR(5)" {
		t.Errorf("NULLIF(a, 'x') typed %s, want VARCHAR(5)", hints[11])
	}
	var notNull []string
	for _, o := range origins {
		if o.NotNull {
			notNull = append(notNull, "1")
		} else {
			notNull = append(notNull, "0")
		}
	}
	if got, want := strings.Join(notNull, ""), "1110111111100"; got != want {
		t.Errorf("NOT NULL flags\n got  %s\n want %s", got, want)
	}
}
