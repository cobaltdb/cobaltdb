package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestIntegerResultTypes pins MySQL's integer typing of predicates and
// integer functions: CREATE TABLE ... AS SELECT made `i > 1 AS big` and
// an all-NULL LENGTH(v) TEXT columns (MySQL: int), and a result column of
// such an expression whose values were all NULL was declared VARCHAR
// (MySQL: BIGINT), since both were typed by their values.
func TestIntegerResultTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s (v VARCHAR(10), i INT, j JSON)")
	mustExec(t, db, ctx, "INSERT INTO s VALUES ('a', 3, '[1]'), (NULL, NULL, NULL)")
	mustExec(t, db, ctx, "CREATE TABLE t AS SELECT i > 1 AS big, v IS NULL AS nv, LENGTH(v) AS len, JSON_LENGTH(j) AS jl, CRC32(v) AS c FROM s")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 't' ORDER BY ORDINAL_POSITION"); got != "big|int;nv|int;len|int;jl|bigint;c|int unsigned" {
		t.Errorf("CTAS column types = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT big + 1, nv FROM t ORDER BY big"); got != "NULL|1;2|0" {
		t.Errorf("CTAS values = %s", got)
	}
	rows, err := db.Query(ctx, "SELECT LENGTH(NULL), NULL = 1, JSON_LENGTH(NULL), CRC32(NULL)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	want := []string{"BIGINT", "BIGINT", "BIGINT", "BIGINT UNSIGNED"}
	hints := rows.ColumnTypeHints()
	for i, w := range want {
		if i >= len(hints) || hints[i] != w {
			t.Errorf("type hints = %q, want %q", hints, want)
			break
		}
	}
}
