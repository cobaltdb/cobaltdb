package integration

import (
	"context"
	"strings"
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
	want := []string{"BIGINT", "BIGINT(1)", "BIGINT", "BIGINT UNSIGNED"} // NULL = 1 is LONGLONG of length 1
	hints := rows.ColumnTypeHints()
	for i, w := range want {
		if i >= len(hints) || hints[i] != w {
			t.Errorf("type hints = %q, want %q", hints, want)
			break
		}
	}
}

// TestIntegerArithmeticTypes pins MySQL's types of integer arithmetic in
// CREATE TABLE ... AS SELECT and view columns: int up to INT's display
// length (TINYINT + 1, SMALLINT * 2, -i), bigint past it (i - i, BIGINT +
// 1); a view column of t + 1 was text. DECIMAL arithmetic with an INT
// counts its 10 digits (i + d is DECIMAL(13,2); it was DECIMAL(65,2)).
func TestIntegerArithmeticTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s (t TINYINT, sm SMALLINT, i INT, b BIGINT, d DECIMAL(5,2))")
	mustExec(t, db, ctx, "INSERT INTO s VALUES (1, 2, 3, 4, 1.5), (NULL, NULL, NULL, NULL, NULL)")
	mustExec(t, db, ctx, "CREATE TABLE t AS SELECT t + 1 a, sm * 2 b, i - i c, b + 1 d, -i f, i + d m, i * 1.0 o FROM s")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 't' ORDER BY ORDINAL_POSITION"); got != "a|int;b|int;c|bigint;d|bigint;f|int;m|decimal(13,2);o|decimal(12,1)" {
		t.Errorf("CTAS column types = %s", got)
	}
	mustExec(t, db, ctx, "CREATE VIEW v AS SELECT t + 1 a, i * i b FROM s")
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'v' ORDER BY ORDINAL_POSITION"); got != "a|int;b|bigint" {
		t.Errorf("view column types = %s", got)
	}
}

// TestSetColumnAndFunctionalKeyMetadata pins information_schema details
// MySQL reports: a SET column's CHARACTER_MAXIMUM_LENGTH is its members
// joined by commas (it was the longest member), and a functional key
// part's EXPRESSION is MySQL's canonical text with NULLABLE derived from
// the expression; keys over virtual columns sort last.
func TestSetColumnAndFunctionalKeyMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g (id INT PRIMARY KEY, a INT NOT NULL, b VARCHAR(20), h SET('pp','q'), KEY fx ((a + 1)), KEY fb ((UPPER(b))), INDEX pre (b(5)))")
	if got := rowsToStr(t, db, ctx, "SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS WHERE TABLE_NAME = 'g' AND COLUMN_NAME = 'h'"); got != "4" {
		t.Errorf("SET length = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT INDEX_NAME, IFNULL(NULLABLE, 'n'), EXPRESSION FROM information_schema.STATISTICS WHERE TABLE_NAME = 'g' AND EXPRESSION IS NOT NULL ORDER BY 1"); got != "fb|YES|upper(`b`);fx||(`a` + 1)" {
		t.Errorf("functional key parts = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SHOW INDEX FROM g"); !strings.Contains(got, "|pre|") || strings.Index(got, "|pre|") > strings.Index(got, "|fx|") {
		t.Errorf("SHOW INDEX order = %s", got)
	}
}

// TestDoubleAndCountTypes pins MySQL's types of COUNT (BIGINT also over
// no rows), SUM/AVG of a DOUBLE column and arithmetic with a DOUBLE
// operand or a float argument (DOUBLE): over no rows or NULLs they were
// declared VARCHAR.
func TestDoubleAndCountTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE m (id INT PRIMARY KEY, d DECIMAL(6,2), g DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO m VALUES (1, NULL, NULL)")
	for _, tc := range []struct {
		sql  string
		args []interface{}
		want []string
	}{
		{"SELECT COUNT(*), SUM(g), AVG(g), STDDEV(g) FROM m WHERE id > 5", nil, []string{"BIGINT", "DOUBLE", "DOUBLE", "DOUBLE"}},
		{"SELECT d * ?, g + 1, id / 2e0 FROM m", []interface{}{2.5}, []string{"DOUBLE", "DOUBLE", "DOUBLE"}},
	} {
		rows, err := db.Query(ctx, tc.sql, tc.args...)
		if err != nil {
			t.Fatal(err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		if strings.Join(hints, ",") != strings.Join(tc.want, ",") {
			t.Errorf("%s: hints %q, want %q", tc.sql, hints, tc.want)
		}
	}
}
