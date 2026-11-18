package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestStringArithmeticIsDouble pins MySQL's DOUBLE result for arithmetic
// with a string operand: 9223372036854775807 + 'abc' is
// 9.223372036854776e18 (it stayed a BIGINT), and JSON embeds '1' + 1 as
// 2.0.
func TestStringArithmeticIsDouble(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	got := rowsToStr(t, db, ctx, "SELECT 9223372036854775807 + 'abc', '5' * '2', '7' DIV 2, JSON_ARRAY('1' + 1, '' * 'abc', '7' % 2, '3' - 1, 1 + 1)")
	if want := "9.223372036854776e+18|10|3|[2.0, 0.0, 1.0, 2.0, 2]"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// TestJSONEmbedsWholeDoubles pins MySQL's JSON text of a whole DOUBLE:
// 2.0, not 2, for DOUBLE columns, exponent literals, DOUBLE functions and
// ABS/CEIL/ROUND/SUM/AVG/MAX of DOUBLE arguments; integers and DECIMALs
// keep their forms.
func TestJSONEmbedsWholeDoubles(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jd (i INT, d DECIMAL(6,2), f DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO jd VALUES (3, 3.00, 2)")
	got := rowsToStr(t, db, ctx, "SELECT JSON_ARRAY(2e0, i, d, f, ROUND(d), ROUND(f), CEIL(f), f + 1, POW(2, 2), SQRT(4), ABS(-f), i DIV 1, LN(1)), JSON_OBJECT('a', f) FROM jd")
	if want := `[2.0, 3, 3.00, 2.0, 3, 2.0, 2.0, 3.0, 4.0, 2.0, 2.0, 3, 0.0]|{"a": 2.0}`; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT JSON_ARRAY(SUM(i), COUNT(*), MAX(f), MIN(d), SUM(f), AVG(f)) FROM jd"); got != "[3, 1, 2.0, 3.00, 2.0, 2.0]" {
		t.Errorf("aggregates = %s", got)
	}
}

// TestUnionOfDecimalAndIntegerLiteral pins MySQL's DECIMAL type for a set
// operation column with a DECIMAL branch and an integer literal branch:
// 9223372036854775807.00, also inside a derived table (the literal was
// sent as an integer, or as a float through a CTE).
func TestUnionOfDecimalAndIntegerLiteral(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE un (b DECIMAL(8,2))")
	mustExec(t, db, ctx, "INSERT INTO un VALUES (1.5)")
	for _, sql := range []string{
		"SELECT b FROM un UNION SELECT 9223372036854775807",
		"SELECT * FROM (SELECT b FROM un UNION SELECT 9223372036854775807) x",
	} {
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		if len(hints) != 1 || hints[0] != "DECIMAL(21,2)" {
			t.Errorf("%s: hints %q", sql, hints)
		}
	}
}
