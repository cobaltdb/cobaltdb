package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSetColumnOrdersByBitmask pins MySQL's ORDER BY of a SET column: by
// its bit mask (” < 'b' < 'c' < 'a,c' of SET('a','b','c')), not its text.
func TestSetColumnOrdersByBitmask(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, st SET('a','b','c'))")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 'a,c'), (2, ''), (3, 'b'), (4, 'c')")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM t ORDER BY st"); got != "2;3;4;1" {
		t.Errorf("ORDER BY st = %s, want 2;3;4;1", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM t ORDER BY st DESC"); got != "1;4;3;2" {
		t.Errorf("ORDER BY st DESC = %s, want 1;4;3;2", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT st, COUNT(*) FROM t GROUP BY st ORDER BY st"); got != "|1;b|1;c|1;a,c|1" {
		t.Errorf("grouped = %s", got)
	}
}

// TestCastStringToSignedReadsInteger pins MySQL's CAST of a string to
// SIGNED/UNSIGNED: the integer the string starts with, with a 1292
// warning for the rest. CAST('1e3' AS SIGNED) was 1000 and CAST('1.5' AS
// SIGNED) gave no warning.
func TestCastStringToSignedReadsInteger(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	got := rowsToStr(t, db, ctx, "SELECT CAST('1e3' AS SIGNED), CAST('1.5e1' AS UNSIGNED), CAST(' -2.7 ' AS SIGNED), CAST('42' AS SIGNED), CAST('1e3' AS DECIMAL(10,2)) + 0")
	if got != "1|1|-2|42|1000" {
		t.Errorf("casts = %s, want 1|1|-2|42|1000", got)
	}
	warnings := rowsToStr(t, db, ctx, "SHOW WARNINGS")
	for _, want := range []string{"'1e3'", "'1.5e1'", "' -2.7 '"} {
		if !strings.Contains(warnings, "Truncated incorrect INTEGER value: "+want) {
			t.Errorf("warnings lack %s:\n%s", want, warnings)
		}
	}
}

// TestDoubleOverflowAndApproximateArithmetic pins MySQL's DOUBLE results:
// EXP and POW past the double range fail with 1690 (they were NULL), and
// + - * of an approximate operand (exponent literal, DOUBLE column) is
// double arithmetic: 0.1e0 + 0.2e0 is 0.30000000000000004 and differs from
// 0.3e0 (it was rounded to 0.3, as DECIMAL arithmetic is).
func TestDoubleOverflowAndApproximateArithmetic(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, sql := range []string{"SELECT EXP(710)", "SELECT POW(10, 309)", "SELECT POW(0, -1)"} {
		if _, err := db.Query(ctx, sql); err == nil || !strings.Contains(err.Error(), "DOUBLE value is out of range") {
			t.Errorf("%s: err = %v", sql, err)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE d (a DOUBLE, b DOUBLE, m DECIMAL(5,2))")
	mustExec(t, db, ctx, "INSERT INTO d VALUES (0.1, 0.2, 0.1)")
	got := rowsToStr(t, db, ctx, "SELECT 0.1e0 + 0.2e0 = 0.3e0, a + b = 0.3, a + b, m + 0.2 = 0.3, 0.1 + 0.2 = 0.3 FROM d")
	if got != "false|false|0.30000000000000004|true|true" {
		t.Errorf("got %s, want false|false|0.30000000000000004|true|true", got)
	}
}
