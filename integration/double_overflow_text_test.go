package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A string holding a number past DOUBLE's range is the largest double of
// its sign in a number context, as MySQL reads it ('1e400' + 0 failed with
// "cannot add non-numeric values" and CAST('1e400' AS DOUBLE) was 0), and
// one below the range is 0. Written to a number column it is out of
// range: an error in strict mode (1264; it was 1265/1366), the column's
// limit otherwise. Expected values from MySQL 8.4.
func TestDoubleOverflowText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, c := range []struct{ expr, want string }{
		{"'1e400' + 0", "1.7976931348623157e+308"},
		{"'1e400' * 1", "1.7976931348623157e+308"},
		{"CAST('1e400' AS DOUBLE)", "1.7976931348623157e+308"},
		{"CAST('-1e400' AS DOUBLE)", "-1.7976931348623157e+308"},
		{"CAST('1e-400' AS DOUBLE)", "0"},
		{"'-1e400' < 0", "true"},
		{"'1e400x' + 0", "1.7976931348623157e+308"},
		{"ROUND('1e400')", "1.7976931348623157e+308"},
		{"CAST('1e400' AS SIGNED)", "1"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+c.expr); got != c.want {
			t.Errorf("%s = %s, want %s", c.expr, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE ov (d DOUBLE, i BIGINT)")
	for _, q := range []string{
		"INSERT INTO ov (d) VALUES ('1e400')",
		"INSERT INTO ov (d) VALUES ('-1e400')",
		"INSERT INTO ov (i) VALUES ('1e400')",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "out of range") {
			t.Errorf("%s: err %v, want out of range", q, err)
		}
	}
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO ov VALUES ('1e400', '1e400'), ('-1e400', '-1e30'), ('1e-400', '1e-400')")
	if got := rowsToStr(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "1264") || strings.Contains(got, "1265") {
		t.Errorf("non-strict warnings: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT d, i FROM ov"); got != "1.7976931348623157e+308|9223372036854775807;-1.7976931348623157e+308|-9223372036854775808;0|0" {
		t.Errorf("non-strict writes: %s", got)
	}
}
