package engine

import (
	"context"
	"strings"
	"testing"
)

// Temporal functions and date arithmetic return dates and times as text,
// so the MySQL protocol declared them VARCHAR. Go's driver (parseTime) and
// Python's mysqlclient then returned strings where MySQL gives dates. The
// result columns of DATE(), DATE_ADD(), d + INTERVAL, NOW(), TIME() and
// friends, and of COALESCE/IFNULL/CASE over temporal values, are now
// declared DATE, DATETIME(fsp) or TIME(fsp) by the form of their values,
// as MySQL 8.4 types them. A column that also holds other text keeps the
// plain hint.
func TestTemporalExpressionResultTypes(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE tt (id INT PRIMARY KEY, d DATE, dt DATETIME, dt6 DATETIME(6), s VARCHAR(20))",
		"INSERT INTO tt VALUES (1, '2024-02-29', '2024-02-29 13:14:15', '2024-02-29 13:14:15.123456', 'x')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	sql := "SELECT DATE_ADD(d, INTERVAL 1 DAY), DATE_SUB(dt, INTERVAL 1 HOUR), d + INTERVAL 1 MONTH, DATE(dt), TIMESTAMP(d), LAST_DAY(d), " +
		"STR_TO_DATE('2024-01-02', '%Y-%m-%d'), MAKEDATE(2024, 60), TIME(dt), SEC_TO_TIME(61), IFNULL(dt, NOW()), CASE WHEN id = 1 THEN d END, " +
		"DATE_ADD(dt6, INTERVAL 1 SECOND), COALESCE(d, '2000-01-01'), COALESCE(s, d), CONCAT(d, '') FROM tt"
	want := []string{"DATE", "DATETIME", "DATE", "DATE", "DATETIME", "DATE",
		"DATE", "DATE", "TIME", "TIME", "DATETIME", "DATE",
		"DATETIME(6)", "", "", ""}
	rows, err := db.Query(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	cols := rows.Columns()
	rows.Close()
	if len(hints) != len(want) {
		t.Fatalf("hints %v", hints)
	}
	for i, w := range want {
		got := hints[i]
		if w == "" {
			if strings.HasPrefix(got, "DATE") || strings.HasPrefix(got, "TIME") {
				t.Errorf("column %d (%s): hint %q, want a text hint", i, cols[i], got)
			}
			continue
		}
		if got != w {
			t.Errorf("column %d (%s): hint %q, want %q", i, cols[i], got, w)
		}
	}
	derived, err := db.Query(ctx, "SELECT x, MAX(x) FROM (SELECT DATE(dt) x FROM tt) q GROUP BY x")
	if err != nil {
		t.Fatal(err)
	}
	if h := derived.ColumnTypeHints(); len(h) != 2 || h[0] != "DATE" || h[1] != "DATE" {
		t.Errorf("derived temporal column hints %v, want [DATE DATE]", h)
	}
	derived.Close()

	// DATE_ADD keeps fractional seconds (MySQL 8.4's values).
	vals, err := db.Query(ctx, "SELECT DATE_ADD(dt6, INTERVAL 1 SECOND), DATE_ADD('2024-02-29 13:14:15', INTERVAL 5 MICROSECOND), DATE_ADD('2024-02-29', INTERVAL 1 MICROSECOND), DATE_SUB('2024-02-29 13:14:15.120', INTERVAL 1 DAY) FROM tt")
	if err != nil {
		t.Fatal(err)
	}
	defer vals.Close()
	var a, b, c, d interface{}
	if !vals.Next() {
		t.Fatal("no row")
	}
	if err := vals.Scan(&a, &b, &c, &d); err != nil {
		t.Fatal(err)
	}
	got := strings.Join([]string{toStr(a), toStr(b), toStr(c), toStr(d)}, "|")
	// A string operand gives six fractional digits when the result has
	// microseconds, as MySQL 8.4 prints DATE_SUB('... 13:14:15.120', ...).
	if want := "2024-02-29 13:14:16.123456|2024-02-29 13:14:15.000005|2024-02-29 00:00:00.000001|2024-02-28 13:14:15.120000"; got != want {
		t.Errorf("DATE_ADD fractions\n got %s\nwant %s", got, want)
	}
}

func toStr(v interface{}) string {
	if s, ok := v.(interface{ String() string }); ok {
		return s.String()
	}
	if s, ok := v.(string); ok {
		return s
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return ""
}
