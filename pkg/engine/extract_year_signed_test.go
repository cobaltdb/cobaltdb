package engine

import (
	"strings"
	"testing"
)

// EXTRACT(YEAR FROM d) is a signed int, unlike the unsigned YEAR(d):
// EXTRACT(YEAR FROM d) - 3000 is -976, CTAS makes it int, and view and
// CHECK texts keep EXTRACT. A temporary table (DISTINCT, GROUP BY) sends
// small integer functions as INT, as MySQL 8.4 stores them.
func TestExtractYearIsSigned(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ey (d DATE, CHECK (EXTRACT(YEAR FROM d) > 1900))",
		"INSERT INTO ey VALUES ('2024-03-04')",
		"CREATE TABLE eyc AS SELECT EXTRACT(YEAR FROM d) a, EXTRACT(YEAR FROM d) + 1 b, YEAR(d) c FROM ey",
		"CREATE VIEW eyv AS SELECT EXTRACT(YEAR FROM d) a FROM ey")
	if got, want := queryRowsText(t, db, ctx, "SELECT EXTRACT(YEAR FROM d) - 3000 FROM ey"), "-976"; got != want {
		t.Errorf("EXTRACT(YEAR FROM d) - 3000 = %s, want %s", got, want)
	}
	if _, err := db.Query(ctx, "SELECT YEAR(d) - 3000 FROM ey"); err == nil {
		t.Error("YEAR(d) - 3000: want 1690")
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'eyc' ORDER BY ORDINAL_POSITION"), "int int year"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
	for _, c := range []struct{ q, want string }{
		{"SHOW CREATE VIEW eyv", "extract(year from `ey`.`d`)"},
		{"SHOW CREATE TABLE ey", "extract(year from `d`)"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); !strings.Contains(got, c.want) {
			t.Errorf("%s: %s, want %s", c.q, got, c.want)
		}
	}
	rows, err := db.Query(ctx, "SELECT DISTINCT MONTH(d), MONTH(d) + 1, LENGTH(d), EXTRACT(YEAR FROM d) FROM ey")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "INT|INT|BIGINT|INT"; hints != want {
		t.Errorf("DISTINCT hints %s, want %s", hints, want)
	}
}
