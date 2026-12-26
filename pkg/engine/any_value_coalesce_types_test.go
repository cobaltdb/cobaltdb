package engine

import (
	"strings"
	"testing"
)

// Results read from no rows are typed as MySQL 8.4 types them: ANY_VALUE
// keeps its column's type and NOT NULL (a temporary table stores an
// integer one as BIGINT), UNIX_TIMESTAMP, PERIOD_ADD and FROM_DAYS of NOT
// NULL arguments are NOT NULL, UNIX_TIMESTAMP of an integer column is a
// BIGINT, and COALESCE/IFNULL aggregate their integer columns' types,
// NULL arguments aside.
func TestAnyValueAndCoalesceTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE av (n INT NOT NULL, d DATE NOT NULL, ti TINYINT, si SMALLINT UNSIGNED)")
	rows, err := db.Query(ctx, "SELECT ANY_VALUE(n), ANY_VALUE(d), UNIX_TIMESTAMP(d), PERIOD_ADD(n, 1), FROM_DAYS(n), "+
		"UNIX_TIMESTAMP(n), COALESCE(n, NULL), IFNULL(ti, si), IFNULL(n, ti) FROM av")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	var notNull []string
	for _, o := range rows.ColumnOrigins() {
		if o.NotNull {
			notNull = append(notNull, "1")
		} else {
			notNull = append(notNull, "0")
		}
	}
	_ = rows.Close()
	if want := "INT|DATE|BIGINT|BIGINT|DATE|BIGINT|INT|MEDIUMINT|INT"; hints != want {
		t.Errorf("hints\n got  %s\n want %s", hints, want)
	}
	if got, want := strings.Join(notNull, ""), "111111101"; got != want {
		t.Errorf("NOT NULL flags %s, want %s", got, want)
	}
	rows, err = db.Query(ctx, "SELECT ANY_VALUE(n) FROM av GROUP BY d")
	if err != nil {
		t.Fatal(err)
	}
	hints = strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if hints != "BIGINT" {
		t.Errorf("grouped ANY_VALUE(n) hint %s, want BIGINT", hints)
	}
}
