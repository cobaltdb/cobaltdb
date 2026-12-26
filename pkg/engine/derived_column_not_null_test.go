package engine

import (
	"strings"
	"testing"
)

// A derived table's columns keep the NOT NULL flag of what they read, as
// MySQL 8.4's merged derived table does, also beside a star over it
// (SELECT x.*, 1 lost every flag: the star's column count was unknown),
// and constants stay BIGINT in queries MySQL runs through a temporary
// table. CTAS gives such a column NOT NULL without an implicit DEFAULT 0.
func TestDerivedColumnNotNull(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE dn (id INT PRIMARY KEY, v INT NOT NULL, w INT)")
	rows, err := db.Query(ctx, "SELECT x.*, 1, x.v + 1 FROM (SELECT id, v, w FROM dn) x GROUP BY x.id, x.v, x.w")
	if err != nil {
		t.Fatal(err)
	}
	var flags []string
	for _, o := range rows.ColumnOrigins() {
		if o.NotNull {
			flags = append(flags, "1")
		} else {
			flags = append(flags, "0")
		}
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if got, want := strings.Join(flags, ""), "11011"; got != want {
		t.Errorf("NOT NULL flags %s, want %s", got, want)
	}
	if !strings.HasSuffix(hints, "|BIGINT|BIGINT") {
		t.Errorf("hints %s: the constant and x.v + 1 should be BIGINT", hints)
	}
	execAll(t, db, ctx, "CREATE TABLE dnc AS SELECT x.*, x.v + 1 AS p FROM (SELECT id, v, w FROM dn) x")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, IS_NULLABLE, IFNULL(COLUMN_DEFAULT, 'none') FROM information_schema.COLUMNS WHERE TABLE_NAME = 'dnc' ORDER BY ORDINAL_POSITION")
	if want := "id,NO,none v,NO,none w,YES,none p,NO,0"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
}
