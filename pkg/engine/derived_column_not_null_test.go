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

// A derived table selecting a star, and a WITH query's CTEs (also one
// reading another, or with a column list), pass on the NOT NULL flags of
// the columns they read; a WITH query's columns had no flags at all, so
// even a joined base table's key went out nullable.
func TestStarAndCTEColumnNotNull(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sn (id INT PRIMARY KEY, a INT, b VARCHAR(5) NOT NULL)",
		"CREATE TABLE su (k INT PRIMARY KEY, v INT)")
	for q, want := range map[string]string{
		"SELECT * FROM (SELECT * FROM sn) d":                                        "101",
		"SELECT d.b, d.a FROM (SELECT sn.* FROM sn) d":                              "10",
		"WITH c AS (SELECT id, a, b FROM sn) SELECT c.id, c.a, c.b, id + 1 FROM c":  "1011",
		"WITH c AS (SELECT id FROM sn) SELECT * FROM c JOIN su ON c.id = su.k":      "110",
		"WITH c AS (SELECT id FROM sn), d AS (SELECT * FROM c) SELECT * FROM d":     "1",
		"WITH c (x, y) AS (SELECT id, a FROM sn) SELECT * FROM c":                   "10",
		"WITH c AS (SELECT id FROM sn) SELECT * FROM su LEFT JOIN c ON c.id = su.k": "100",
		"WITH c AS (SELECT COUNT(*) AS n, MAX(a) AS m FROM sn) SELECT * FROM c":     "10",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var flags strings.Builder
		for _, o := range rows.ColumnOrigins() {
			if o.NotNull {
				flags.WriteString("1")
			} else {
				flags.WriteString("0")
			}
		}
		_ = rows.Close()
		if got := flags.String(); got != want {
			t.Errorf("%s: NOT NULL flags %s, want %s", q, got, want)
		}
	}
}
