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

// A set operation's column is NOT NULL when every branch's is, as MySQL
// describes it: top-level (held or streamed), derived, through a CTE
// with a set operation body or a parenthesized branch.
func TestSetOpColumnNotNull(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE so (a INT NOT NULL, b INT, c VARCHAR(4) NOT NULL)",
		"INSERT INTO so VALUES (1, 2, 'q')")
	for q, want := range map[string]string{
		"SELECT 1 UNION SELECT 2":                                     "1",
		"SELECT a, b FROM so UNION ALL SELECT 3, 4":                   "10",
		"SELECT b FROM so UNION SELECT a FROM so":                     "0",
		"SELECT a FROM so UNION SELECT NULL":                          "0",
		"SELECT a, c FROM so INTERSECT SELECT 1, 'q'":                 "11",
		"SELECT * FROM (SELECT a, b FROM so UNION SELECT 3, 4) d":     "10",
		"SELECT * FROM (SELECT 1 UNION SELECT 2) d":                   "1",
		"(SELECT a FROM so) UNION (SELECT 4)":                         "1",
		"WITH w AS (SELECT a FROM so UNION SELECT 5) SELECT * FROM w": "1",
		// A top-level result is NOT NULL only where every operand of its
		// own operator chain is; nested set operations follow their
		// operator (INTERSECT: either side, EXCEPT: the left side).
		"SELECT a FROM so INTERSECT SELECT b FROM so":                        "0",
		"SELECT a FROM so EXCEPT SELECT b FROM so":                           "0",
		"SELECT a FROM so UNION SELECT b FROM so INTERSECT SELECT a FROM so": "1",
		"SELECT * FROM (SELECT a FROM so INTERSECT SELECT b FROM so) d":      "1",
		"SELECT * FROM (SELECT b FROM so EXCEPT SELECT a FROM so) d":         "0",
		// Under a top-level INTERSECT or EXCEPT every nested operation
		// counts as its branches do, parenthesized or not.
		"SELECT a FROM so EXCEPT (SELECT a FROM so INTERSECT SELECT b FROM so)":                        "0",
		"SELECT a FROM so INTERSECT (SELECT a FROM so EXCEPT SELECT b FROM so)":                        "0",
		"SELECT b FROM so INTERSECT SELECT a FROM so EXCEPT SELECT a FROM so":                          "0",
		"(SELECT b FROM so INTERSECT SELECT a FROM so) EXCEPT SELECT a FROM so":                        "0",
		"SELECT a FROM so UNION (SELECT a FROM so INTERSECT SELECT b FROM so) EXCEPT SELECT a FROM so": "0",
		"SELECT a FROM so UNION (SELECT a FROM so EXCEPT SELECT b FROM so)":                            "1",
		"SELECT a FROM so EXCEPT (SELECT a FROM so UNION SELECT a FROM so)":                            "1",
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
		got := flags.String()
		if got == "" {
			got = strings.Repeat("0", len(want)) // no origins: every column nullable
		}
		if got != want {
			t.Errorf("%s: NOT NULL flags %s, want %s", q, got, want)
		}
	}
	execAll(t, db, ctx, "CREATE TABLE so2 AS SELECT a, b FROM so UNION SELECT 3, 4")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'so2' ORDER BY ORDINAL_POSITION"), "a,NO b,YES"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
}
