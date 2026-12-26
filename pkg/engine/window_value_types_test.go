package engine

import (
	"strings"
	"testing"
)

// Window functions returning their argument's value take MySQL 8.4's
// types also over no rows (an empty result, a COM_STMT_PREPARE probe):
// they were VARCHAR, so binary results sent their numbers as text, and
// MAX of a TIMESTAMP(3) was a DECIMAL. BIT_* are BIGINT UNSIGNED NOT NULL.
func TestWindowValueTypesWithoutRows(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE wvt (id INT PRIMARY KEY, si SMALLINT, ts TIMESTAMP(3) NULL, c CHAR(3), e ENUM('a','bb'), y YEAR, s VARCHAR(7))")
	rows, err := db.Query(ctx, "SELECT MAX(id) OVER w, MIN(si) OVER w, MAX(ts) OVER w, MIN(c) OVER w, LAG(e) OVER w, MAX(y) OVER w, FIRST_VALUE(s) OVER w, BIT_OR(id) OVER w FROM wvt WINDOW w AS (ORDER BY id)")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	origins := rows.ColumnOrigins()
	_ = rows.Close()
	if want := "BIGINT|INT|TIMESTAMP(3)|VARCHAR(3)|VARCHAR(2)|INT UNSIGNED|VARCHAR(7)|BIGINT UNSIGNED"; hints != want {
		t.Errorf("hints %s, want %s", hints, want)
	}
	if len(origins) != 8 || !origins[7].NotNull || origins[0].NotNull {
		t.Errorf("NOT NULL flags %+v: want only BIT_OR's", origins)
	}
}

// A select list holding a correlated scalar subquery that aggregates
// sends the outer query's plain columns without NOT NULL, as MySQL 8.4
// does; EXISTS is NOT NULL.
func TestCorrelatedAggregateSubqueryNullability(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE cna (id INT PRIMARY KEY, g INT)", "CREATE TABLE cnb (id INT PRIMARY KEY, aid INT)")
	for _, c := range []struct{ sql, flags string }{
		{"SELECT cna.id, (SELECT MAX(cnb.id) FROM cnb WHERE cnb.aid = cna.g) FROM cna", "00"},
		{"SELECT cna.id, cna.id + 1, (SELECT COUNT(*) FROM cnb WHERE cnb.aid = cna.g) FROM cna", "010"},
		{"SELECT cna.id, (SELECT MAX(cnb.id) FROM cnb) FROM cna", "10"},
		{"SELECT cna.id, (SELECT cnb.id FROM cnb WHERE cnb.aid = cna.g LIMIT 1) FROM cna", "10"},
		{"SELECT cna.id, EXISTS (SELECT 1 FROM cnb WHERE cnb.aid = cna.g) FROM cna", "11"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		var flags strings.Builder
		for _, o := range rows.ColumnOrigins() {
			if o.NotNull {
				flags.WriteByte('1')
			} else {
				flags.WriteByte('0')
			}
		}
		_ = rows.Close()
		if flags.String() != c.flags {
			t.Errorf("%s: NOT NULL flags %s, want %s", c.sql, flags.String(), c.flags)
		}
	}
}
