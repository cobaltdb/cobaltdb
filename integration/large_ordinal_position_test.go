package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// A GROUP BY / ORDER BY position written past 2147483647 is the value's low
// 32 bits in MySQL (sql/sql_resolver.cc find_order_in_list, 8.4: `uint
// count = (uint)order_item->val_int()`), so 4294967297 is column 1 and
// 4294967298 column 2, while 4294967296 (low half 0), 4294967299 (past the
// select list) and 18446744073709551615 (low half past 2147483647) are
// 1054, named as written. CobaltDB reported 1054 for every position past
// 2147483647 (#56). The wanted results are MySQL 8.4.13's and 8.0.46's
// (identical). The data tell column 1 (k) from column 2 (g), and the
// secondary key k orders g's ties.
var largeOrdinalCases = []struct{ sql, want string }{
	{`SELECT k, g FROM qd ORDER BY 4294967297, k`, "3|2;5|1;9|1"},
	{`SELECT k, g FROM qd ORDER BY 4294967298, k`, "5|1;9|1;3|2"},
	{`SELECT k, g FROM qd ORDER BY 04294967298, k`, "5|1;9|1;3|2"},
	{`SELECT k, g FROM qd ORDER BY 8589934593, k`, "3|2;5|1;9|1"},
	{`SELECT k, g FROM qd ORDER BY 4294967298 DESC, k`, "3|2;5|1;9|1"},
	{`SELECT k, g FROM qd ORDER BY 9223372036854775809, k`, "3|2;5|1;9|1"},
	{`SELECT k, g FROM qd ORDER BY 18446744069414584322, k`, "5|1;9|1;3|2"},
	{`SELECT k, g FROM qd ORDER BY 4294967298, k LIMIT 2`, "5|1;9|1"},
	{`SELECT * FROM qd ORDER BY 4294967298, 4294967297`, "5|1;9|1;3|2"},
	// #52's constants stay constants: past 2^64-1, decimal.
	{`SELECT k, g FROM qd ORDER BY 18446744073709551617, k`, "3|2;5|1;9|1"},
	{`SELECT k, g FROM qd ORDER BY 4294967297.0, g, k`, "5|1;9|1;3|2"},
	// Grouped, ROLLUP.
	{`SELECT g, COUNT(*) FROM qd GROUP BY 4294967297`, "2|1;1|2"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 4294967297 ORDER BY 4294967297`, "1|2;2|1"},
	{`SELECT g, SUM(k) AS s FROM qd GROUP BY g ORDER BY 4294967298`, "2|3;1|14"},
	{`SELECT g, SUM(k) AS s FROM qd GROUP BY g ORDER BY 4294967298 DESC`, "1|14;2|3"},
	{`SELECT g, SUM(k) AS s FROM qd GROUP BY 4294967297 WITH ROLLUP`, "1|14;2|3;NULL|17"},
	{`SELECT g, SUM(k) AS s, GROUPING(g) AS gg FROM qd GROUP BY 4294967297 WITH ROLLUP`, "1|14|0;2|3|0;NULL|17|1"},
	{`SELECT g, SUM(k) AS s FROM qd GROUP BY 4294967297 WITH ROLLUP ORDER BY 4294967298`, "2|3;1|14;NULL|17"},
	// Derived tables, set operations, CTEs, joins.
	{`SELECT * FROM (SELECT k, g FROM qd ORDER BY 4294967298, k LIMIT 2) d ORDER BY 4294967297`, "5|1;9|1"},
	{`SELECT d.g, COUNT(*) FROM (SELECT k, g FROM qd) d GROUP BY 4294967297 ORDER BY 1`, "1|2;2|1"},
	{`SELECT k, g FROM qd UNION SELECT 1, 7 ORDER BY 4294967298, 4294967297`, "5|1;9|1;3|2;1|7"},
	{`SELECT * FROM (SELECT k, g FROM qd UNION ALL SELECT 4, 0 ORDER BY 4294967298, 1 LIMIT 3) d`, "4|0;5|1;9|1"},
	{`WITH c AS (SELECT k, g FROM qd) SELECT * FROM c ORDER BY 4294967298, 4294967297`, "5|1;9|1;3|2"},
	{`SELECT a.k, b.g FROM qd a JOIN qd b ON a.k = b.k ORDER BY 4294967298, 4294967297`, "5|1;9|1;3|2"},
	// GROUP_CONCAT's ORDER BY positions name its arguments.
	{`SELECT GROUP_CONCAT(k ORDER BY 4294967297) FROM qd`, "3,5,9"},
	{`SELECT GROUP_CONCAT(k, g ORDER BY 4294967298) FROM qd`, "51,91,32"},
	{`SELECT k, (SELECT g FROM qd i WHERE i.k = o.k ORDER BY 4294967297) AS q FROM qd o ORDER BY 4294967297`, "3|2;5|1;9|1"},
}

var largeOrdinalErrors = []struct {
	sql  string
	code uint16
	text string
}{
	{`SELECT k, g FROM qd ORDER BY 4294967296, k`, 1054, "Unknown column '4294967296' in 'order clause'"},
	{`SELECT k, g FROM qd ORDER BY 4294967299, k`, 1054, "Unknown column '4294967299' in 'order clause'"},
	{`SELECT k, g FROM qd ORDER BY 6442450945, k`, 1054, "Unknown column '6442450945' in 'order clause'"},
	{`SELECT k, g FROM qd ORDER BY 18446744073709551614, k`, 1054, "Unknown column '18446744073709551614' in 'order clause'"},
	{`SELECT k, g FROM qd ORDER BY 18446744073709551615, k`, 1054, "Unknown column '18446744073709551615' in 'order clause'"},
	{`SELECT k, g FROM qd WHERE 1 = 0 ORDER BY 4294967296`, 1054, "Unknown column '4294967296' in 'order clause'"},
	{`SELECT * FROM qd ORDER BY 4294967299`, 1054, "Unknown column '4294967299' in 'order clause'"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 4294967296`, 1054, "Unknown column '4294967296' in 'group statement'"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 4294967299`, 1054, "Unknown column '4294967299' in 'group statement'"},
	{`SELECT g, COUNT(*) FROM qd GROUP BY 18446744073709551615`, 1054, "Unknown column '18446744073709551615' in 'group statement'"},
	{`SELECT k, g FROM qd UNION ALL SELECT 1, 7 ORDER BY 4294967296`, 1054, "Unknown column '4294967296' in 'order clause'"},
	{`SELECT k, g FROM qd UNION ALL SELECT 1, 7 ORDER BY 4294967299`, 1054, "Unknown column '4294967299' in 'order clause'"},
	{`SELECT a.k, b.g FROM qd a JOIN qd b ON a.k = b.k ORDER BY 4294967296`, 1054, "Unknown column '4294967296' in 'order clause'"},
	{`CREATE VIEW v56c AS SELECT k, g FROM qd ORDER BY 4294967296`, 1054, "Unknown column '4294967296' in 'order clause'"},
}

// Views keep MySQL's column for a large position.
var largeOrdinalViews = []string{
	`CREATE VIEW v56 AS SELECT k, g FROM qd ORDER BY 4294967298, k`,
	`CREATE VIEW v56b AS SELECT g, COUNT(*) AS n FROM qd GROUP BY 4294967297`,
}

var largeOrdinalViewCases = []struct{ sql, want string }{
	{`SELECT * FROM v56`, "5|1;9|1;3|2"},
	{`SELECT * FROM v56b ORDER BY 1`, "1|2;2|1"},
}

func TestLargeOrdinalPosition(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range append(append([]string{}, numericOrdinalSetup...), largeOrdinalViews...) {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range append(append([]struct{ sql, want string }{}, largeOrdinalCases...), largeOrdinalViewCases...) {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	for _, tc := range largeOrdinalErrors {
		var got string
		if strings.HasPrefix(tc.sql, "CREATE") {
			if _, err := db.Exec(ctx, tc.sql); err != nil {
				got = "ERR:" + err.Error()
			}
		} else {
			got = rowsToStr(t, db, ctx, tc.sql)
		}
		if !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, tc.text) {
			t.Errorf("%s = %q, want an error with %q", tc.sql, got, tc.text)
		}
	}
	// The stored view names the column (MySQL: order by `qd`.`g`,`qd`.`k`).
	// A GROUP BY position is written as given (MySQL: group by `qd`.`g`),
	// GROUP BY 1 too: a difference of positions in general, not of large
	// ones, so v56b is checked by its rows only.
	for view, want := range map[string]string{"v56": "order by `qd`.`g`,`qd`.`k`"} {
		got := rowsToStr(t, db, ctx, "SHOW CREATE VIEW "+view)
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE VIEW %s = %q, want %q", view, got, want)
		}
	}
}

// Over the MySQL protocol: text queries and COM_STMT_PREPARE + EXECUTE.
func TestLargeOrdinalPositionOverProtocol(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, q := range append(append([]string{}, numericOrdinalSetup...), largeOrdinalViews...) {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	collect := func(rows *sql.Rows) (string, error) {
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			return "", err
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", err
			}
			cells := make([]string, len(cols))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";"), rows.Err()
	}
	for _, tc := range append(append([]struct{ sql, want string }{}, largeOrdinalCases...), largeOrdinalViewCases...) {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got, err := collect(rows); err != nil || got != tc.want {
			t.Errorf("execute %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		_ = stmt.Close()
	}
	for _, tc := range largeOrdinalErrors {
		// COM_STMT_PREPARE of CREATE VIEW checks nothing here, whatever
		// the position (MySQL resolves the query): not a large-position
		// difference.
		for _, prepare := range []bool{false, !strings.HasPrefix(tc.sql, "CREATE")} {
			var err error
			if prepare {
				var stmt *sql.Stmt
				if stmt, err = db.PrepareContext(ctx, tc.sql); err == nil {
					_ = stmt.Close()
				}
			} else if strings.HasPrefix(tc.sql, "CREATE") {
				_, err = db.ExecContext(ctx, tc.sql)
			} else {
				var rows *sql.Rows
				if rows, err = db.QueryContext(ctx, tc.sql); err == nil {
					_, err = collect(rows)
				}
			}
			var me *mysql.MySQLError
			if !errors.As(err, &me) || me.Number != tc.code || !strings.HasPrefix(me.Message, tc.text) {
				t.Errorf("prepare=%v %s: %v, want %d %q", prepare, tc.sql, err, tc.code, tc.text)
			}
		}
	}
}
