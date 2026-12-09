package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// A written ORDER BY position of a grouped query over a derived table
// names the result column at that position after its stars are expanded
// (#86): SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY
// x.v, x.w ORDER BY 3 sorts by k, and SELECT x.*, x.v ... ORDER BY 2 by
// the star's w, not the second select item. CobaltDB resolved positions
// over the unexpanded select list: one at or past a star stayed a number,
// sorted as a constant, and one past a star named the wrong item.
// Covered: unqualified and qualified stars, explicit items before and
// after them, number and string items after a star (a number item is
// resolved wrapped as n + 0), DISTINCT, HAVING, repeated labels, aliases spelling a star column, source
// NULLs, aggregates after the star, ASC/DESC with secondary keys,
// LIMIT/OFFSET, a window, empty inputs, bare aliases, and positions 0
// and past the expanded width (1054). MySQL 8.4.13 and 8.0.46 agree on
// every case, over COM_QUERY and COM_STMT_PREPARE.

var groupedDerivedStarSetup = []string{
	`CREATE TABLE gds (id INT, v INT, w INT)`,
	`INSERT INTO gds VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
}

// groupedDerivedStarCases holds both pins' columns, types and rows.
var groupedDerivedStarCases = []struct{ sql, cols, types, rows string }{
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 3, 1`, "v,w,k", "INT,INT,INT", "NULL|5|NULL;5|2|5;10|3|10;15|4|15;20|1|20"},
	{`SELECT x.v AS w, x.* FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2 DESC, 3`, "w,v,w", "INT,INT,INT", "20|20|1;15|15|4;10|10|3;5|5|2;NULL|NULL|5"},
	{`SELECT x.v AS w, x.* FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 3 DESC`, "w,v,w", "INT,INT,INT", "NULL|NULL|5;15|15|4;10|10|3;5|5|2;20|20|1"},
	{`SELECT * FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2 DESC`, "v,w", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT * FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 1 DESC`, "v,w", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT *, x.w AS v FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 3`, "v,w,v", "INT,INT,INT", "20|1|1;5|2|2;10|3|3;15|4|4;NULL|5|5"},
	{`SELECT x.*, COUNT(*) AS c FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 3 DESC, 1, 2`, "id,v,c", "INT,INT,BIGINT", "1|10|1;2|5|1;2|20|1;3|NULL|1;3|15|1"},
	{`SELECT x.*, COUNT(*) AS c FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 2`, "id,v,c", "INT,INT,BIGINT", "3|NULL|1;2|5|1;1|10|1;3|15|1;2|20|1"},
	{`SELECT COUNT(*) AS c, x.*, SUM(x.v) AS s FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 4 DESC, 2`, "c,id,v,s", "BIGINT,INT,INT,DECIMAL", "1|2|20|20;1|3|15|15;1|1|10|10;1|2|5|5;1|3|NULL|NULL"},
	{`SELECT COUNT(*) AS c, x.*, SUM(x.v) AS s FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 3 DESC, 2 DESC`, "c,id,v,s", "BIGINT,INT,INT,DECIMAL", "1|2|20|20;1|3|15|15;1|1|10|10;1|2|5|5;1|3|NULL|NULL"},
	{`SELECT x.*, x.v FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 3 DESC, 2`, "v,w,v", "INT,INT,INT", "20|1|20;15|4|15;10|3|10;5|2|5;NULL|5|NULL"},
	{`SELECT x.w AS v, x.* FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2, 1`, "v,v,w", "INT,INT,INT", "5|NULL|5;2|5|2;3|10|3;4|15|4;1|20|1"},
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2, 1 LIMIT 2 OFFSET 1`, "v,w,k", "INT,INT,INT", "5|2|5;10|3|10"},
	{`SELECT x.*, COUNT(*) AS c FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 1 DESC, 2 LIMIT 3 OFFSET 1`, "id,v,c", "INT,INT,BIGINT", "3|15|1;2|5|1;2|20|1"},
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY k DESC, w`, "v,w,k", "INT,INT,INT", "20|1|20;15|4|15;10|3|10;5|2|5;NULL|5|NULL"},
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds WHERE v > 99) x GROUP BY x.v, x.w ORDER BY 3, 1`, "v,w,k", "INT,INT,INT", ""},
	{`SELECT x.*, COUNT(*) AS c FROM (SELECT id, v FROM gds WHERE v > 99) x GROUP BY x.id, x.v ORDER BY 3 DESC`, "id,v,c", "INT,INT,BIGINT", ""},
	{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) AS rn FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 3 DESC`, "v,w,rn", "INT,INT,UNSIGNED BIGINT", "NULL|5|5;15|4|4;10|3|3;5|2|2;20|1|1"},
	{`SELECT x.v AS w, x.w AS v FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT x.*, x.v + 0 AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 3 DESC, 1`, "v,w,k", "INT,INT,BIGINT", "20|1|20;15|4|15;10|3|10;5|2|5;NULL|5|NULL"},
	{`SELECT x.*, 7 AS c FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2`, "v,w,c", "INT,INT,BIGINT", "20|1|7;5|2|7;10|3|7;15|4|7;NULL|5|7"},
	{`SELECT 7 AS c, x.* FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2 DESC`, "c,v,w", "BIGINT,INT,INT", "7|20|1;7|15|4;7|10|3;7|5|2;7|NULL|5"},
	{`SELECT x.*, 'z' AS c FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 2 DESC, 3`, "v,w,c", "INT,INT,VARCHAR", "NULL|5|z;15|4|z;10|3|z;5|2|z;20|1|z"},
	{`SELECT DISTINCT x.*, COUNT(*) AS c FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 2 DESC`, "id,v,c", "INT,INT,BIGINT", "2|20|1;3|15|1;1|10|1;2|5|1;3|NULL|1"},
	{`SELECT x.*, COUNT(*) AS c FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v HAVING c >= 1 ORDER BY 2 DESC LIMIT 2`, "id,v,c", "INT,INT,BIGINT", "2|20|1;3|15|1"},
	{`SELECT x.*, SUM(x.v) AS s FROM (SELECT id, v FROM gds) x GROUP BY x.id, x.v ORDER BY 3 DESC, 1 DESC`, "id,v,s", "INT,INT,DECIMAL", "2|20|20;3|15|15;1|10|10;2|5|5;3|NULL|NULL"},
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY k`, "v,w,k", "INT,INT,INT", "NULL|5|NULL;5|2|5;10|3|10;15|4|15;20|1|20"},
}

var groupedDerivedStarErrors = []struct{ sql, msg string }{
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 0`, "Unknown column '0' in 'order clause'"},
	{`SELECT x.*, x.v AS k FROM (SELECT v, w FROM gds) x GROUP BY x.v, x.w ORDER BY 4`, "Unknown column '4' in 'order clause'"},
}

func TestGroupedDerivedStarPosition(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedDerivedStarSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedDerivedStarCases {
		rows, err := db.Query(ctx, tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		cols := strings.Join(rows.Columns(), ",")
		_ = rows.Close()
		if cols != tc.cols {
			t.Errorf("%s: columns %s, want %s", tc.sql, cols, tc.cols)
		}
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.rows {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.rows)
		}
	}
	for _, tc := range groupedDerivedStarErrors {
		if _, err := db.Query(ctx, tc.sql); err == nil || !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("%s: error %v, want %q", tc.sql, err, tc.msg)
		}
	}
}

func TestGroupedDerivedStarPositionOverProtocol(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/p?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, q := range groupedDerivedStarSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	collect := func(rows *sql.Rows) (string, string, string, error) {
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			return "", "", "", err
		}
		cts, err := rows.ColumnTypes()
		if err != nil {
			return "", "", "", err
		}
		types := make([]string, len(cts))
		for i, ct := range cts {
			types[i] = ct.DatabaseTypeName()
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", "", "", err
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
		return strings.Join(cols, ","), strings.Join(types, ","), strings.Join(out, ";"), rows.Err()
	}
	check := func(tc struct{ sql, cols, types, rows string }, typed bool) {
		matches := func(cols, types, got string) bool {
			return cols == tc.cols && got == tc.rows && (!typed || types == tc.types)
		}
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			return
		}
		if cols, types, got, err := collect(rows); err != nil || !matches(cols, types, got) {
			t.Errorf("query %s = [%s] {%s} %q (%v), want [%s] {%s} %q", tc.sql, cols, types, got, err, tc.cols, tc.types, tc.rows)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			return
		}
		defer func() { _ = stmt.Close() }()
		if rows, err = stmt.QueryContext(ctx); err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if cols, types, got, err := collect(rows); err != nil || !matches(cols, types, got) {
			t.Errorf("execute %s = [%s] {%s} %q (%v), want [%s] {%s} %q", tc.sql, cols, types, got, err, tc.cols, tc.types, tc.rows)
		}
	}
	for _, tc := range groupedDerivedStarCases {
		check(tc, true)
	}
	for _, tc := range groupedDerivedStarErrors {
		if _, err := db.QueryContext(ctx, tc.sql); err == nil || !strings.Contains(err.Error(), "1054") || !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("query %s: error %v, want 1054 %q", tc.sql, err, tc.msg)
		}
		if stmt, err := db.PrepareContext(ctx, tc.sql); err == nil {
			_, err = stmt.QueryContext(ctx)
			_ = stmt.Close()
			if err == nil || !strings.Contains(err.Error(), tc.msg) {
				t.Errorf("execute %s: error %v, want %q", tc.sql, err, tc.msg)
			}
		} else if !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("prepare %s: error %v, want %q", tc.sql, err, tc.msg)
		}
	}
}
