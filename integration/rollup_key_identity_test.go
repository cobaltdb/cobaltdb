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

// WITH ROLLUP nulls a rolled-up group key wherever the statement names
// the same bound column, qualified or not (#82): SELECT id AS w, COUNT(*)
// FROM dwa GROUP BY dwa.id WITH ROLLUP has NULL in w on the total row in
// MySQL, and GROUPING(id) is 1 there. CobaltDB matched group keys to select
// expressions by their text, so `id` was not `dwa.id` and the total row
// showed a group's id. Covered: reversed qualification, table aliases,
// swapped select aliases, several keys, expressions over the key, GROUPING
// in the select list and HAVING, a real NULL group next to the rolled-up
// one, aggregates of the key (which keep reading the source), joins whose
// same-named columns of different tables stay distinct, ORDER BY over the
// result, and the controls (same qualification on both sides, a literal
// key, a position). MySQL 8.4.13 and 8.0.46 agree on every case, over
// COM_QUERY and COM_STMT_PREPARE. The second list's column types differ
// from MySQL's for reasons outside ROLLUP's keys (MySQL types the keys of
// a joined ROLLUP and an ordered one BIGINT, #84), so only its names and
// rows are compared.

var rollupKeyIdentitySetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
}

// rollupKeyIdentityCases holds both pins' columns, types and rows.
var rollupKeyIdentityCases = []struct{ sql, cols, types, rows string }{
	{`SELECT id AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP`, "w,c", "INT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT dwa.id AS w, COUNT(*) AS c FROM dwa GROUP BY id WITH ROLLUP`, "w,c", "INT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT id, COUNT(*) AS c FROM dwa GROUP BY id WITH ROLLUP`, "id,c", "INT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT dwa.id, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP`, "id,c", "INT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT v AS w, w AS v, COUNT(*) AS c FROM dwa GROUP BY dwa.v, dwa.w WITH ROLLUP`, "w,v,c", "INT,INT,BIGINT", "NULL|5|1;NULL|NULL|1;5|2|1;5|NULL|1;10|3|1;10|NULL|1;15|4|1;15|NULL|1;20|1|1;20|NULL|1;NULL|NULL|5"},
	{`SELECT a.id, a.v, SUM(a.w) AS s FROM dwa a GROUP BY id, v WITH ROLLUP`, "id,v,s", "INT,INT,DECIMAL", "1|10|3;1|NULL|3;2|5|2;2|20|1;2|NULL|3;3|NULL|5;3|15|4;3|NULL|9;NULL|NULL|15"},
	{`SELECT id, v, SUM(w) AS s FROM dwa a GROUP BY a.id, a.v WITH ROLLUP`, "id,v,s", "INT,INT,DECIMAL", "1|10|3;1|NULL|3;2|5|2;2|20|1;2|NULL|3;3|NULL|5;3|15|4;3|NULL|9;NULL|NULL|15"},
	{`SELECT id, GROUPING(id) AS g, GROUPING(dwa.id) AS g2, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP`, "id,g,g2,c", "INT,BIGINT,BIGINT,BIGINT", "1|0|0|1;2|0|0|2;3|0|0|2;NULL|1|1|5"},
	{`SELECT id, GROUPING(dwa.id) AS g FROM dwa GROUP BY id WITH ROLLUP`, "id,g", "INT,BIGINT", "1|0;2|0;3|0;NULL|1"},
	{`SELECT id + 1 AS x, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP`, "x,c", "BIGINT,BIGINT", "2|1;3|2;4|2;NULL|5"},
	{`SELECT id AS w, SUM(id) AS s, MAX(dwa.id) AS m FROM dwa GROUP BY dwa.id WITH ROLLUP`, "w,s,m", "INT,DECIMAL,INT", "1|1|1;2|4|2;3|6|3;NULL|11|3"},
	{`SELECT v, COUNT(*) AS c, GROUPING(v) AS g FROM dwa GROUP BY dwa.v WITH ROLLUP`, "v,c,g", "INT,BIGINT,BIGINT", "NULL|1|0;5|1|0;10|1|0;15|1|0;20|1|0;NULL|5|1"},
	{`SELECT dwa.v, COUNT(*) AS c, GROUPING(dwa.v) AS g FROM dwa GROUP BY v WITH ROLLUP`, "v,c,g", "INT,BIGINT,BIGINT", "NULL|1|0;5|1|0;10|1|0;15|1|0;20|1|0;NULL|5|1"},
	{`SELECT id AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP HAVING id IS NULL OR id > 2`, "w,c", "INT,BIGINT", "3|2;NULL|5"},
	{`SELECT 'x' AS k, COUNT(*) AS c FROM dwa GROUP BY 'x' WITH ROLLUP`, "k,c", "VARCHAR,BIGINT", "x|5;NULL|5"},
	{`SELECT id AS w, COUNT(*) AS c FROM dwa GROUP BY 1 WITH ROLLUP`, "w,c", "INT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT IFNULL(id, -1) AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP`, "w,c", "BIGINT,BIGINT", "1|1;2|2;3|2;-1|5"},
	{`SELECT a.id AS w, COUNT(*) AS c FROM dwa a GROUP BY id WITH ROLLUP`, "w,c", "INT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT id AS w, GROUPING(a.id) AS g FROM dwa a GROUP BY id WITH ROLLUP`, "w,g", "INT,BIGINT", "1|0;2|0;3|0;NULL|1"},
	{`SELECT id + 0 AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id + 0 WITH ROLLUP`, "w,c", "BIGINT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT dwa.id + 0 AS w, COUNT(*) AS c FROM dwa GROUP BY id + 0 WITH ROLLUP`, "w,c", "BIGINT,BIGINT", "1|1;2|2;3|2;NULL|5"},
	{`SELECT id + 0 AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP ORDER BY c DESC, w`, "w,c", "BIGINT,BIGINT", "NULL|5;2|2;3|2;1|1"},
	{`SELECT id + 0 AS w, v + 0 AS u, COUNT(*) AS c FROM dwa a GROUP BY a.id, v WITH ROLLUP ORDER BY w DESC, u`, "w,u,c", "BIGINT,BIGINT,BIGINT", "3|NULL|1;3|NULL|2;3|15|1;2|NULL|2;2|5|1;2|20|1;1|NULL|1;1|10|1;NULL|NULL|5"},
	{`SELECT a.id + 0 AS k, b.id + 0 AS bk, COUNT(*) AS c FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY a.id, b.id WITH ROLLUP`, "k,bk,c", "BIGINT,BIGINT,BIGINT", "1|1|1;1|NULL|1;2|2|2;2|NULL|2;3|3|2;3|NULL|2;NULL|NULL|5"},
	{`SELECT x + 0 AS y, GROUPING(b.x) AS g, GROUPING(x) AS g2, COUNT(*) AS c FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY x WITH ROLLUP`, "y,g,g2,c", "BIGINT,BIGINT,BIGINT,BIGINT", "100|0|0|1;200|0|0|2;300|0|0|2;NULL|1|1|5"},
	{`SELECT id AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP HAVING GROUPING(id) = 1`, "w,c", "INT,BIGINT", "NULL|5"},
	{`SELECT id, w AS id2, COUNT(*) AS c FROM dwa GROUP BY dwa.id, dwa.w WITH ROLLUP HAVING GROUPING(w) = 1`, "id,id2,c", "INT,INT,BIGINT", "1|NULL|1;2|NULL|2;3|NULL|2;NULL|NULL|5"},
	{`SELECT v, COUNT(*) AS c FROM dwa WHERE v IS NULL OR v > 12 GROUP BY dwa.v WITH ROLLUP`, "v,c", "INT,BIGINT", "NULL|1;15|1;20|1;NULL|3"},
}

var rollupKeyIdentityRowCases = []struct{ sql, cols, types, rows string }{
	{`SELECT a.id, b.id AS bid, COUNT(*) AS c FROM dwa a JOIN dwb b ON b.id=a.id GROUP BY a.id, b.id WITH ROLLUP`, "id,bid,c", "BIGINT,BIGINT,BIGINT", "1|1|1;1|NULL|1;2|2|2;2|NULL|2;3|3|2;3|NULL|2;NULL|NULL|5"},
	{`SELECT x, a.id, COUNT(*) AS c FROM dwa a JOIN dwb b ON b.id=a.id GROUP BY b.x, a.id WITH ROLLUP`, "x,id,c", "BIGINT,BIGINT,BIGINT", "100|1|1;100|NULL|1;200|2|2;200|NULL|2;300|3|2;300|NULL|2;NULL|NULL|5"},
	{`SELECT a.id, x, COUNT(*) AS c FROM dwa a JOIN dwb b ON b.id=a.id GROUP BY a.id, b.x WITH ROLLUP`, "id,x,c", "BIGINT,BIGINT,BIGINT", "1|100|1;1|NULL|1;2|200|2;2|NULL|2;3|300|2;3|NULL|2;NULL|NULL|5"},
	{`SELECT id AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP ORDER BY c DESC, w`, "w,c", "BIGINT,BIGINT", "NULL|5;2|2;3|2;1|1"},
	{`SELECT id AS w, COUNT(*) AS c FROM dwa GROUP BY dwa.id WITH ROLLUP ORDER BY w DESC`, "w,c", "BIGINT,BIGINT", "3|2;2|2;1|1;NULL|5"},
}

func TestRollupKeyIdentity(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range rollupKeyIdentitySetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range append(append([]struct{ sql, cols, types, rows string }{}, rollupKeyIdentityCases...), rollupKeyIdentityRowCases...) {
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
}

func TestRollupKeyIdentityOverProtocol(t *testing.T) {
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
	for _, q := range rollupKeyIdentitySetup {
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
	for _, tc := range rollupKeyIdentityCases {
		check(tc, true)
	}
	for _, tc := range rollupKeyIdentityRowCases {
		check(tc, false)
	}
}
