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

// A qualified ORDER BY key of a grouped base-table query names the
// table's column, never a select alias spelling it (#85): SELECT v AS w,
// w AS v FROM t GROUP BY t.v, t.w ORDER BY t.w sorts by the groups' w,
// whether or not w is selected. CobaltDB matched the key to the result
// column whose output name was w (the alias of v). Covered: swapped
// aliases, an omitted key, an expression aliased like the key, a table
// alias, ASC/DESC with NULLs, a secondary key, LIMIT/OFFSET, aggregates
// (also aliased like the key), HAVING, DISTINCT, a window, empty inputs,
// and bare alias, position, qualified item and join controls. MySQL 8.4.13 and 8.0.46 agree on every case, over COM_QUERY
// and COM_STMT_PREPARE.

var groupedQualifiedOrderSetup = []string{
	`CREATE TABLE gqo (id INT, v INT, w INT)`,
	`INSERT INTO gqo VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE gqb (id INT, w INT)`,
	`INSERT INTO gqb VALUES (1,9),(2,7),(3,8)`,
}

// groupedQualifiedOrderCases holds both pins' columns, types and rows.
var groupedQualifiedOrderCases = []struct{ sql, cols, types, rows string }{
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w, gqo.v`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.v, gqo.w`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC, gqo.v`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.v DESC, gqo.w`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT v AS w FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w`, "w", "INT", "20;5;10;15;NULL"},
	{`SELECT v AS w FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC`, "w", "INT", "NULL;15;10;5;20"},
	{`SELECT v AS w, COUNT(*) AS c FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC LIMIT 2 OFFSET 1`, "w,c", "INT,BIGINT", "15|1;10|1"},
	{`SELECT v AS w, w AS v, SUM(id) AS s FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w, gqo.v LIMIT 3 OFFSET 1`, "w,v,s", "INT,INT,DECIMAL", "5|2|2;10|3|1;15|4|3"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY w, v`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY 2, 1`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY v DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT w, v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC`, "w,v", "INT,INT", "5|NULL;4|15;3|10;2|5;1|20"},
	{`SELECT d.v AS w, d.w AS v FROM gqo d GROUP BY d.v, d.w ORDER BY d.w, d.v`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM gqo d GROUP BY d.v, d.w ORDER BY d.w DESC LIMIT 3`, "w,v", "INT,INT", "NULL|5;15|4;10|3"},
	{`SELECT id AS v, COUNT(*) AS w FROM gqo GROUP BY gqo.id ORDER BY gqo.id DESC`, "v,w", "INT,BIGINT", "3|2;2|2;1|1"},
	{`SELECT v + 0 AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w`, "w,v", "BIGINT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v, ROW_NUMBER() OVER (ORDER BY gqo.w) AS rn FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC`, "w,v,rn", "INT,INT,UNSIGNED BIGINT", "NULL|5|5;15|4|4;10|3|3;5|2|2;20|1|1"},
	{`SELECT v AS w, w AS v FROM gqo WHERE id > 99 GROUP BY gqo.v, gqo.w ORDER BY gqo.w, gqo.v`, "w,v", "INT,INT", ""},
	{`SELECT v AS w, COUNT(*) AS c FROM gqo WHERE id > 99 GROUP BY gqo.v, gqo.w ORDER BY gqo.w`, "w,c", "INT,BIGINT", ""},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w HAVING COUNT(*) > 0 ORDER BY gqo.w LIMIT 2`, "w,v", "INT,INT", "20|1;5|2"},
	{`SELECT DISTINCT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT COUNT(*) AS w, v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC`, "w,v", "BIGINT,INT", "1|NULL;1|15;1|10;1|5;1|20"},
	{`SELECT SUM(id) AS w FROM gqo GROUP BY gqo.w ORDER BY gqo.w`, "w", "DECIMAL", "2;2;1;3;3"},
	{`SELECT gqo.v AS w, gqo.w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT gqo.w, gqo.v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w DESC`, "w,v", "INT,INT", "5|NULL;4|15;3|10;2|5;1|20"},
	{`SELECT w FROM gqo GROUP BY gqo.w ORDER BY gqo.w DESC`, "w", "INT", "5;4;3;2;1"},
	{`SELECT gqo.id, gqb.w AS v, gqo.w FROM gqo JOIN gqb ON gqo.id = gqb.id GROUP BY gqo.id, gqb.w, gqo.w ORDER BY gqb.w, gqo.w`, "id,v,w", "INT,INT,INT", "2|7|1;2|7|2;3|8|4;3|8|5;1|9|3"},
	{`SELECT gqo.w AS x, gqb.w FROM gqo JOIN gqb ON gqo.id = gqb.id GROUP BY gqo.w, gqb.w ORDER BY gqo.w DESC`, "x,w", "INT,INT", "5|8;4|8;3|9;2|7;1|7"},
	{`SELECT v AS w, w AS v FROM gqo GROUP BY gqo.v, gqo.w ORDER BY gqo.w, w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, MAX(w) AS v FROM gqo GROUP BY gqo.v ORDER BY gqo.v DESC`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT id AS w FROM gqo GROUP BY gqo.id, gqo.w ORDER BY gqo.w DESC, gqo.id`, "w", "INT", "3;3;1;2;2"},
}

func TestGroupedQualifiedOrderSource(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedQualifiedOrderSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedQualifiedOrderCases {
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

func TestGroupedQualifiedOrderSourceOverProtocol(t *testing.T) {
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
	for _, q := range groupedQualifiedOrderSetup {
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
	for _, tc := range groupedQualifiedOrderCases {
		check(tc, true)
	}
}
