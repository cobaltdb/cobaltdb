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

// A standalone qualified ORDER BY key of a join binds its source column,
// never a select alias that spells the column's name (#80): SELECT a.v AS
// w, a.w AS v FROM dwa a JOIN dwb b ... ORDER BY a.w sorts by a.w in
// MySQL, and CobaltDB's join path took the alias w (an item read from
// table a) as already supplying a.w. The cases cover qualifiers on both
// sides, a source key that is not projected, a NULL source under a
// non-NULL alias (outer joins), ASC/DESC, deterministic secondary keys with
// LIMIT/OFFSET, comma, RIGHT and USING joins, DISTINCT, a window over the
// key, visible __orderby_N labels, and the controls that keep working: bare
// aliases, positions and expressions. MySQL 8.4.13 and 8.0.46 agree on
// every case, over COM_QUERY and COM_STMT_PREPARE, with the column names and
// types below.

var joinOrderKeySetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
}

// joinOrderKeyCases holds both pins' columns, types and rows.
var joinOrderKeyCases = []struct{ sql, cols, types, rows string }{
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.v`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.v DESC`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY w`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY v DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY 2 DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w LIMIT 2 OFFSET 1`, "w,v", "INT,INT", "5|2;10|3"},
	{`SELECT a.v AS x, b.x AS w FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w`, "x,w", "INT,INT", "20|200;5|200;10|100;15|300;NULL|300"},
	{`SELECT b.x AS w FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w DESC`, "w", "INT", "300;300;100;200;200"},
	{`SELECT b.x AS w, a.id FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w DESC LIMIT 3 OFFSET 1`, "w,id", "INT,INT", "300|3;100|1;200|2"},
	{`SELECT a.v AS x, b.x AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.v DESC, b.x`, "x,v", "INT,INT", "20|200;15|300;10|100;5|200;NULL|300"},
	{`SELECT a.id AS x, a.w AS id FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY b.id DESC, a.w`, "x,id", "INT,INT", "3|4;3|5;2|1;2|2;1|3"},
	{`SELECT a.id, COALESCE(c.x, -1) AS x FROM dwa a LEFT JOIN dwb c ON c.id = a.id + 1 ORDER BY c.x DESC, a.w`, "id,x", "INT,BIGINT", "2|300;2|300;1|200;3|-1;3|-1"},
	{`SELECT a.id, COALESCE(c.x, -1) AS x FROM dwa a LEFT JOIN dwb c ON c.id = a.id + 1 ORDER BY c.x, a.w`, "id,x", "INT,BIGINT", "3|-1;3|-1;1|200;2|300;2|300"},
	{`SELECT a.w AS id, c.x FROM dwa a LEFT JOIN dwb c ON c.id = a.id + 1 ORDER BY a.id, a.w DESC`, "id,x", "INT,INT", "3|200;2|300;1|300;5|NULL;4|NULL"},
	{`SELECT a.w AS __orderby_0, a.w AS v, a.id FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.v, a.id`, "__orderby_0,v,id", "INT,INT,INT", "5|5|3;2|2|2;3|3|1;4|4|3;1|1|2"},
	{`SELECT a.v AS __orderby_1, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.id, a.v`, "__orderby_1,v", "INT,INT", "10|3;5|2;20|1;NULL|5;15|4"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w + 0`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY w + 0`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT a.v AS w, ROW_NUMBER() OVER (ORDER BY a.w) AS r FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w`, "w,r", "INT,UNSIGNED BIGINT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT a.w, b.x FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w DESC`, "w,x", "INT,INT", "5|300;4|300;3|100;2|200;1|200"},
	{`SELECT a.v AS w, b2.x AS v FROM dwa a JOIN dwb b ON b.id=a.id JOIN dwb b2 ON b2.id = a.id ORDER BY b2.x DESC, a.w`, "w,v", "INT,INT", "15|300;NULL|300;20|200;5|200;10|100"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a, dwb b WHERE b.id = a.id ORDER BY a.w DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT dwa.v AS w, dwa.w AS v FROM dwa JOIN dwb ON dwb.id = dwa.id ORDER BY dwa.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id WHERE a.w > 1 ORDER BY a.w DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2"},
	{`SELECT DISTINCT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT a.v AS x FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY b.x DESC, a.w`, "x", "INT", "15;NULL;20;5;10"},
	{`SELECT a.v AS w, a.w AS v FROM dwb b RIGHT JOIN dwa a ON a.id=b.id ORDER BY a.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT c.x AS w, a.w AS x FROM dwa a LEFT JOIN dwb c ON c.id=a.id+1 ORDER BY c.x DESC, a.w`, "w,x", "INT,INT", "300|1;300|2;200|3;NULL|4;NULL|5"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.w DESC LIMIT 2 OFFSET 2`, "w,v", "INT,INT", "10|3;5|2"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id ORDER BY a.id DESC, a.w LIMIT 3`, "w,v", "INT,INT", "15|4;NULL|5;20|1"},
	{`SELECT a.id, a.v AS w FROM dwa a JOIN dwb b USING (id) ORDER BY a.w`, "id,w", "INT,INT", "2|20;2|5;1|10;3|15;3|NULL"},
	{`SELECT a.id, a.v AS w FROM dwa a JOIN dwb b USING (id) ORDER BY w, a.id`, "id,w", "INT,INT", "3|NULL;2|5;1|10;3|15;2|20"},
}

func TestJoinOrderKeyBinding(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range joinOrderKeySetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range joinOrderKeyCases {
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

func TestJoinOrderKeyBindingOverProtocol(t *testing.T) {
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
	for _, q := range joinOrderKeySetup {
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
	for _, tc := range joinOrderKeyCases {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		if cols, types, got, err := collect(rows); err != nil || cols != tc.cols || types != tc.types || got != tc.rows {
			t.Errorf("query %s = [%s] {%s} %q (%v), want [%s] {%s} %q", tc.sql, cols, types, got, err, tc.cols, tc.types, tc.rows)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		if rows, err = stmt.QueryContext(ctx); err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if cols, types, got, err := collect(rows); err != nil || cols != tc.cols || types != tc.types || got != tc.rows {
			t.Errorf("execute %s = [%s] {%s} %q (%v), want [%s] {%s} %q", tc.sql, cols, types, got, err, tc.cols, tc.types, tc.rows)
		}
		_ = stmt.Close()
	}
}
