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

// A written ORDER BY position of a grouped query sorts by the select item
// at that position, whatever the select aliases are called (#81): SELECT v
// AS w, w AS v FROM dwa GROUP BY v, w ORDER BY 1 sorts by v in MySQL, and
// CobaltDB's grouped order looked the position's column up by its name,
// which is the alias of the other item. Covered: both positions, ASC/DESC,
// NULLs, secondary keys, LIMIT/OFFSET, an aggregate at a position next to
// an alias spelling it, empty inputs, HAVING, DISTINCT, a window, a grouped
// join, a grouped derived table, GROUP BY positions and the controls that
// keep working: bare aliases (which still take the alias) and invalid
// positions (1054). A position read backward through an index (g.gk) also
// reads each group's rows backward when its name is another item's alias,
// as MySQL's backward index scan does (groupsReadBackward). MySQL 8.4.13 and 8.0.46 agree on every case, over
// COM_QUERY and COM_STMT_PREPARE, with the column names and types below.

var groupedOrderPositionSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`CREATE TABLE dwe (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
	`CREATE TABLE g (id INT PRIMARY KEY, k INT, s VARCHAR(5), KEY gk (k))`,
	`INSERT INTO g VALUES (1,1,'a'),(2,1,'b'),(3,2,'c'),(4,2,'d'),(5,2,'e')`,
}

// groupedOrderPositionCases holds both pins' columns, types and rows.
var groupedOrderPositionCases = []struct{ sql, cols, types, rows string }{
	{`SELECT v AS w, w AS v FROM dwa GROUP BY v, w ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY v, w ORDER BY 1 DESC`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY v, w ORDER BY 2`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY v, w ORDER BY 2 DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 2 DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY w`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY v DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 1 LIMIT 2 OFFSET 1`, "w,v", "INT,INT", "5|2;10|3"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 2 DESC LIMIT 3`, "w,v", "INT,INT", "NULL|5;15|4;10|3"},
	{`SELECT w AS v, v AS w FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 2 DESC, 1`, "v,w", "INT,INT", "1|20;4|15;3|10;2|5;5|NULL"},
	{`SELECT id AS w, COUNT(*) AS id FROM dwa GROUP BY dwa.id ORDER BY 2 DESC, 1`, "w,id", "INT,BIGINT", "2|2;3|2;1|1"},
	{`SELECT id AS n, COUNT(*) AS id FROM dwa GROUP BY dwa.id ORDER BY 2, 1 DESC`, "n,id", "INT,BIGINT", "1|1;3|2;2|2"},
	{`SELECT id AS v, SUM(v) AS id FROM dwa GROUP BY dwa.id ORDER BY 1 DESC`, "v,id", "INT,DECIMAL", "3|15;2|25;1|10"},
	{`SELECT id AS v, SUM(v) AS id FROM dwa GROUP BY dwa.id ORDER BY 2`, "v,id", "INT,DECIMAL", "1|10;3|15;2|25"},
	{`SELECT w AS id, MAX(v) AS w FROM dwa GROUP BY dwa.w ORDER BY 1 DESC LIMIT 3`, "id,w", "INT,INT", "5|NULL;4|15;3|10"},
	{`SELECT w AS id, MAX(v) AS w FROM dwa GROUP BY dwa.w ORDER BY 2, 1`, "id,w", "INT,INT", "5|NULL;2|5;3|10;4|15;1|20"},
	{`SELECT v AS w, w AS v FROM dwa WHERE id > 9 GROUP BY dwa.v, dwa.w ORDER BY 1`, "w,v", "INT,INT", ""},
	{`SELECT v AS w, w AS v FROM dwe GROUP BY dwe.v, dwe.w ORDER BY 2 DESC`, "w,v", "INT,INT", ""},
	{`SELECT COUNT(*) AS v, MAX(w) AS c FROM dwe ORDER BY 1`, "v,c", "BIGINT,INT", "0|NULL"},
	{`SELECT v AS w, w AS v, ROW_NUMBER() OVER (ORDER BY dwa.w) AS r FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 1`, "w,v,r", "INT,INT,UNSIGNED BIGINT", "NULL|5|5;5|2|2;10|3|3;15|4|4;20|1|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id GROUP BY a.v, a.w ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT a.v AS w, a.w AS v FROM dwa a JOIN dwb b ON b.id=a.id GROUP BY a.v, a.w ORDER BY 2 DESC LIMIT 2`, "w,v", "INT,INT", "NULL|5;15|4"},
	{`SELECT a.id AS x, SUM(b.x) AS id FROM dwa a JOIN dwb b ON b.id=a.id GROUP BY a.id ORDER BY 1 DESC`, "x,id", "INT,DECIMAL", "3|600;2|400;1|100"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w HAVING COUNT(*) > 0 ORDER BY 1 DESC`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT DISTINCT id AS v, v AS id FROM dwa GROUP BY dwa.id, dwa.v ORDER BY 2, 1`, "v,id", "INT,INT", "3|NULL;2|5;1|10;3|15;2|20"},
	{`SELECT v + 0 AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 1`, "w,v", "BIGINT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT v, w FROM dwa) d GROUP BY d.v, d.w ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dwa GROUP BY 1, 2 ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT dwa.v AS w, dwa.w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY 2`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT id, v AS w, w AS v FROM dwa GROUP BY dwa.id, dwa.v, dwa.w ORDER BY 1 DESC, 2`, "id,w,v", "INT,INT,INT", "3|NULL|5;3|15|4;2|5|2;2|20|1;1|10|3"},
	{`SELECT k AS x, LEFT(GROUP_CONCAT(s), 20) AS k FROM g GROUP BY g.k ORDER BY 1 DESC`, "x,k", "INT,VARCHAR", "2|e,d,c;1|b,a"},
	{`SELECT k AS x, CAST(GROUP_CONCAT(s) AS CHAR(20)) AS k FROM g GROUP BY g.k ORDER BY 1 DESC`, "x,k", "INT,VARCHAR", "2|e,d,c;1|b,a"},
	{`SELECT k AS x, LEFT(GROUP_CONCAT(s), 20) AS k FROM g GROUP BY g.k ORDER BY x DESC`, "x,k", "INT,VARCHAR", "2|e,d,c;1|b,a"},
	{`SELECT k AS x, LEFT(GROUP_CONCAT(s), 20) AS k FROM g GROUP BY g.k ORDER BY 1`, "x,k", "INT,VARCHAR", "1|a,b;2|c,d,e"},
}

func TestGroupedOrderPosition(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedOrderPositionSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedOrderPositionCases {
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

func TestGroupedOrderPositionOverProtocol(t *testing.T) {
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
	for _, q := range groupedOrderPositionSetup {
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
	for _, tc := range groupedOrderPositionCases {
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

// A position past the select list, or 0, is MySQL's 1054 in a grouped query
// too, at query and at prepare time.
func TestGroupedOrderPositionOutOfRangeOverProtocol(t *testing.T) {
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
	for _, q := range groupedOrderPositionSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, pos := range []string{"3", "0"} {
		q := `SELECT v AS w, w AS v FROM dwa GROUP BY dwa.v, dwa.w ORDER BY ` + pos
		want := "Error 1054 (42S22): Unknown column '" + pos + "' in 'order clause'"
		if rows, err := db.QueryContext(ctx, q); err == nil {
			_ = rows.Close()
			t.Errorf("query %s: no error, want %s", q, want)
		} else if err.Error() != want {
			t.Errorf("query %s: %v, want %s", q, err, want)
		}
		if stmt, err := db.PrepareContext(ctx, q); err == nil {
			rows, err := stmt.QueryContext(ctx)
			if err == nil {
				_ = rows.Close()
				t.Errorf("execute %s: no error, want %s", q, want)
			} else if err.Error() != want {
				t.Errorf("execute %s: %v, want %s", q, err, want)
			}
			_ = stmt.Close()
		} else if err.Error() != want {
			t.Errorf("prepare %s: %v, want %s", q, err, want)
		}
	}
}
