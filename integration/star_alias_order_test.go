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

// A bare ORDER BY name binds to a select item aliasing an expression
// before any column of that name, a star's included, as MySQL's
// find_item_in_list stops at the first non-field item of the name (#96):
// SELECT *, -w AS v FROM dwa ORDER BY v sorts by -w, where CobaltDB sorted
// by dwa.v. Pinned with DESC, a secondary key, LIMIT/OFFSET (top-N), a
// primary key and an indexed column (ordered walks; on dwq the primary
// key walk read the column, also without a star), plain and qualified
// stars, no star at all, qualified names (still the column), ordinals of
// both slots, expressions over the name (the source column, #63), a
// window function, a subquery, DISTINCT, INNER (ON and USING) joins, an
// inlined CTE and a derived table. MySQL 8.4.13 and 8.0.46 agree on every
// case.

var starAliasOrderSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwp (id INT PRIMARY KEY, v INT, w INT, KEY kv (v))`,
	`INSERT INTO dwp VALUES (1,10,3),(2,20,1),(4,5,2),(3,15,4),(5,NULL,5)`,
	`CREATE TABLE dwb (id INT, k VARCHAR(5))`,
	`INSERT INTO dwb VALUES (1,'x'),(2,'y'),(9,'z'),(3,'A')`,
	`CREATE TABLE dwq (id INT PRIMARY KEY, v INT NOT NULL, w INT, KEY kv (v))`,
	`INSERT INTO dwq WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 300) SELECT n, (n * 37) % 301, n % 7 FROM s`,
}

// starAliasOrderCases holds both pins' columns, types and rows.
var starAliasOrderCases = []struct{ sql, cols, types, rows string }{
	{`SELECT *, -w AS v FROM dwa ORDER BY v`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT *, -w AS v FROM dwa ORDER BY v DESC`, "id,v,w,v", "INT,INT,INT,BIGINT", "2|20|1|-1;2|5|2|-2;1|10|3|-3;3|15|4|-4;3|NULL|5|-5"},
	{`SELECT *, -w AS v FROM dwa ORDER BY id, v`, "id,v,w,v", "INT,INT,INT,BIGINT", "1|10|3|-3;2|5|2|-2;2|20|1|-1;3|NULL|5|-5;3|15|4|-4"},
	{`SELECT *, -w AS v FROM dwa ORDER BY v LIMIT 2`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4"},
	{`SELECT *, -w AS v FROM dwa ORDER BY dwa.v`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;2|5|2|-2;1|10|3|-3;3|15|4|-4;2|20|1|-1"},
	{`SELECT t.*, -w AS v FROM dwa t ORDER BY t.v DESC`, "id,v,w,v", "INT,INT,INT,BIGINT", "2|20|1|-1;3|15|4|-4;1|10|3|-3;2|5|2|-2;3|NULL|5|-5"},
	{`SELECT *, -w AS v FROM dwa ORDER BY 2, 4`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;2|5|2|-2;1|10|3|-3;3|15|4|-4;2|20|1|-1"},
	{`SELECT *, -w AS v FROM dwa ORDER BY 4 DESC`, "id,v,w,v", "INT,INT,INT,BIGINT", "2|20|1|-1;2|5|2|-2;1|10|3|-3;3|15|4|-4;3|NULL|5|-5"},
	{`SELECT *, -w AS V FROM dwa ORDER BY v`, "id,v,w,V", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT -w AS v, dwa.* FROM dwa ORDER BY v`, "v,id,v,w", "BIGINT,INT,INT,INT", "-5|3|NULL|5;-4|3|15|4;-3|1|10|3;-2|2|5|2;-1|2|20|1"},
	{`SELECT *, w * 10 AS id FROM dwa ORDER BY id DESC`, "id,v,w,id", "INT,INT,INT,BIGINT", "3|NULL|5|50;3|15|4|40;1|10|3|30;2|5|2|20;2|20|1|10"},
	{`SELECT *, -id AS v FROM dwp ORDER BY v LIMIT 2`, "id,v,w,v", "INT,INT,INT,BIGINT", "5|NULL|5|-5;4|5|2|-4"},
	{`SELECT *, -id AS v FROM dwp ORDER BY v DESC LIMIT 3`, "id,v,w,v", "INT,INT,INT,BIGINT", "1|10|3|-1;2|20|1|-2;3|15|4|-3"},
	{`SELECT *, -w AS v FROM dwp ORDER BY v`, "id,v,w,v", "INT,INT,INT,BIGINT", "5|NULL|5|-5;3|15|4|-4;1|10|3|-3;4|5|2|-2;2|20|1|-1"},
	{`SELECT *, -w AS v FROM dwa WHERE id > 99 ORDER BY v`, "id,v,w,v", "INT,INT,INT,BIGINT", ""},
	{`SELECT *, -w AS v FROM dwa ORDER BY -v`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;2|20|1|-1;3|15|4|-4;1|10|3|-3;2|5|2|-2"},
	{`SELECT *, -w AS v FROM dwa ORDER BY v + 0`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;2|5|2|-2;1|10|3|-3;3|15|4|-4;2|20|1|-1"},
	{`SELECT v, -w AS v FROM dwa ORDER BY v`, "v,v", "INT,BIGINT", "NULL|-5;15|-4;10|-3;5|-2;20|-1"},
	{`SELECT -w AS v, v FROM dwa ORDER BY v`, "v,v", "BIGINT,INT", "-5|NULL;-4|15;-3|10;-2|5;-1|20"},
	{`SELECT id, -w AS v FROM dwa ORDER BY v`, "id,v", "INT,BIGINT", "3|-5;3|-4;1|-3;2|-2;2|-1"},
	{`SELECT *, -w AS v, w AS v FROM dwa ORDER BY v`, "id,v,w,v,v", "INT,INT,INT,BIGINT,INT", "3|NULL|5|-5|5;3|15|4|-4|4;1|10|3|-3|3;2|5|2|-2|2;2|20|1|-1|1"},
	{`SELECT *, v AS v FROM dwa ORDER BY v`, "id,v,w,v", "INT,INT,INT,INT", "3|NULL|5|NULL;2|5|2|5;1|10|3|10;3|15|4|15;2|20|1|20"},
	{`SELECT a.*, -a.w AS v FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY v`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT *, -w AS v FROM dwa a JOIN dwb b USING (id) ORDER BY v`, "id,v,w,k,v", "INT,INT,INT,VARCHAR,BIGINT", "3|NULL|5|A|-5;3|15|4|A|-4;1|10|3|x|-3;2|5|2|y|-2;2|20|1|y|-1"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT *, -w AS v FROM c ORDER BY v`, "v,w,v", "INT,INT,BIGINT", "NULL|5|-5;15|4|-4;10|3|-3;5|2|-2;20|1|-1"},
	{`SELECT x.*, -w AS v FROM (SELECT v, w FROM dwa) x ORDER BY v`, "v,w,v", "INT,INT,BIGINT", "NULL|5|-5;15|4|-4;10|3|-3;5|2|-2;20|1|-1"},
	{`SELECT *, -w AS v FROM dwa ORDER BY v, id DESC`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT DISTINCT *, -w AS v FROM dwa ORDER BY v`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT -id AS v FROM dwp ORDER BY v DESC LIMIT 3`, "v", "BIGINT", "-1;-2;-3"},
	{`SELECT w AS v FROM dwp ORDER BY v DESC LIMIT 2`, "v", "INT", "5;4"},
	{`SELECT id, w AS v FROM dwp ORDER BY v DESC LIMIT 2`, "id,v", "INT,INT", "5|5;3|4"},
	{`SELECT v AS w, -w AS v FROM dwa ORDER BY v`, "w,v", "INT,BIGINT", "NULL|-5;15|-4;10|-3;5|-2;20|-1"},
	{`SELECT *, COUNT(*) OVER (ORDER BY id, w) AS v FROM dwa ORDER BY v DESC`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|5;3|15|4|4;2|5|2|3;2|20|1|2;1|10|3|1"},
	{`SELECT *, (SELECT -dwa.w) AS v FROM dwa ORDER BY v`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT *, -w AS v FROM dwp ORDER BY v DESC LIMIT 2`, "id,v,w,v", "INT,INT,INT,BIGINT", "2|20|1|-1;4|5|2|-2"},
	{`SELECT *, -w AS v FROM dwp WHERE v > 6 ORDER BY v LIMIT 2`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|15|4|-4;1|10|3|-3"},
	{`SELECT *, -w AS v FROM dwa ORDER BY v LIMIT 1, 2`, "id,v,w,v", "INT,INT,INT,BIGINT", "3|15|4|-4;1|10|3|-3"},
	{`SELECT *, -id AS v FROM dwq ORDER BY v DESC LIMIT 3`, "id,v,w,v", "INT,INT,INT,BIGINT", "1|37|1|-1;2|74|2|-2;3|111|3|-3"},
	{`SELECT *, -id AS v FROM dwq ORDER BY v LIMIT 3`, "id,v,w,v", "INT,INT,INT,BIGINT", "300|264|6|-300;299|227|5|-299;298|190|4|-298"},
	{`SELECT *, -v AS id FROM dwq ORDER BY id LIMIT 3`, "id,v,w,id", "INT,INT,INT,BIGINT", "122|300|3|-300;244|299|6|-299;65|298|2|-298"},
	{`SELECT *, -v AS id FROM dwq ORDER BY id DESC LIMIT 3`, "id,v,w,id", "INT,INT,INT,BIGINT", "179|1|4|-1;57|2|1|-2;236|3|5|-3"},
	{`SELECT *, -id AS v FROM dwq ORDER BY dwq.v DESC LIMIT 3`, "id,v,w,v", "INT,INT,INT,BIGINT", "122|300|3|-122;244|299|6|-244;65|298|2|-65"},
	{`SELECT *, -id AS v FROM dwq ORDER BY 2 DESC LIMIT 3`, "id,v,w,v", "INT,INT,INT,BIGINT", "122|300|3|-122;244|299|6|-244;65|298|2|-65"},
	{`SELECT *, -id AS v FROM dwq ORDER BY 4 DESC LIMIT 3`, "id,v,w,v", "INT,INT,INT,BIGINT", "1|37|1|-1;2|74|2|-2;3|111|3|-3"},
	{`SELECT *, v AS v FROM dwq ORDER BY v DESC LIMIT 3`, "id,v,w,v", "INT,INT,INT,INT", "122|300|3|300;244|299|6|299;65|298|2|298"},
	{`SELECT -v AS id FROM dwq ORDER BY id LIMIT 3`, "id", "BIGINT", "-300;-299;-298"},
}

func TestStarAliasOrder(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starAliasOrderSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range starAliasOrderCases {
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

func TestStarAliasOrderOverProtocol(t *testing.T) {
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
	for _, q := range starAliasOrderSetup {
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
	for _, tc := range starAliasOrderCases {
		check(tc, true)
	}
}

// TestStarAliasOrderKeepsJoinFieldClash pins the 1052 MySQL gives for a
// name two joined tables' star columns share: SELECT *, -a.w AS id FROM
// dwa a JOIN dwb b ... ORDER BY id is refused before the alias is reached
// (find_item_in_list meets a.id and b.id first; checkOrderGroupNames). It
// used to sort by the first column (a.id).
func TestStarAliasOrderKeepsJoinFieldClash(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starAliasOrderSetup {
		mustExec(t, db, ctx, q)
	}
	const q = `SELECT *, -a.w AS id FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY id`
	rows, err := db.Query(ctx, q)
	if err == nil {
		_ = rows.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "ambiguous column name: id in order clause") {
		t.Errorf("%s: %v, want 1052 Column 'id' in order clause is ambiguous", q, err)
	}
}
