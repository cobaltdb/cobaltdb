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

// An unaliased expression beside a star is named after its text over
// base tables, joins and inlined CTEs and views too, as MySQL names it
// (#93): SELECT t.*, NULL, v + 1 FROM dwa t is [id, v, w, NULL, v + 1],
// with and without rows, with qualified and bare stars, a star after an
// expression, comma, INNER, LEFT, USING and NATURAL joins, a table with
// an INVISIBLE column (not part of the star), UNION ALL branches and a
// derived table. CobaltDB named such columns "expr" (or "CONCAT()"): the
// engine named items after their text only when the result was as wide
// as the written select list; it now puts each text at its item's result
// column, the stars expanded as result typing expands them. Aliases,
// duplicate names, types and rows stay. MySQL 8.4.13 and 8.0.46 agree on
// every case.

var starExprLabelSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwb (id INT, k VARCHAR(5))`,
	`INSERT INTO dwb VALUES (1,'x'),(2,'y'),(9,'z')`,
	`CREATE TABLE dwi (id INT, v INT, h INT INVISIBLE)`,
	`INSERT INTO dwi (id, v, h) VALUES (1, 7, 70)`,
	`CREATE VIEW dwv AS SELECT id, v, w FROM dwa`,
}

// starExprLabelCases holds both pins' columns, types and rows.
var starExprLabelCases = []struct{ sql, cols, types, rows string }{
	{`SELECT t.*, NULL, v + 1 FROM dwa t ORDER BY id, v`, "id,v,w,NULL,v + 1", "INT,INT,INT,NULL,BIGINT", "1|10|3|NULL|11;2|5|2|NULL|6;2|20|1|NULL|21;3|NULL|5|NULL|NULL;3|15|4|NULL|16"},
	{`SELECT *, NULL FROM dwa ORDER BY id, v`, "id,v,w,NULL", "INT,INT,INT,NULL", "1|10|3|NULL;2|5|2|NULL;2|20|1|NULL;3|NULL|5|NULL;3|15|4|NULL"},
	{`SELECT *, NULL, v * w FROM dwa WHERE id > 99`, "id,v,w,NULL,v * w", "INT,INT,INT,NULL,BIGINT", ""},
	{`SELECT NULL, dwa.*, 'a', 1 FROM dwa ORDER BY id, v LIMIT 2`, "NULL,id,v,w,a,1", "NULL,INT,INT,INT,VARCHAR,BIGINT", "NULL|1|10|3|a|1;NULL|2|5|2|a|1"},
	{`SELECT t.*, v + 1 AS p, NULL AS n, v FROM dwa t ORDER BY id, v`, "id,v,w,p,n,v", "INT,INT,INT,BIGINT,NULL,INT", "1|10|3|11|NULL|10;2|5|2|6|NULL|5;2|20|1|21|NULL|20;3|NULL|5|NULL|NULL|NULL;3|15|4|16|NULL|15"},
	{`SELECT t.*, CONCAT(v, 'x') FROM dwa t WHERE id = 1`, "id,v,w,CONCAT(v, 'x')", "INT,INT,INT,VARCHAR", "1|10|3|10x"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT *, v + 1 FROM c ORDER BY w`, "v,w,v + 1", "INT,INT,BIGINT", "20|1|21;5|2|6;10|3|11;15|4|16;NULL|5|NULL"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT c.*, NULL FROM c WHERE v > 99`, "v,w,NULL", "INT,INT,NULL", ""},
	{`SELECT *, v + 1 FROM dwv ORDER BY w`, "id,v,w,v + 1", "INT,INT,INT,BIGINT", "2|20|1|21;2|5|2|6;1|10|3|11;3|15|4|16;3|NULL|5|NULL"},
	{`SELECT dwv.*, NULL FROM dwv WHERE id > 99`, "id,v,w,NULL", "INT,INT,INT,NULL", ""},
	{`SELECT a.*, b.*, NULL, a.v + 1 FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY a.v`, "id,v,w,id,k,NULL,a.v + 1", "INT,INT,INT,INT,VARCHAR,NULL,BIGINT", "2|5|2|2|y|NULL|6;1|10|3|1|x|NULL|11;2|20|1|2|y|NULL|21"},
	{`SELECT b.*, a.id * 10, a.* FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY a.v`, "id,k,a.id * 10,id,v,w", "INT,VARCHAR,BIGINT,INT,INT,INT", "2|y|20|2|5|2;1|x|10|1|10|3;2|y|20|2|20|1"},
	{`SELECT *, NULL FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY a.v`, "id,v,w,id,k,NULL", "INT,INT,INT,INT,VARCHAR,NULL", "2|5|2|2|y|NULL;1|10|3|1|x|NULL;2|20|1|2|y|NULL"},
	{`SELECT *, NULL FROM dwa a JOIN dwb b USING (id) ORDER BY a.v`, "id,v,w,k,NULL", "INT,INT,INT,VARCHAR,NULL", "2|5|2|y|NULL;1|10|3|x|NULL;2|20|1|y|NULL"},
	{`SELECT a.*, NULL FROM dwa a LEFT JOIN dwb b ON a.id = b.id WHERE b.id IS NULL ORDER BY a.v`, "id,v,w,NULL", "INT,INT,INT,NULL", "3|NULL|5|NULL;3|15|4|NULL"},
	{`SELECT *, v + 1 FROM dwi`, "id,v,v + 1", "INT,INT,BIGINT", "1|7|8"},
	{`SELECT dwi.*, h + 1 FROM dwi`, "id,v,h + 1", "INT,INT,BIGINT", "1|7|71"},
	{`SELECT *, v + 1 FROM dwa UNION ALL SELECT *, 0 FROM dwa WHERE id = 1`, "id,v,w,v + 1", "INT,INT,INT,BIGINT", "1|10|3|11;2|20|1|21;2|5|2|6;3|15|4|16;3|NULL|5|NULL;1|10|3|0"},
	{`SELECT x.*, NULL FROM (SELECT v, w FROM dwa) x WHERE v = 10`, "v,w,NULL", "INT,INT,NULL", "10|3|NULL"},
	{`SELECT a.*, NULL FROM dwa a, dwb b WHERE a.id = b.id AND b.k = 'x'`, "id,v,w,NULL", "INT,INT,INT,NULL", "1|10|3|NULL"},
	{`SELECT *, NULL FROM dwa NATURAL JOIN dwb ORDER BY v`, "id,v,w,k,NULL", "INT,INT,INT,VARCHAR,NULL", "2|5|2|y|NULL;1|10|3|x|NULL;2|20|1|y|NULL"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT c.*, d.*, v + 1 FROM c, (SELECT k FROM dwb WHERE id = 9) d ORDER BY w`, "v,w,k,v + 1", "INT,INT,VARCHAR,BIGINT", "20|1|z|21;5|2|z|6;10|3|z|11;15|4|z|16;NULL|5|z|NULL"},
	{`SELECT t.*, 'x' AS v, v FROM dwa t WHERE id = 1`, "id,v,w,v,v", "INT,INT,INT,VARCHAR,INT", "1|10|3|x|10"},
}

func TestStarExprLabel(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starExprLabelSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range starExprLabelCases {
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

func TestStarExprLabelOverProtocol(t *testing.T) {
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
	for _, q := range starExprLabelSetup {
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
	for _, tc := range starExprLabelCases {
		check(tc, true)
	}
}
