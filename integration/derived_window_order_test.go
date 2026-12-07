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

// An outer query with window functions over a derived table, a view
// evaluated as one or a materialized CTE sorts its result by its ORDER BY
// before LIMIT and OFFSET (#60). The window path (executeCTEWindowQuery)
// evaluated ORDER BY over the projected rows with the source's column
// definitions, so `ORDER BY d.v` read whichever result column stood at v's
// source position (the window value, equal on every row) and the rows came
// back unsorted, and LIMIT kept the wrong ones. As in MySQL 8.4.13 and
// 8.0.46 (identical results): a bare name is a select item (an alias first)
// before a source column, a qualified name is the source's column, and a
// position is the select item. The windows are computed over every row the WHERE
// keeps, whatever LIMIT keeps afterwards.

var derivedWindowOrderSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4)`,
	`CREATE VIEW dwx AS SELECT id, v + 0 AS v, w FROM dwa`,
	`CREATE VIEW dwd AS SELECT DISTINCT id, v, w FROM dwa`,
}

var derivedWindowOrderCases = []struct{ sql, want string }{
	// The reported shape and its spellings.
	{`SELECT d.v, SUM(d.v) OVER () AS tot FROM (SELECT id, v FROM dwa) d ORDER BY d.v`, "5|50;10|50;15|50;20|50"},
	{`SELECT d.v, SUM(d.v) OVER () AS tot FROM (SELECT id, v FROM dwa) d ORDER BY v`, "5|50;10|50;15|50;20|50"},
	{`SELECT d.v, SUM(d.v) OVER () AS tot FROM (SELECT id, v FROM dwa) d ORDER BY 1 DESC`, "20|50;15|50;10|50;5|50"},
	// Sorted pagination keeps the window values of the whole set.
	{`SELECT d.v, SUM(d.v) OVER () AS tot FROM (SELECT id, v FROM dwa) d ORDER BY d.v LIMIT 2`, "5|50;10|50"},
	{`SELECT d.v, SUM(d.v) OVER () AS tot FROM (SELECT id, v FROM dwa) d ORDER BY d.v LIMIT 2 OFFSET 1`, "10|50;15|50"},
	{`SELECT d.v, ROW_NUMBER() OVER (ORDER BY d.v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w DESC LIMIT 2`, "15|3;10|2"},
	// A window alias, also inside an expression (no source column of the name).
	{`SELECT d.v, SUM(d.v) OVER (ORDER BY d.v) AS run FROM (SELECT id, v FROM dwa) d ORDER BY run DESC`, "20|50;15|30;10|15;5|5"},
	{`SELECT d.v, ROW_NUMBER() OVER (ORDER BY d.v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY r + 0 DESC`, "20|4;15|3;10|2;5|1"},
	// A source column the select list omits, qualified or bare.
	{`SELECT d.v, SUM(d.v) OVER (PARTITION BY d.id) AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "20|25;5|25;10|10;15|15"},
	{`SELECT d.v, SUM(d.v) OVER (PARTITION BY d.id) AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY w DESC LIMIT 3`, "15|15;10|10;5|25"},
	{`SELECT d.v, ROW_NUMBER() OVER (ORDER BY d.v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w * -1`, "15|3;10|2;5|1;20|4"},
	// The window first: the sort key's source position is a window column.
	{`SELECT SUM(d.v) OVER (PARTITION BY d.id) AS s, d.v FROM (SELECT id, v, w FROM dwa) d ORDER BY d.v`, "25|5;10|10;15|15;25|20"},
	// An alias naming a source column: bare, the alias; qualified, the
	// source column. (Inside an expression MySQL reads the source column
	// too; every path substitutes the alias there, #62.)
	{`SELECT d.w AS v, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwa) d ORDER BY v`, "1|4;2|4;3|4;4|4"},
	{`SELECT d.w AS v, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwa) d ORDER BY d.v`, "2|4;3|4;4|4;1|4"},
	// WHERE runs before the windows, LIMIT after the sort.
	{`SELECT d.v, ROW_NUMBER() OVER (ORDER BY d.v) AS r FROM (SELECT id, v, w FROM dwa) d WHERE d.v > 5 ORDER BY d.w LIMIT 2`, "20|3;10|1"},
	// A window expression around a window, and a window as the sort key.
	{`SELECT d.v, SUM(d.v) OVER () + 0 AS t2 FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "20|50;5|50;10|50;15|50"},
	{`SELECT d.v, SUM(d.v) OVER () AS tot FROM (SELECT id, v, w FROM dwa) d ORDER BY SUM(d.v) OVER (ORDER BY d.w)`, "20|50;5|50;10|50;15|50"},
	// A correlated scalar subquery next to the window (#58).
	{`SELECT d.v, (SELECT COUNT(*) FROM dwa x WHERE x.v <= d.v) AS c, SUM(d.v) OVER () AS tot FROM (SELECT id, v, w FROM dwa) d ORDER BY c DESC`, "20|4|50;15|3|50;10|2|50;5|1|50"},
	// Views evaluated as derived tables.
	{`SELECT v, SUM(v) OVER () AS tot FROM dwx ORDER BY w`, "20|50;5|50;10|50;15|50"},
	{`SELECT v, SUM(v) OVER () AS tot FROM dwx ORDER BY dwx.v LIMIT 2 OFFSET 1`, "10|50;15|50"},
	{`SELECT v, COUNT(*) OVER (PARTITION BY id) AS n FROM dwd ORDER BY w DESC`, "15|1;10|1;5|2;20|2"},
	// Materialized CTEs, and CTE shapes that took other paths (controls).
	{`WITH RECURSIVE c (id, v, w) AS (SELECT id, v, w FROM dwa) SELECT c.v, SUM(c.v) OVER () AS tot FROM c ORDER BY c.w`, "20|50;5|50;10|50;15|50"},
	{`WITH c AS (SELECT id, v, w FROM dwa), e AS (SELECT * FROM c) SELECT e.v, SUM(e.v) OVER () AS tot FROM e ORDER BY e.w LIMIT 3`, "20|50;5|50;10|50"},
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT c.v, SUM(c.v) OVER () AS tot FROM c WHERE c.v IN (SELECT v FROM c) ORDER BY c.w`, "20|50;5|50;10|50;15|50"},
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT a.v, SUM(a.v) OVER () AS tot FROM c a ORDER BY a.w LIMIT 2`, "20|50;5|50"},
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT v, COUNT(*) OVER (PARTITION BY id) AS n FROM c ORDER BY w DESC LIMIT 2`, "15|1;10|1"},
	// Without windows the outer query's own path (control).
	{`SELECT d.v, d.w FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w DESC LIMIT 2`, "15|4;10|3"},
}

func TestDerivedWindowOrder(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range derivedWindowOrderSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range derivedWindowOrderCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return the same rows and the same columns: as many as the select list
// (no sort key left in the result), with the same names and types.
func TestDerivedWindowOrderOverProtocol(t *testing.T) {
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
	for _, q := range derivedWindowOrderSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// collect returns the rows and the columns as name:type.
	collect := func(rows *sql.Rows) (string, string, error) {
		defer func() { _ = rows.Close() }()
		types, err := rows.ColumnTypes()
		if err != nil {
			return "", "", err
		}
		meta := make([]string, len(types))
		for i, ct := range types {
			meta[i] = ct.Name() + ":" + ct.DatabaseTypeName()
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(types))
			ptrs := make([]interface{}, len(types))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", "", err
			}
			cells := make([]string, len(types))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";"), strings.Join(meta, ","), rows.Err()
	}
	for _, tc := range derivedWindowOrderCases {
		width := strings.Count(strings.SplitN(tc.want, ";", 2)[0], "|") + 1
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		got, textMeta, err := collect(rows)
		if err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
		}
		if n := strings.Count(textMeta, ",") + 1; n != width {
			t.Errorf("query %s: %d columns (%s), want %d", tc.sql, n, textMeta, width)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got, meta, err := collect(rows); err != nil || got != tc.want || meta != textMeta {
			t.Errorf("execute %s = %q [%s] (%v), want %q [%s]", tc.sql, got, meta, err, tc.want, textMeta)
		}
		_ = stmt.Close()
	}
}
