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

// An unaliased expression beside a star in an ungrouped SELECT over a
// derived table is named after its text, as MySQL names it (#90): SELECT
// x.*, NULL FROM (SELECT v, w FROM dwa) x is [v, w, NULL], also with no
// rows, unqualified stars, several expressions, string and number
// literals, a union derived table, a WHERE, a LIMIT and positional ORDER
// BY over the expanded list. CobaltDB named such columns "expr": the
// engine names items after their text only when the result is as wide as
// the written select list, which the star widened. Aliases and duplicate
// names stay. MySQL 8.4.13 and 8.0.46 agree on every case. The grouped
// path is #88's.

var derivedStarExprLabelSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
}

// derivedStarExprLabelCases holds both pins' columns, types and rows.
var derivedStarExprLabelCases = []struct{ sql, cols, types, rows string }{
	{`SELECT x.*, NULL FROM (SELECT v, w FROM dwa) x`, "v,w,NULL", "INT,INT,NULL", "10|3|NULL;20|1|NULL;5|2|NULL;15|4|NULL;NULL|5|NULL"},
	{`SELECT x.*, NULL FROM (SELECT v, w FROM dwa WHERE v > 99) x`, "v,w,NULL", "INT,INT,NULL", ""},
	{`SELECT *, NULL FROM (SELECT v, w FROM dwa) x`, "v,w,NULL", "INT,INT,NULL", "10|3|NULL;20|1|NULL;5|2|NULL;15|4|NULL;NULL|5|NULL"},
	{`SELECT x.*, v + 1 FROM (SELECT v, w FROM dwa) x`, "v,w,v + 1", "INT,INT,BIGINT", "10|3|11;20|1|21;5|2|6;15|4|16;NULL|5|NULL"},
	{`SELECT x.*, v + 1 FROM (SELECT v, w FROM dwa WHERE v > 99) x`, "v,w,v + 1", "INT,INT,BIGINT", ""},
	{`SELECT *, v * w FROM (SELECT v, w FROM dwa) x`, "v,w,v * w", "INT,INT,BIGINT", "10|3|30;20|1|20;5|2|10;15|4|60;NULL|5|NULL"},
	{`SELECT x.*, v + 1 AS p FROM (SELECT v, w FROM dwa) x`, "v,w,p", "INT,INT,BIGINT", "10|3|11;20|1|21;5|2|6;15|4|16;NULL|5|NULL"},
	{`SELECT x.*, NULL AS n FROM (SELECT v, w FROM dwa) x`, "v,w,n", "INT,INT,NULL", "10|3|NULL;20|1|NULL;5|2|NULL;15|4|NULL;NULL|5|NULL"},
	{`SELECT x.v, NULL, x.*, w - 1 FROM (SELECT v, w FROM dwa) x ORDER BY 4, 1`, "v,NULL,v,w,w - 1", "INT,NULL,INT,INT,BIGINT", "20|NULL|20|1|0;5|NULL|5|2|1;10|NULL|10|3|2;15|NULL|15|4|3;NULL|NULL|NULL|5|4"},
	{`SELECT x.*, v FROM (SELECT v, w FROM dwa) x ORDER BY 3`, "v,w,v", "INT,INT,INT", "NULL|5|NULL;5|2|5;10|3|10;15|4|15;20|1|20"},
	{`SELECT x.*, NULL FROM (SELECT v, w FROM dwa) x ORDER BY 1 LIMIT 2`, "v,w,NULL", "INT,INT,NULL", "NULL|5|NULL;5|2|NULL"},
	{`SELECT x.*, NULL FROM (SELECT v, w FROM dwa) x WHERE x.v > 5`, "v,w,NULL", "INT,INT,NULL", "10|3|NULL;20|1|NULL;15|4|NULL"},
	{`SELECT v, NULL FROM (SELECT v, w FROM dwa) x ORDER BY 1`, "v,NULL", "INT,NULL", "NULL|NULL;5|NULL;10|NULL;15|NULL;20|NULL"},
	{`SELECT x.*, NULL, v + 1 FROM (SELECT v FROM dwa WHERE id = 1) x`, "v,NULL,v + 1", "INT,NULL,BIGINT", "10|NULL|11"},
	{`SELECT x.*, y.*, v + 1 FROM (SELECT v FROM dwa WHERE id = 1) x, (SELECT w FROM dwa WHERE id = 1) y`, "v,w,v + 1", "INT,INT,BIGINT", "10|3|11"},
	{`SELECT x.*, NULL FROM (SELECT v, w FROM dwa UNION ALL SELECT 1, 2) x WHERE v = 1`, "v,w,NULL", "BIGINT,BIGINT,NULL", "1|2|NULL"},
	{`SELECT x.*, 'a', 1, CONCAT(v, 'x') FROM (SELECT v, w FROM dwa) x ORDER BY 5 DESC`, "v,w,a,1,CONCAT(v, 'x')", "INT,INT,VARCHAR,BIGINT,VARCHAR", "5|2|a|1|5x;20|1|a|1|20x;15|4|a|1|15x;10|3|a|1|10x;NULL|5|a|1|NULL"},
	{`SELECT x.*, w * 2 AS d, NULL FROM (SELECT v, w FROM dwa) x ORDER BY 4 DESC`, "v,w,d,NULL", "INT,INT,BIGINT,NULL", "10|3|6|NULL;20|1|2|NULL;5|2|4|NULL;15|4|8|NULL;NULL|5|10|NULL"},
}

func TestDerivedStarExprLabel(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range derivedStarExprLabelSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range derivedStarExprLabelCases {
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

func TestDerivedStarExprLabelOverProtocol(t *testing.T) {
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
	for _, q := range derivedStarExprLabelSetup {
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
	for _, tc := range derivedStarExprLabelCases {
		check(tc, true)
	}
}
