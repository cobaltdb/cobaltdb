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

// A name inside an ORDER BY expression is the source's column before a
// select alias of the same name (#63): SELECT w AS v FROM dwa ORDER BY -v
// sorts by -dwa.v. CobaltDB put the aliased expression in its place
// (resolvePositionalRefs, substituteSelectAliases) and sorted by -w.
// MySQL 8.4.13 and 8.0.46 (identical results) resolve a column of an ORDER
// BY expression in the FROM clause's tables first and fall back to the
// select list only for a name no table has (Item_field::fix_fields,
// resolve_ref_in_select_and_group), while a bare ORDER BY name is the
// select item first (find_order_in_list). So:
//   - names inside expressions: the source column, over base tables,
//     derived tables, views, CTEs and joins, with or without windows;
//   - an alias no source column has (z, a window's r): the alias;
//   - a bare alias, a qualified name and a position: unchanged.

var orderByExprSourceSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
	`CREATE VIEW dwx AS SELECT id, v + 0 AS v, w FROM dwa`,
	`CREATE VIEW dwp AS SELECT id, v, w FROM dwa`,
}

var orderByExprSourceCases = []struct{ sql, want string }{
	// Base table: the source column inside an expression (v omitted from
	// the select list).
	{`SELECT w AS v FROM dwa ORDER BY -v`, "1;4;3;2"},
	{`SELECT w AS v FROM dwa ORDER BY v + 0`, "2;3;4;1"},
	{`SELECT w AS v FROM dwa ORDER BY v * -1`, "1;4;3;2"},
	{`SELECT w AS v FROM dwa ORDER BY ABS(v - 12)`, "3;4;2;1"},
	{`SELECT w + 0 AS v FROM dwa ORDER BY -v`, "1;4;3;2"},
	{`SELECT w AS v, id FROM dwa ORDER BY id, -v`, "3|1;1|2;2|2;4|3"},
	{`SELECT w AS id FROM dwa ORDER BY id + 0, w`, "3;1;2;4"},
	{`SELECT id, w AS v FROM dwa ORDER BY v - w, id`, "2|2;1|3;3|4;2|1"},
	{`SELECT w AS v FROM dwa ORDER BY CASE WHEN v > 12 THEN 0 ELSE 1 END, w`, "1;4;2;3"},
	{`SELECT w AS v FROM dwa WHERE id > 1 ORDER BY -v`, "1;4;2"},
	// Pagination over the sorted rows.
	{`SELECT w AS v FROM dwa ORDER BY -v LIMIT 2`, "1;4"},
	{`SELECT w AS v FROM dwa ORDER BY -v LIMIT 2 OFFSET 1`, "4;3"},
	// Controls: a bare alias, a position, a qualified name inside an
	// expression, aliases no source column has.
	{`SELECT w AS v FROM dwa ORDER BY v`, "1;2;3;4"},
	{`SELECT w AS v FROM dwa ORDER BY v DESC`, "4;3;2;1"},
	{`SELECT w AS v FROM dwa ORDER BY 1`, "1;2;3;4"},
	{`SELECT w AS v FROM dwa ORDER BY -dwa.v`, "1;4;3;2"},
	{`SELECT w AS z FROM dwa ORDER BY -z`, "4;3;2;1"},
	{`SELECT w AS z FROM dwa ORDER BY z + 0 DESC`, "4;3;2;1"},
	// Derived tables, views (evaluated as derived tables or inlined), CTEs.
	{`SELECT d.w AS v FROM (SELECT id, v, w FROM dwa) d ORDER BY -v`, "1;4;3;2"},
	{`SELECT w AS v FROM (SELECT id, v, w FROM dwa) d ORDER BY -v`, "1;4;3;2"},
	{`SELECT d.w AS v FROM (SELECT id, v, w FROM dwa) d ORDER BY -d.v`, "1;4;3;2"},
	{`SELECT d.w AS v FROM (SELECT id, v, w FROM dwa) d ORDER BY v`, "1;2;3;4"},
	{`SELECT d.w AS z FROM (SELECT id, v, w FROM dwa) d ORDER BY -z`, "4;3;2;1"},
	{`SELECT w AS v FROM dwx ORDER BY -v`, "1;4;3;2"},
	{`SELECT w AS v FROM dwp ORDER BY -v`, "1;4;3;2"},
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT w AS v FROM c ORDER BY -v`, "1;4;3;2"},
	{`WITH RECURSIVE c (id, v, w) AS (SELECT id, v, w FROM dwa) SELECT w AS v FROM c ORDER BY -v`, "1;4;3;2"},
	// Joins.
	{`SELECT a.w AS v FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY -v`, "1;4;3;2"},
	{`SELECT a.w AS x FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY -x, a.w`, "4;1;2;3"},
	{`SELECT w AS v FROM dwa JOIN dwb USING (id) ORDER BY -v`, "1;4;3;2"},
	// Windows: the source column; a window alias no source has (#60).
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY w) AS r FROM dwa ORDER BY -v`, "1|1;4|4;3|3;2|2"},
	{`SELECT d.w AS v, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwa) d ORDER BY -v`, "1|4;4|4;3|4;2|4"},
	{`SELECT d.v, ROW_NUMBER() OVER (ORDER BY d.v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY r + 0 DESC`, "20|4;15|3;10|2;5|1"},
	{`SELECT d.w AS v, ROW_NUMBER() OVER (ORDER BY d.w) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY r + 0 DESC LIMIT 2`, "4|4;3|3"},
	// A set operation's ORDER BY reads its result columns (control).
	{`SELECT w AS v FROM dwa UNION SELECT 9 ORDER BY -v`, "9;4;3;2;1"},
}

func TestOrderByExprSource(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range orderByExprSourceSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range orderByExprSourceCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	// An unknown name inside an expression is still an error.
	for _, q := range []string{
		`SELECT w AS v FROM dwa ORDER BY -nope`,
		`SELECT w AS v FROM dwa ORDER BY -v, nope`,
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error", q)
		} else if !strings.Contains(err.Error(), "nope") {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return the same rows and columns, and an unknown name is error 1054 at
// both.
func TestOrderByExprSourceOverProtocol(t *testing.T) {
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
	for _, q := range orderByExprSourceSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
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
			ptrs := make([]any, len(types))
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
	// Columns as MySQL 8.4.13 and 8.0.46 send them.
	wantMeta := map[string]string{
		`SELECT w AS v FROM dwa ORDER BY -v`:                                      "v:INT",
		`SELECT w + 0 AS v FROM dwa ORDER BY -v`:                                  "v:BIGINT",
		`SELECT d.w AS v FROM (SELECT id, v, w FROM dwa) d ORDER BY -v`:           "v:INT",
		`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY w) AS r FROM dwa ORDER BY -v`: "v:INT,r:UNSIGNED BIGINT",
		`SELECT a.w AS v FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY -v`:        "v:INT",
	}
	for _, tc := range orderByExprSourceCases {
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
		if want, ok := wantMeta[tc.sql]; ok && textMeta != want {
			t.Errorf("query %s: columns %s, want %s", tc.sql, textMeta, want)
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
	for _, q := range []string{
		`SELECT w AS v FROM dwa ORDER BY -nope`,
		`SELECT w AS v FROM dwa ORDER BY -v, nope`,
	} {
		if _, err := db.QueryContext(ctx, q); err == nil || !strings.Contains(err.Error(), "1054") {
			t.Errorf("query %s: %v, want error 1054", q, err)
		}
		stmt, err := db.PrepareContext(ctx, q)
		if err == nil {
			_, err = stmt.QueryContext(ctx)
			_ = stmt.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "1054") {
			t.Errorf("prepare/execute %s: %v, want error 1054", q, err)
		}
	}
}
