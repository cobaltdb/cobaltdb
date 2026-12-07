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

// A window function's arguments, PARTITION BY and ORDER BY read the source
// columns, not select aliases of the same name (#62). A select alias that
// names a source column (`SELECT w AS v, SUM(v) OVER ()`) captured the
// window's references: SUM(v) summed w, ROW_NUMBER() OVER (ORDER BY v)
// numbered by w, and qualified references (dwa.v, d.v, a.v) fell back to
// the alias too. MySQL 8.4.13 and 8.0.46 (identical results) read:
//   - window arguments, qualified or bare: the source column, over base
//     tables, joins, grouped rows, derived tables, views and CTEs;
//   - bare PARTITION BY / window ORDER BY names: the source column over
//     base tables and joins of base tables, but the select alias over a
//     derived table, a view or a CTE (MySQL resolves them against the
//     select list there);
//   - qualified PARTITION BY / ORDER BY names: the source column.
// The row (3, NULL, 5) has a NULL source v where the alias (w) is 5.

var windowAliasSourceSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
	`CREATE VIEW dwx AS SELECT id, v + 0 AS v, w FROM dwa`,
	`CREATE VIEW dwp AS SELECT id, v, w FROM dwa`,
}

var windowAliasSourceCases = []struct{ sql, want string }{
	// Base table: arguments read the source column, bare or qualified.
	{`SELECT w AS v, SUM(v) OVER () AS tot FROM dwa ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, SUM(dwa.v) OVER () AS tot FROM dwa ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w + 0 AS v, SUM(v) OVER () AS tot FROM dwa ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, COUNT(v) OVER () AS c FROM dwa ORDER BY w`, "1|4;2|4;3|4;4|4;5|4"},
	{`SELECT w AS v, SUM(v) OVER () AS tot FROM dwa WHERE id > 1 ORDER BY w`, "1|40;2|40;4|40;5|40"},
	{`SELECT w AS v, LAG(v) OVER (ORDER BY w) AS l, FIRST_VALUE(v) OVER (ORDER BY w) AS f FROM dwa ORDER BY w`, "1|NULL|20;2|20|20;3|5|20;4|10|20;5|15|20"},
	{`SELECT w AS v, MAX(v) OVER (PARTITION BY id) AS m, v + 0 AS e FROM dwa ORDER BY w`, "1|20|20;2|20|5;3|10|10;4|15|15;5|15|NULL"},
	{`SELECT w AS v, SUM(v) OVER (ORDER BY w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM dwa ORDER BY w`, "1|20;2|25;3|15;4|25;5|15"},
	// Base table: window keys read the source column (NULL first).
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY dwa.v DESC) AS r FROM dwa ORDER BY w`, "1|1;2|4;3|3;4|2;5|5"},
	{`SELECT w AS v, SUM(dwa.v) OVER (PARTITION BY id) AS s FROM dwa ORDER BY w`, "1|25;2|25;3|10;4|15;5|15"},
	{`SELECT w AS id, SUM(v) OVER (PARTITION BY id) AS s FROM dwa ORDER BY w`, "1|25;2|25;3|10;4|15;5|15"},
	{`SELECT w AS id, SUM(v) OVER (PARTITION BY dwa.id ORDER BY w) AS s FROM dwa ORDER BY w`, "1|20;2|25;3|10;4|15;5|15"},
	{`SELECT w AS v, ROW_NUMBER() OVER (PARTITION BY id ORDER BY v) AS r FROM dwa ORDER BY w`, "1|2;2|1;3|1;4|2;5|1"},
	// Swapped aliases: each window reads its own source column.
	{`SELECT v AS w, w AS v, SUM(v) OVER () AS a, SUM(w) OVER () AS b FROM dwa WHERE id = 1 OR v IS NULL ORDER BY id`, "10|3|10|8;NULL|5|10|8"},
	// The outer ORDER BY keeps its #60 rules: a bare alias, a position.
	{`SELECT w AS v, SUM(v) OVER () AS tot FROM dwa ORDER BY v`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, SUM(v) OVER () AS tot FROM dwa ORDER BY 1 DESC LIMIT 2`, "5|50;4|50"},
	// Controls without a conflict.
	{`SELECT v, SUM(v) OVER () AS tot FROM dwa ORDER BY w`, "20|50;5|50;10|50;15|50;NULL|50"},
	{`SELECT dwa.v AS v, SUM(v) OVER () AS tot FROM dwa ORDER BY w`, "20|50;5|50;10|50;15|50;NULL|50"},
	{`SELECT w AS z, SUM(v) OVER () AS tot FROM dwa ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v + 0) AS r FROM dwa ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	// Derived tables: arguments read the source, bare keys the alias,
	// qualified keys the source.
	{`SELECT d.w AS v, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, SUM(v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT d.w AS v, SUM(d.v) OVER (PARTITION BY d.id) AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|25;2|25;3|10;4|15;5|15"},
	{`SELECT d.w AS v, ROW_NUMBER() OVER (ORDER BY d.v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT d.w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|1;2|2;3|3;4|4;5|5"},
	{`SELECT d.w AS v, ROW_NUMBER() OVER (ORDER BY v DESC) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|5;2|4;3|3;4|2;5|1"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM (SELECT id, v, w FROM dwa) d ORDER BY w`, "1|1;2|2;3|3;4|4;5|5"},
	{`SELECT d.w AS id, SUM(d.v) OVER (PARTITION BY id) AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|20;2|5;3|10;4|15;5|NULL"},
	{`SELECT d.w AS id, SUM(d.v) OVER (PARTITION BY d.id) AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`, "1|25;2|25;3|10;4|15;5|15"},
	{`SELECT w AS id, SUM(v) OVER (PARTITION BY id) AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY w`, "1|20;2|5;3|10;4|15;5|NULL"},
	{`SELECT w AS v, LAG(v) OVER (ORDER BY w) AS l FROM (SELECT id, v, w FROM dwa) d ORDER BY w`, "1|NULL;2|20;3|5;4|10;5|15"},
	// Views evaluated as derived tables, and inlined ones.
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwx ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwx ORDER BY w`, "1|1;2|2;3|3;4|4;5|5"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY dwx.v) AS r FROM dwx ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT w AS id, SUM(v) OVER (PARTITION BY id) AS s FROM dwx ORDER BY w`, "1|20;2|5;3|10;4|15;5|NULL"},
	{`SELECT w AS v, SUM(v) OVER () AS s, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwp ORDER BY w`, "1|50|1;2|50|2;3|50|3;4|50|4;5|50|5"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY dwp.v) AS r FROM dwp ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	// CTEs (inlined).
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT w AS v, SUM(v) OVER () AS s, ROW_NUMBER() OVER (ORDER BY v) AS r FROM c ORDER BY w`, "1|50|1;2|50|2;3|50|3;4|50|4;5|50|5"},
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT w AS id, SUM(v) OVER (PARTITION BY id) AS s FROM c ORDER BY w`, "1|20;2|5;3|10;4|15;5|NULL"},
	// Joins of base tables: source columns, also through USING / NATURAL.
	{`SELECT a.w AS v, SUM(a.v) OVER () AS tot FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT a.w AS v, SUM(v) OVER () AS tot FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT a.w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT a.w AS v, ROW_NUMBER() OVER (ORDER BY a.v) AS r FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT a.w AS x, SUM(x) OVER () AS s FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`, "1|1100;2|1100;3|1100;4|1100;5|1100"},
	{`SELECT a.w AS x, SUM(b.x) OVER (PARTITION BY x) AS s FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`, "1|400;2|400;3|100;4|600;5|600"},
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa JOIN dwb USING (id) ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa JOIN dwb USING (id) ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT w AS x, SUM(x) OVER () AS s FROM dwa NATURAL JOIN dwb ORDER BY w`, "1|1100;2|1100;3|1100;4|1100;5|1100"},
	{`SELECT w AS v, SUM(x) OVER (PARTITION BY id) AS s FROM dwa JOIN dwb USING (id) ORDER BY w`, "1|400;2|400;3|100;4|600;5|600"},
	// A derived table in a join: the argument the source, the bare key the alias.
	{`SELECT d.w AS v, SUM(v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d JOIN dwb b ON b.id = d.id ORDER BY d.w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT d.w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM (SELECT id, v, w FROM dwa) d JOIN dwb b ON b.id = d.id ORDER BY d.w`, "1|1;2|2;3|3;4|4;5|5"},
	// Grouped rows: valid grouped windows (controls).
	{`SELECT id AS v, SUM(SUM(v)) OVER () AS tot FROM dwa GROUP BY id ORDER BY id`, "1|50;2|50;3|50"},
	{`SELECT id AS v, SUM(MAX(w)) OVER (ORDER BY id) AS r FROM dwa GROUP BY id ORDER BY id`, "1|3;2|5;3|10"},
	{`SELECT id AS w, RANK() OVER (ORDER BY SUM(v)) AS r FROM dwa GROUP BY id ORDER BY id`, "1|1;2|3;3|2"},
	{`SELECT w AS v, SUM(SUM(v)) OVER () AS s FROM dwa GROUP BY w ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
}

func TestWindowAliasSource(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range windowAliasSourceSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range windowAliasSourceCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return the same rows, NULLs included, and the same columns (names and
// types); the alias column keeps the type of its expression.
func TestWindowAliasSourceOverProtocol(t *testing.T) {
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
	for _, q := range windowAliasSourceSetup {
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
	// Columns pinned for a few shapes, as MySQL 8.4.13 and 8.0.46 send
	// them (an INT alias stays INT, SUM of INT is DECIMAL, ROW_NUMBER is
	// UNSIGNED BIGINT, MAX(INT) OVER and v + 0 are BIGINT).
	wantMeta := map[string]string{
		`SELECT w AS v, SUM(v) OVER () AS tot FROM dwa ORDER BY w`:                                 "v:INT,tot:DECIMAL",
		`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa ORDER BY w`:                   "v:INT,r:UNSIGNED BIGINT",
		`SELECT d.w AS v, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`:    "v:INT,s:DECIMAL",
		`SELECT w AS v, MAX(v) OVER (PARTITION BY id) AS m, v + 0 AS e FROM dwa ORDER BY w`:        "v:INT,m:BIGINT,e:BIGINT",
		`SELECT a.w AS v, SUM(v) OVER () AS tot FROM dwa a JOIN dwb b ON b.id = a.id ORDER BY a.w`: "v:INT,tot:DECIMAL",
	}
	for _, tc := range windowAliasSourceCases {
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
}
