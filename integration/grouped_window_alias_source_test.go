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

// Window functions over grouped rows read the group's source columns, not
// a select alias of the same name (#64): SELECT w AS v, SUM(v) OVER ()
// ... GROUP BY w, v sums the groups' v. Grouped rows have no table row, so
// a window found its inputs among the result columns by name, and
// addHiddenWindowGroupColumns took the alias v (an alias of w) for the
// grouped column v and added no hidden column: the window read w. MySQL
// 8.4.13 and 8.0.46 (identical results) resolve a window's arguments and
// keys in the FROM clause's tables (#62), grouped or not; a real NULL v
// under its non-NULL alias stays NULL. Over an inlined view or CTE a bare
// key still reads the alias (windowKeysReadAliases, #62). Grouped windows
// over a derived table evaluated as one are #67.

var groupedWindowAliasSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwb (id INT, x INT)`,
	`INSERT INTO dwb VALUES (1,100),(2,200),(3,300)`,
	`CREATE VIEW dwp AS SELECT id, v, w FROM dwa`,
}

var groupedWindowAliasCases = []struct{ sql, want string }{
	// Arguments and keys under an alias of another column: the group's v.
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa GROUP BY w, v ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY dwa.v) AS r FROM dwa GROUP BY w, v ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT w AS v, SUM(dwa.v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, MAX(v) OVER (PARTITION BY v) AS m FROM dwa GROUP BY w, v ORDER BY w`, "1|20;2|5;3|10;4|15;5|NULL"},
	{`SELECT w AS id, SUM(v) OVER (PARTITION BY id) AS s FROM dwa GROUP BY w, id, v ORDER BY w`, "1|25;2|25;3|10;4|15;5|15"},
	{`SELECT w AS v, LAG(v) OVER (ORDER BY w) AS l FROM dwa GROUP BY w, v ORDER BY w`, "1|NULL;2|20;3|5;4|10;5|15"},
	{`SELECT w AS v, FIRST_VALUE(v) OVER (ORDER BY v DESC) AS f FROM dwa GROUP BY w, v ORDER BY w`, "1|20;2|20;3|20;4|20;5|20"},
	{`SELECT w + 0 AS v, SUM(v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, COUNT(v) OVER () AS c FROM dwa GROUP BY w, v ORDER BY w`, "1|4;2|4;3|4;4|4;5|4"},
	{`SELECT id, w AS v, SUM(v) OVER (PARTITION BY id ORDER BY w) AS s FROM dwa GROUP BY id, w, v ORDER BY id, w`, "1|3|10;2|1|20;2|2|25;3|4|15;3|5|15"},
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY w LIMIT 2`, "1|50;2|50"},
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa WHERE id > 1 GROUP BY w, v HAVING w > 1 ORDER BY w`, "2|20;4|20;5|20"},
	// Joins, a derived table joined to a table.
	{`SELECT a.w AS v, SUM(a.v) OVER () AS s FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY a.w, a.v ORDER BY a.w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT a.w AS v, SUM(v) OVER () AS s FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY a.w, a.v ORDER BY a.w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT a.w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY a.w, a.v ORDER BY a.w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT a.w AS x, SUM(x) OVER () AS s FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY a.w, b.x ORDER BY a.w`, "1|1100;2|1100;3|1100;4|1100;5|1100"},
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa JOIN dwb USING (id) GROUP BY w, v ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT d.w AS v, SUM(v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d JOIN dwb b ON b.id = d.id GROUP BY d.w, d.v ORDER BY d.w`, "1|50;2|50;3|50;4|50;5|50"},
	// An inlined view or CTE: a bare key reads the alias (#62).
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwp GROUP BY w, v ORDER BY w`, "1|1;2|2;3|3;4|4;5|5"},
	{`WITH c AS (SELECT id, v, w FROM dwa) SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM c GROUP BY w, v ORDER BY w`, "1|1;2|2;3|3;4|4;5|5"},
	// Controls: aggregates inside windows, aliases of the column itself,
	// no alias.
	{`SELECT w AS v, SUM(SUM(v)) OVER () AS s FROM dwa GROUP BY w ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT w AS v, RANK() OVER (ORDER BY SUM(v)) AS r FROM dwa GROUP BY w ORDER BY w`, "1|5;2|2;3|3;4|4;5|1"},
	{`SELECT id, SUM(v) AS v, RANK() OVER (ORDER BY SUM(v)) AS r FROM dwa GROUP BY id ORDER BY id`, "1|10|1;2|25|3;3|15|2"},
	{`SELECT id AS v, SUM(SUM(v)) OVER () AS s FROM dwa GROUP BY id ORDER BY id`, "1|50;2|50;3|50"},
	{`SELECT id AS v, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM dwa GROUP BY id ORDER BY id`, "1|3;2|2;3|1"},
	{`SELECT id, SUM(v) AS s, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM dwa GROUP BY id ORDER BY id`, "1|10|3;2|25|2;3|15|1"},
	{`SELECT w, v, SUM(v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY w`, "1|20|50;2|5|50;3|10|50;4|15|50;5|NULL|50"},
	{`SELECT v AS v, SUM(v) OVER () AS s FROM dwa GROUP BY v ORDER BY v`, "NULL|50;5|50;10|50;15|50;20|50"},
	// A bare outer ORDER BY name is the select alias, not the hidden
	// source column the windows read.
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY v DESC`, "5|50;4|50;3|50;2|50;1|50"},
	{`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa GROUP BY w, v ORDER BY v DESC LIMIT 3`, "5|1;4|4;3|3"},
	// Not grouped (#62).
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
}

func TestGroupedWindowAliasSource(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedWindowAliasSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedWindowAliasCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return the same rows and columns.
func TestGroupedWindowAliasSourceOverProtocol(t *testing.T) {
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
	for _, q := range groupedWindowAliasSetup {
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
	// Columns as MySQL 8.4.13 and 8.0.46 send them (no hidden group column).
	wantMeta := map[string]string{
		`SELECT w AS v, SUM(v) OVER () AS s FROM dwa GROUP BY w, v ORDER BY w`:                                     "v:INT,s:DECIMAL",
		`SELECT w AS v, ROW_NUMBER() OVER (ORDER BY v) AS r FROM dwa GROUP BY w, v ORDER BY w`:                     "v:INT,r:UNSIGNED BIGINT",
		`SELECT w AS v, MAX(v) OVER (PARTITION BY v) AS m FROM dwa GROUP BY w, v ORDER BY w`:                       "v:INT,m:BIGINT",
		`SELECT w AS v, COUNT(v) OVER () AS c FROM dwa GROUP BY w, v ORDER BY w`:                                   "v:INT,c:BIGINT",
		`SELECT a.w AS v, SUM(v) OVER () AS s FROM dwa a JOIN dwb b ON b.id = a.id GROUP BY a.w, a.v ORDER BY a.w`: "v:INT,s:DECIMAL",
		`SELECT w AS v, LAG(v) OVER (ORDER BY w) AS l FROM dwa GROUP BY w, v ORDER BY w`:                           "v:INT,l:BIGINT",
	}
	for _, tc := range groupedWindowAliasCases {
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
