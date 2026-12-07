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

// Window functions of a grouped or aggregating query over one derived
// table, or over a view evaluated as one, are computed over the groups
// (#67). MySQL evaluates windows after GROUP BY and HAVING and before
// ORDER BY, DISTINCT and LIMIT
// (https://dev.mysql.com/doc/refman/8.4/en/window-functions-usage.html:
// "window functions are processed after ... GROUP BY, and HAVING
// processing"), and an aggregate inside a window reads the group's value
// (SUM(SUM(v)) OVER ()). The derived path (applyOuterQueryAggregates)
// computed no window item, so they came back NULL. The wanted results
// are MySQL 8.4.13's and 8.0.46's (identical on both).

var groupedWindowDerivedSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwe (id INT, v INT, w INT)`,
	`CREATE VIEW dwv AS SELECT id, v + 0 AS v, w FROM dwa`,
	`CREATE VIEW dwp AS SELECT id, v, w FROM dwa`,
}

// embedded holds the embedded API's text where it differs from the wire's:
// DECIMAL values are floats there (the protocol writes their scale), as on
// the table path.
var groupedWindowDerivedEmbedded = map[string]string{
	`SELECT d.id, SUM(d.v) / SUM(SUM(d.v)) OVER () AS share FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`: "1|0.2;2|0.5;3|0.3",
}

var groupedWindowDerivedCases = []struct{ sql, want string }{
	// The issue: windows over grouped rows of a derived table or a
	// computed view; a real NULL group value stays NULL.
	{`SELECT d.w, d.v, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.w, d.v ORDER BY d.w`, "1|20|50;2|5|50;3|10|50;4|15|50;5|NULL|50"},
	{`SELECT w, v, SUM(v) OVER () AS s FROM dwv GROUP BY w, v ORDER BY w`, "1|20|50;2|5|50;3|10|50;4|15|50;5|NULL|50"},
	{`SELECT d.w, d.v, SUM(d.v) OVER (PARTITION BY d.v IS NULL) AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.w, d.v ORDER BY d.w`, "1|20|50;2|5|50;3|10|50;4|15|50;5|NULL|NULL"},
	// Aggregates inside windows read the group's value.
	{`SELECT d.id, SUM(d.v) AS t, SUM(SUM(d.v)) OVER () AS g FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`, "1|10|50;2|25|50;3|15|50"},
	{`SELECT id, SUM(v) AS t, SUM(SUM(v)) OVER () AS g FROM dwv GROUP BY id ORDER BY id`, "1|10|50;2|25|50;3|15|50"},
	{`SELECT id, SUM(v) AS t, RANK() OVER (ORDER BY SUM(v)) AS rk FROM dwv GROUP BY id ORDER BY id`, "1|10|1;2|25|3;3|15|2"},
	{`SELECT d.id, ROW_NUMBER() OVER (ORDER BY SUM(d.v) DESC) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY r`, "2|1;3|2;1|3"},
	{`SELECT d.id, COUNT(*) AS c, SUM(COUNT(*)) OVER (ORDER BY d.id) AS rc FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY rc DESC`, "3|2|5;2|2|3;1|1|1"},
	{`SELECT d.id, SUM(d.v) / SUM(SUM(d.v)) OVER () AS share FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`, "1|0.2000;2|0.5000;3|0.3000"},
	{`SELECT d.id, MAX(d.v) AS m, LAG(MAX(d.v)) OVER (ORDER BY d.id) AS prev FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`, "1|10|NULL;2|20|10;3|15|20"},
	// Qualified group values as window keys.
	{`SELECT d.id, ROW_NUMBER() OVER (ORDER BY d.id DESC) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`, "1|3;2|2;3|1"},
	// Windows see the groups HAVING keeps; ORDER BY a window alias, then
	// OFFSET and LIMIT, run after them.
	{`SELECT d.id, SUM(d.v) AS t, SUM(SUM(d.v)) OVER () AS g FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id HAVING SUM(d.v) > 10 ORDER BY d.id`, "2|25|40;3|15|40"},
	{`SELECT d.id, ROW_NUMBER() OVER (ORDER BY d.id) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY r DESC LIMIT 2`, "3|3;2|2"},
	{`SELECT d.id, ROW_NUMBER() OVER (ORDER BY d.id) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY r LIMIT 1 OFFSET 1`, "2|2"},
	{`SELECT d.id, SUM(d.v) AS t, ROW_NUMBER() OVER (ORDER BY d.id) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY r DESC`, "3|15|3;2|25|2;1|10|1"},
	{`SELECT DISTINCT COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id`, "3"},
	// Aggregates without GROUP BY: one group, empty or not.
	{`SELECT SUM(d.v) AS t, SUM(SUM(d.v)) OVER () AS n FROM (SELECT id, v, w FROM dwa) d`, "50|50"},
	{`SELECT SUM(d.v) AS t, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwe) d`, "NULL|1"},
	// No groups: no rows.
	{`SELECT d.id, SUM(d.v) AS t, ROW_NUMBER() OVER () AS n, SUM(SUM(d.v)) OVER () AS g FROM (SELECT id, v, w FROM dwe) d GROUP BY d.id`, ""},
	// Controls: grouped queries without windows, an inlined view, #64's
	// base and joined paths (GROUP BY names qualified: a name that is both
	// a column and an alias draws MySQL's Warning 1052, #68).
	{`SELECT d.id, SUM(d.v) AS t FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`, "1|10;2|25;3|15"},
	{`SELECT d.id, SUM(d.v) AS t FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id HAVING t > 10 ORDER BY t DESC LIMIT 1`, "2|25"},
	{`SELECT d.id, d.v FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v ORDER BY d.id, d.v`, "1|10;2|5;2|20;3|NULL;3|15"},
	{`SELECT w, v, SUM(v) OVER () AS s FROM dwp GROUP BY w, v ORDER BY w`, "1|20|50;2|5|50;3|10|50;4|15|50;5|NULL|50"},
	{`SELECT w AS v, SUM(v) OVER () AS s FROM dwa GROUP BY dwa.w, dwa.v ORDER BY w`, "1|50;2|50;3|50;4|50;5|50"},
	{`SELECT a.w AS v, SUM(a.v) OVER () AS s FROM dwa a JOIN dwa b ON a.id = b.id AND a.w = b.w GROUP BY a.w, a.v ORDER BY a.w`, "1|50;2|50;3|50;4|50;5|50"},
}

func TestGroupedWindowOverDerived(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedWindowDerivedSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedWindowDerivedCases {
		want := tc.want
		if w, ok := groupedWindowDerivedEmbedded[tc.sql]; ok {
			want = w
		}
		if got := rowsToStr(t, db, ctx, tc.sql); got != want {
			t.Errorf("%s = %q, want %q", tc.sql, got, want)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return the same rows and columns, typed as MySQL 8.4.13 and 8.0.46 type
// them.
func TestGroupedWindowOverDerivedOverProtocol(t *testing.T) {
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
	for _, q := range groupedWindowDerivedSetup {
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
	wantMeta := map[string]string{
		`SELECT d.w, d.v, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.w, d.v ORDER BY d.w`:                                   "w:INT,v:INT,s:DECIMAL",
		`SELECT w, v, SUM(v) OVER () AS s FROM dwv GROUP BY w, v ORDER BY w`:                                                                        "w:INT,v:BIGINT,s:DECIMAL",
		`SELECT d.id, SUM(d.v) AS t, SUM(SUM(d.v)) OVER () AS g FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`:                      "id:INT,t:DECIMAL,g:DECIMAL",
		`SELECT d.id, ROW_NUMBER() OVER (ORDER BY d.id DESC) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`:                    "id:INT,r:UNSIGNED BIGINT",
		`SELECT d.id, COUNT(*) AS c, SUM(COUNT(*)) OVER (ORDER BY d.id) AS rc FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY rc DESC`:     "id:INT,c:BIGINT,rc:DECIMAL",
		`SELECT d.id, ROW_NUMBER() OVER (ORDER BY d.id) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY r DESC LIMIT 2`:               "id:INT,r:UNSIGNED BIGINT",
		`SELECT d.id, SUM(d.v) / SUM(SUM(d.v)) OVER () AS share FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id ORDER BY d.id`:                      "id:INT,share:DECIMAL",
		`SELECT d.id, SUM(d.v) AS t, SUM(SUM(d.v)) OVER () AS g FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id HAVING SUM(d.v) > 10 ORDER BY d.id`: "id:INT,t:DECIMAL,g:DECIMAL",
		`SELECT SUM(d.v) AS t, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwe) d`:                                                             "t:DECIMAL,n:BIGINT",
		`SELECT d.id, SUM(d.v) AS t, ROW_NUMBER() OVER () AS n, SUM(SUM(d.v)) OVER () AS g FROM (SELECT id, v, w FROM dwe) d GROUP BY d.id`:         "id:INT,t:DECIMAL,n:UNSIGNED BIGINT,g:DECIMAL",
		`SELECT DISTINCT COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id`:                                                     "n:BIGINT",
	}
	for _, tc := range groupedWindowDerivedCases {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		got, textMeta, err := collect(rows)
		if err != nil || got != tc.want {
			t.Errorf("query %s = %q (%v), want %q", tc.sql, got, err, tc.want)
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
