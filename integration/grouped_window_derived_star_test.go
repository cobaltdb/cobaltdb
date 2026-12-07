package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// A `*` or `alias.*` item of a grouped query over one derived table, or
// over a view evaluated as one, stands for the source's columns in its
// place in the select list (audit #534 of #67): MySQL expands a star into
// the columns of the tables it names before grouping
// (https://dev.mysql.com/doc/refman/8.4/en/select.html: "tbl_name.* can
// be used as a qualified shorthand to select all columns from the named
// table"). The grouped derived path (applyOuterQueryAggregates) evaluated
// the star as one expression, so it came back as a single NULL column and
// a window item after it was NULL too. A star naming no table of the FROM
// clause is MySQL's 1051. The wanted rows and column types are MySQL
// 8.4.13's and 8.0.46's (identical on both).

var groupedWindowDerivedStarCases = []struct{ sql, want, meta string }{
	{`SELECT d.*, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w ORDER BY d.w`,
		"2|20|1|50;2|5|2|50;1|10|3|50;3|15|4|50;3|NULL|5|50", "id:INT,v:INT,w:INT,s:DECIMAL"},
	{`SELECT *, SUM(v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY id, v, w ORDER BY w`,
		"2|20|1|50;2|5|2|50;1|10|3|50;3|15|4|50;3|NULL|5|50", "id:INT,v:INT,w:INT,s:DECIMAL"},
	// Explicit items before and after a star keep their places and the
	// names the star repeats.
	{`SELECT d.id, d.*, d.w AS v2, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w ORDER BY d.w`,
		"2|2|20|1|1|50;2|2|5|2|2|50;1|1|10|3|3|50;3|3|15|4|4|50;3|3|NULL|5|5|50", "id:INT,id:INT,v:INT,w:INT,v2:INT,s:DECIMAL"},
	{`SELECT ROW_NUMBER() OVER (ORDER BY d.w) AS r, d.* FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w ORDER BY r DESC`,
		"5|3|NULL|5;4|3|15|4;3|1|10|3;2|2|5|2;1|2|20|1", "r:UNSIGNED BIGINT,id:INT,v:INT,w:INT"},
	{`SELECT d.*, ROW_NUMBER() OVER (ORDER BY d.w DESC) AS r FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w ORDER BY d.w`,
		"2|20|1|5;2|5|2|4;1|10|3|3;3|15|4|2;3|NULL|5|1", "id:INT,v:INT,w:INT,r:UNSIGNED BIGINT"},
	// A computed view evaluated as a derived result, unqualified and
	// qualified.
	{`SELECT *, SUM(v) OVER () AS s FROM dwv GROUP BY id, v, w ORDER BY w`,
		"2|20|1|50;2|5|2|50;1|10|3|50;3|15|4|50;3|NULL|5|50", "id:INT,v:BIGINT,w:INT,s:DECIMAL"},
	{`SELECT dwv.*, COUNT(*) OVER () AS n FROM dwv GROUP BY id, v, w ORDER BY w`,
		"2|20|1|5;2|5|2|5;1|10|3|5;3|15|4|5;3|NULL|5|5", "id:INT,v:BIGINT,w:INT,n:BIGINT"},
	// An aggregate inside the window; HAVING before the window, ORDER BY
	// and LIMIT after it.
	{`SELECT d.*, SUM(SUM(d.v)) OVER () AS s FROM (SELECT id, v FROM dwa) d GROUP BY d.id, d.v ORDER BY d.id, d.v`,
		"1|10|50;2|5|50;2|20|50;3|NULL|50;3|15|50", "id:INT,v:INT,s:DECIMAL"},
	{`SELECT d.*, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w HAVING d.w > 1 ORDER BY d.w LIMIT 2`,
		"2|5|2|30;1|10|3|30", "id:INT,v:INT,w:INT,s:DECIMAL"},
	// Empty inputs: no groups, the expanded columns all the same.
	{`SELECT d.*, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwe) d GROUP BY d.id, d.v, d.w ORDER BY d.w`,
		"", "id:INT,v:INT,w:INT,s:DECIMAL"},
	{`SELECT *, ROW_NUMBER() OVER () AS r FROM (SELECT id, v, w FROM dwe) d GROUP BY id, v, w`,
		"", "id:INT,v:INT,w:INT,r:UNSIGNED BIGINT"},
	{`SELECT *, ROW_NUMBER() OVER () AS r FROM dwv WHERE id > 9 GROUP BY id, v, w`,
		"", "id:INT,v:BIGINT,w:INT,r:UNSIGNED BIGINT"},
	// Grouped stars without a window.
	{`SELECT d.* FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w ORDER BY d.w`,
		"2|20|1;2|5|2;1|10|3;3|15|4;3|NULL|5", "id:INT,v:INT,w:INT"},
	{`SELECT * FROM (SELECT id, v, w FROM dwa) d GROUP BY id, v, w ORDER BY w`,
		"2|20|1;2|5|2;1|10|3;3|15|4;3|NULL|5", "id:INT,v:INT,w:INT"},
	{`SELECT d.*, COUNT(*) AS c FROM (SELECT id, v FROM dwa) d GROUP BY d.id, d.v ORDER BY d.id, d.v`,
		"1|10|1;2|5|1;2|20|1;3|NULL|1;3|15|1", "id:INT,v:INT,c:BIGINT"},
	// Controls: an ungrouped star with a window, and a base table.
	{`SELECT d.*, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`,
		"2|20|1|50;2|5|2|50;1|10|3|50;3|15|4|50;3|NULL|5|50", "id:INT,v:INT,w:INT,s:DECIMAL"},
	{`SELECT *, SUM(v) OVER () AS s FROM dwa GROUP BY id, v, w ORDER BY w`,
		"2|20|1|50;2|5|2|50;1|10|3|50;3|15|4|50;3|NULL|5|50", "id:INT,v:INT,w:INT,s:DECIMAL"},
}

// groupedStarUnknownTable names a table the FROM clause does not have.
var groupedStarUnknownTable = []string{
	`SELECT x.*, SUM(x.v) OVER () AS s FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w`,
	`SELECT x.* FROM (SELECT id, v, w FROM dwa) d GROUP BY d.id, d.v, d.w`,
	`SELECT x.*, COUNT(*) AS c FROM dwv GROUP BY id, v, w`,
}

func metaNames(meta string) string {
	var names []string
	for _, col := range strings.Split(meta, ",") {
		names = append(names, col[:strings.Index(col, ":")])
	}
	return strings.Join(names, ",")
}

func TestGroupedWindowDerivedStar(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedWindowDerivedSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedWindowDerivedStarCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
		rows, err := db.Query(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		cols := strings.Join(rows.Columns(), ",")
		_ = rows.Close()
		if want := metaNames(tc.meta); cols != want {
			t.Errorf("%s: columns %s, want %s", tc.sql, cols, want)
		}
		// COM_STMT_PREPARE learns the columns from this probe.
		prep, err := db.PrepareColumns(ctx, tc.sql, 0)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		cols = strings.Join(prep.Columns(), ",")
		_ = prep.Close()
		if want := metaNames(tc.meta); cols != want {
			t.Errorf("prepare %s: columns %s, want %s", tc.sql, cols, want)
		}
	}
	for _, q := range groupedStarUnknownTable {
		if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, "nknown table 'x'") {
			t.Errorf("%s = %q, want Unknown table 'x'", q, got)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return MySQL's rows, column names and types; the unknown star table is
// 1051 from both.
func TestGroupedWindowDerivedStarOverProtocol(t *testing.T) {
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
	for _, tc := range groupedWindowDerivedStarCases {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		got, meta, err := collect(rows)
		if err != nil || got != tc.want || meta != tc.meta {
			t.Errorf("query %s = %q [%s] (%v), want %q [%s]", tc.sql, got, meta, err, tc.want, tc.meta)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if got, meta, err := collect(rows); err != nil || got != tc.want || meta != tc.meta {
			t.Errorf("execute %s = %q [%s] (%v), want %q [%s]", tc.sql, got, meta, err, tc.want, tc.meta)
		}
		_ = stmt.Close()
	}
	check := func(err error) string {
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return fmt.Sprintf("error %v, want MySQL error 1051", err)
		}
		if me.Number != 1051 || string(me.SQLState[:]) != "42S02" {
			return fmt.Sprintf("got %d %s %q, want 1051 42S02", me.Number, me.SQLState[:], me.Message)
		}
		return ""
	}
	for _, q := range groupedStarUnknownTable {
		stmt, err := db.PrepareContext(ctx, q)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1051", q)
		} else if m := check(err); m != "" {
			t.Errorf("prepare %s: %s", q, m)
		}
		rows, err := db.QueryContext(ctx, q)
		if err == nil {
			_, _, err = collect(rows)
		}
		if m := check(err); m != "" {
			t.Errorf("query %s: %s", q, m)
		}
	}
}
