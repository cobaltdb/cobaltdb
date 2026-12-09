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

// ORDER BY n of an ungrouped SELECT over a derived table counts n over
// the columns after star expansion, as MySQL does (#92): SELECT x.*, 'a'
// FROM (SELECT v, w FROM dwa) x ORDER BY 2 sorts by the star's w. The
// position used to name the second written item ('a', a constant), so the
// rows came back unsorted. Positions inside and after the expansion (a
// number item too), chained and DESC keys, stars of either form, aliases
// and expressions (sorted by their own rules), no-star and grouped
// controls, a union derived table and LIMIT are pinned, and positions
// past the expanded list or 0 are 1054, with and without rows. MySQL
// 8.4.13 and 8.0.46 agree on every case.

var derivedStarOrderPositionSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
}

// derivedStarOrderPositionCases holds both pins' columns, types and rows.
var derivedStarOrderPositionCases = []struct{ sql, cols, types, rows string }{
	{`SELECT x.*, 'a', 1, CONCAT(v, 'x') FROM (SELECT v, w FROM dwa) x ORDER BY 2`, "v,w,a,1,CONCAT(v, 'x')", "INT,INT,VARCHAR,BIGINT,VARCHAR", "20|1|a|1|20x;5|2|a|1|5x;10|3|a|1|10x;15|4|a|1|15x;NULL|5|a|1|NULL"},
	{`SELECT *, 'a' FROM (SELECT v, w FROM dwa) x ORDER BY 2 DESC`, "v,w,a", "INT,INT,VARCHAR", "NULL|5|a;15|4|a;10|3|a;5|2|a;20|1|a"},
	{`SELECT x.*, v + 100 FROM (SELECT v, w FROM dwa) x ORDER BY 2`, "v,w,v + 100", "INT,INT,BIGINT", "20|1|120;5|2|105;10|3|110;15|4|115;NULL|5|NULL"},
	{`SELECT x.*, -w, v FROM (SELECT v, w FROM dwa) x ORDER BY 3`, "v,w,-w,v", "INT,INT,BIGINT,INT", "NULL|5|-5|NULL;15|4|-4|15;10|3|-3|10;5|2|-2|5;20|1|-1|20"},
	{`SELECT x.*, -w, v FROM (SELECT v, w FROM dwa) x ORDER BY 4`, "v,w,-w,v", "INT,INT,BIGINT,INT", "NULL|5|-5|NULL;5|2|-2|5;10|3|-3|10;15|4|-4|15;20|1|-1|20"},
	{`SELECT x.*, 1, w FROM (SELECT v, w FROM dwa) x ORDER BY 2`, "v,w,1,w", "INT,INT,BIGINT,INT", "20|1|1|1;5|2|1|2;10|3|1|3;15|4|1|4;NULL|5|1|5"},
	{`SELECT x.*, 1, w FROM (SELECT v, w FROM dwa) x ORDER BY 3, 2`, "v,w,1,w", "INT,INT,BIGINT,INT", "20|1|1|1;5|2|1|2;10|3|1|3;15|4|1|4;NULL|5|1|5"},
	{`SELECT x.*, 9, -w FROM (SELECT v, w FROM dwa) x ORDER BY 4 DESC, 1`, "v,w,9,-w", "INT,INT,BIGINT,BIGINT", "20|1|9|-1;5|2|9|-2;10|3|9|-3;15|4|9|-4;NULL|5|9|-5"},
	{`SELECT x.*, 'a', -w FROM (SELECT v, w FROM dwa) x ORDER BY 3, 2 DESC`, "v,w,a,-w", "INT,INT,VARCHAR,BIGINT", "NULL|5|a|-5;15|4|a|-4;10|3|a|-3;5|2|a|-2;20|1|a|-1"},
	{`SELECT x.v, x.*, -w FROM (SELECT v, w FROM dwa) x ORDER BY 2, 3`, "v,v,w,-w", "INT,INT,INT,BIGINT", "NULL|NULL|5|-5;5|5|2|-2;10|10|3|-3;15|15|4|-4;20|20|1|-1"},
	{`SELECT -w AS m, x.*, v FROM (SELECT v, w FROM dwa) x ORDER BY 1`, "m,v,w,v", "BIGINT,INT,INT,INT", "-5|NULL|5|NULL;-4|15|4|15;-3|10|3|10;-2|5|2|5;-1|20|1|20"},
	{`SELECT x.*, -w AS m FROM (SELECT v, w FROM dwa) x ORDER BY m`, "v,w,m", "INT,INT,BIGINT", "NULL|5|-5;15|4|-4;10|3|-3;5|2|-2;20|1|-1"},
	{`SELECT x.*, -w AS m FROM (SELECT v, w FROM dwa) x ORDER BY m + 0 DESC`, "v,w,m", "INT,INT,BIGINT", "20|1|-1;5|2|-2;10|3|-3;15|4|-4;NULL|5|-5"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa) x ORDER BY -w`, "v,w,a", "INT,INT,VARCHAR", "NULL|5|a;15|4|a;10|3|a;5|2|a;20|1|a"},
	{`SELECT x.*, -w FROM (SELECT v, w FROM dwa) x ORDER BY 'a', w DESC`, "v,w,-w", "INT,INT,BIGINT", "NULL|5|-5;15|4|-4;10|3|-3;5|2|-2;20|1|-1"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa WHERE v > 99) x ORDER BY 2`, "v,w,a", "INT,INT,VARCHAR", ""},
	{`SELECT v, -w FROM (SELECT v, w FROM dwa) x ORDER BY 2`, "v,-w", "INT,BIGINT", "NULL|-5;15|-4;10|-3;5|-2;20|-1"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa) x ORDER BY 2 LIMIT 2`, "v,w,a", "INT,INT,VARCHAR", "20|1|a;5|2|a"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa UNION ALL SELECT 7, 0) x ORDER BY 2`, "v,w,a", "BIGINT,BIGINT,VARCHAR", "7|0|a;20|1|a;5|2|a;10|3|a;15|4|a;NULL|5|a"},
	{`SELECT x.v, 'a' FROM (SELECT v, w FROM dwa) x GROUP BY x.v, x.w ORDER BY 2, 1`, "v,a", "INT,VARCHAR", "NULL|a;5|a;10|a;15|a;20|a"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa) x GROUP BY x.v, x.w ORDER BY 2`, "v,w,a", "INT,INT,VARCHAR", "20|1|a;5|2|a;10|3|a;15|4|a;NULL|5|a"},
}

// derivedStarOrderPositionErrors are refused by both pins.
var derivedStarOrderPositionErrors = []struct{ sql, code, msg string }{
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa) x ORDER BY 4`, "1054", "Unknown column '4' in 'order clause'"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa WHERE v > 99) x ORDER BY 4`, "1054", "Unknown column '4' in 'order clause'"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa) x ORDER BY 0`, "1054", "Unknown column '0' in 'order clause'"},
}

func TestDerivedStarOrderPosition(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range derivedStarOrderPositionSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range derivedStarOrderPositionCases {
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
	for _, tc := range derivedStarOrderPositionErrors {
		if rows, err := db.Query(ctx, tc.sql); err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error, want %s", tc.sql, tc.msg)
		}
	}
}

func TestDerivedStarOrderPositionOverProtocol(t *testing.T) {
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
	for _, q := range derivedStarOrderPositionSetup {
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
	for _, tc := range derivedStarOrderPositionCases {
		check(tc, true)
	}
	for _, tc := range derivedStarOrderPositionErrors {
		want := "Error " + tc.code + " (42S22): " + tc.msg
		if rows, err := db.QueryContext(ctx, tc.sql); err == nil {
			_ = rows.Close()
			t.Errorf("query %s: no error, want %s", tc.sql, want)
		} else if err.Error() != want {
			t.Errorf("query %s: %v, want %s", tc.sql, err, want)
		}
		if stmt, err := db.PrepareContext(ctx, tc.sql); err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: no error, want %s", tc.sql, want)
		} else if err.Error() != want {
			t.Errorf("prepare %s: %v, want %s", tc.sql, err, want)
		}
	}
}
