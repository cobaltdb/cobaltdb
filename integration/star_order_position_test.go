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

// ORDER BY n counts the columns after star expansion, as MySQL does
// (#95): SELECT *, 1 FROM dwa ORDER BY 1, 2 sorts by id, then v, where
// CobaltDB sorted by id, then the constant 1 (the second written item).
// Pinned over bare and qualified stars, expressions and constants before
// and after a star, chained keys, DESC, LIMIT/OFFSET (top-N), a primary
// key and an indexed column (ordered walks), INNER (ON and USING) and LEFT
// joins, an inlined CTE, a view, a derived table and a UNION, plus 1054
// for positions past the expanded columns with and without rows. MySQL
// 8.4.13 and 8.0.46 agree on every case.

var starOrderPositionSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwp (id INT PRIMARY KEY, v INT, w INT, KEY kv (v))`,
	`INSERT INTO dwp VALUES (1,10,3),(2,20,1),(4,5,2),(3,15,4),(5,NULL,5)`,
	`CREATE TABLE dwb (id INT, k VARCHAR(5))`,
	`INSERT INTO dwb VALUES (1,'x'),(2,'y'),(9,'z'),(3,'A')`,
	`CREATE VIEW dwv AS SELECT id, v, w FROM dwa`,
}

// starOrderPositionCases holds both pins' columns, types and rows.
var starOrderPositionCases = []struct{ sql, cols, types, rows string }{
	{`SELECT *, 1 FROM dwa ORDER BY 1, 2`, "id,v,w,1", "INT,INT,INT,BIGINT", "1|10|3|1;2|5|2|1;2|20|1|1;3|NULL|5|1;3|15|4|1"},
	{`SELECT *, 1 FROM dwa ORDER BY 1 DESC, 2 DESC`, "id,v,w,1", "INT,INT,INT,BIGINT", "3|15|4|1;3|NULL|5|1;2|20|1|1;2|5|2|1;1|10|3|1"},
	{`SELECT dwa.*, 'a' FROM dwa ORDER BY 3`, "id,v,w,a", "INT,INT,INT,VARCHAR", "2|20|1|a;2|5|2|a;1|10|3|a;3|15|4|a;3|NULL|5|a"},
	{`SELECT t.*, -w, v FROM dwa t ORDER BY 4`, "id,v,w,-w,v", "INT,INT,INT,BIGINT,INT", "3|NULL|5|-5|NULL;3|15|4|-4|15;1|10|3|-3|10;2|5|2|-2|5;2|20|1|-1|20"},
	{`SELECT t.*, -w, v FROM dwa t ORDER BY 5 DESC, 3`, "id,v,w,-w,v", "INT,INT,INT,BIGINT,INT", "2|20|1|-1|20;3|15|4|-4|15;1|10|3|-3|10;2|5|2|-2|5;3|NULL|5|-5|NULL"},
	{`SELECT -w, t.* FROM dwa t ORDER BY 3, 1`, "-w,id,v,w", "BIGINT,INT,INT,INT", "-5|3|NULL|5;-2|2|5|2;-3|1|10|3;-4|3|15|4;-1|2|20|1"},
	{`SELECT -w AS m, t.*, 'a' FROM dwa t ORDER BY 4 DESC, 1`, "m,id,v,w,a", "BIGINT,INT,INT,INT,VARCHAR", "-5|3|NULL|5|a;-4|3|15|4|a;-3|1|10|3|a;-2|2|5|2|a;-1|2|20|1|a"},
	{`SELECT 'a', t.*, 9 FROM dwa t ORDER BY 1, 4`, "a,id,v,w,9", "VARCHAR,INT,INT,INT,BIGINT", "a|2|20|1|9;a|2|5|2|9;a|1|10|3|9;a|3|15|4|9;a|3|NULL|5|9"},
	{`SELECT *, 1 FROM dwa ORDER BY 3 LIMIT 2`, "id,v,w,1", "INT,INT,INT,BIGINT", "2|20|1|1;2|5|2|1"},
	{`SELECT *, 1 FROM dwa ORDER BY 3 DESC LIMIT 2 OFFSET 1`, "id,v,w,1", "INT,INT,INT,BIGINT", "3|15|4|1;1|10|3|1"},
	{`SELECT *, 1 FROM dwp ORDER BY 2 LIMIT 2`, "id,v,w,1", "INT,INT,INT,BIGINT", "5|NULL|5|1;4|5|2|1"},
	{`SELECT *, 1 FROM dwp ORDER BY 2 DESC LIMIT 3`, "id,v,w,1", "INT,INT,INT,BIGINT", "2|20|1|1;3|15|4|1;1|10|3|1"},
	{`SELECT *, 1 FROM dwp ORDER BY 1 DESC LIMIT 2`, "id,v,w,1", "INT,INT,INT,BIGINT", "5|NULL|5|1;4|5|2|1"},
	{`SELECT *, 1 FROM dwp WHERE v > 5 ORDER BY 3`, "id,v,w,1", "INT,INT,INT,BIGINT", "2|20|1|1;1|10|3|1;3|15|4|1"},
	{`SELECT *, 1 FROM dwa WHERE id > 99 ORDER BY 2`, "id,v,w,1", "INT,INT,INT,BIGINT", ""},
	{`SELECT *, -w AS m FROM dwa ORDER BY m + 0`, "id,v,w,m", "INT,INT,INT,BIGINT", "3|NULL|5|-5;3|15|4|-4;1|10|3|-3;2|5|2|-2;2|20|1|-1"},
	{`SELECT *, 'a' FROM dwa ORDER BY w * -1`, "id,v,w,a", "INT,INT,INT,VARCHAR", "3|NULL|5|a;3|15|4|a;1|10|3|a;2|5|2|a;2|20|1|a"},
	{`SELECT a.*, b.*, 1 FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY 5, 2`, "id,v,w,id,k,1", "INT,INT,INT,INT,VARCHAR,BIGINT", "3|NULL|5|3|A|1;3|15|4|3|A|1;1|10|3|1|x|1;2|5|2|2|y|1;2|20|1|2|y|1"},
	{`SELECT b.*, a.* FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY 4 DESC`, "id,k,id,v,w", "INT,VARCHAR,INT,INT,INT", "2|y|2|20|1;3|A|3|15|4;1|x|1|10|3;2|y|2|5|2;3|A|3|NULL|5"},
	{`SELECT *, 1 FROM dwa a JOIN dwb b ON a.id = b.id ORDER BY 5, 2`, "id,v,w,id,k,1", "INT,INT,INT,INT,VARCHAR,BIGINT", "3|NULL|5|3|A|1;3|15|4|3|A|1;1|10|3|1|x|1;2|5|2|2|y|1;2|20|1|2|y|1"},
	{`SELECT *, 1 FROM dwa a JOIN dwb b USING (id) ORDER BY 4, 2`, "id,v,w,k,1", "INT,INT,INT,VARCHAR,BIGINT", "3|NULL|5|A|1;3|15|4|A|1;1|10|3|x|1;2|5|2|y|1;2|20|1|y|1"},
	{`SELECT *, 1 FROM dwa a JOIN dwb b USING (id) ORDER BY 3 DESC`, "id,v,w,k,1", "INT,INT,INT,VARCHAR,BIGINT", "3|NULL|5|A|1;3|15|4|A|1;1|10|3|x|1;2|5|2|y|1;2|20|1|y|1"},
	{`SELECT a.*, 'q' FROM dwa a LEFT JOIN dwb b ON a.id = b.id ORDER BY 3 LIMIT 3`, "id,v,w,q", "INT,INT,INT,VARCHAR", "2|20|1|q;2|5|2|q;1|10|3|q"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT *, 1 FROM c ORDER BY 2`, "v,w,1", "INT,INT,BIGINT", "20|1|1;5|2|1;10|3|1;15|4|1;NULL|5|1"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT c.*, 'a' FROM c ORDER BY 2 DESC LIMIT 2`, "v,w,a", "INT,INT,VARCHAR", "NULL|5|a;15|4|a"},
	{`SELECT *, 1 FROM dwv ORDER BY 3`, "id,v,w,1", "INT,INT,INT,BIGINT", "2|20|1|1;2|5|2|1;1|10|3|1;3|15|4|1;3|NULL|5|1"},
	{`SELECT dwv.*, 'a' FROM dwv ORDER BY 1, 2 DESC`, "id,v,w,a", "INT,INT,INT,VARCHAR", "1|10|3|a;2|20|1|a;2|5|2|a;3|15|4|a;3|NULL|5|a"},
	{`SELECT x.*, 'a' FROM (SELECT v, w FROM dwa) x ORDER BY 2`, "v,w,a", "INT,INT,VARCHAR", "20|1|a;5|2|a;10|3|a;15|4|a;NULL|5|a"},
	{`SELECT *, 1 FROM dwa UNION ALL SELECT *, 2 FROM dwa WHERE id = 1 ORDER BY 3, 4`, "id,v,w,1", "INT,INT,INT,BIGINT", "2|20|1|1;2|5|2|1;1|10|3|1;1|10|3|2;3|15|4|1;3|NULL|5|1"},
	{`SELECT *, k FROM dwb ORDER BY 3`, "id,k,k", "INT,VARCHAR,VARCHAR", "3|A|A;1|x|x;2|y|y;9|z|z"},
	{`SELECT id, k FROM dwb ORDER BY 2`, "id,k", "INT,VARCHAR", "3|A;1|x;2|y;9|z"},
}

// starOrderPositionErrors are refused with 1054 on both pins.
var starOrderPositionErrors = []struct{ sql, msg string }{
	{`SELECT *, 1 FROM dwa ORDER BY 5`, "Unknown column '5' in 'order clause'"},
	{`SELECT *, 1 FROM dwa WHERE id > 99 ORDER BY 5`, "Unknown column '5' in 'order clause'"},
	{`SELECT *, 1 FROM dwa ORDER BY 0`, "Unknown column '0' in 'order clause'"},
}

func TestStarOrderPosition(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starOrderPositionSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range starOrderPositionCases {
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
	for _, tc := range starOrderPositionErrors {
		rows, err := db.Query(ctx, tc.sql)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error, want %q", tc.sql, tc.msg)
		} else if !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("%s: %v, want %q", tc.sql, err, tc.msg)
		}
	}
}

func TestStarOrderPositionOverProtocol(t *testing.T) {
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
	for _, q := range starOrderPositionSetup {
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
	for _, tc := range starOrderPositionCases {
		check(tc, true)
	}
	for _, tc := range starOrderPositionErrors {
		want := "Error 1054 (42S22): " + tc.msg
		if rows, err := db.QueryContext(ctx, tc.sql); err == nil {
			_ = rows.Close()
			t.Errorf("query %s: no error, want %q", tc.sql, want)
		} else if err.Error() != want {
			t.Errorf("query %s: %v, want %q", tc.sql, err, want)
		}
		if stmt, err := db.PrepareContext(ctx, tc.sql); err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: no error, want %q", tc.sql, want)
		} else if err.Error() != want {
			t.Errorf("prepare %s: %v, want %q", tc.sql, err, want)
		}
	}
}
