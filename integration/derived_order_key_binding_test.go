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

// An ORDER BY over an evaluated derived table or view binds as MySQL does
// (#72): a written position is its select item's slot and a standalone
// qualified key is the source column, also when a select alias of another
// expression spells the column's name (SELECT v AS w, w AS v FROM (...) d
// ORDER BY 1 sorts by v, ORDER BY d.w by the source's w) or the column is
// not projected; a bare name still takes the select alias first, and a
// visible __orderby_N label is an ordinary column. CobaltDB's derived
// projection kept only each result column's name, so the position found
// the alias spelling its item's column and the qualified key the alias.
// MySQL 8.4.13 and 8.0.46 agree on every case, over COM_QUERY and
// COM_STMT_PREPARE, with the column names and types below.

var derivedOrderKeySetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE VIEW dvc AS SELECT id, v + 0 AS v, w FROM dwa`,
}

// derivedOrderKeyCases holds both pins' columns, types and rows.
var derivedOrderKeyCases = []struct{ sql, cols, types, rows string }{
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY 1 DESC`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY 2`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY 2 DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.v`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.v DESC`, "w,v", "INT,INT", "20|1;15|4;10|3;5|2;NULL|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY w`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY v DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.id DESC, d.w`, "w,v", "INT,INT", "15|4;NULL|5;20|1;5|2;10|3"},
	{`SELECT v AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w`, "w", "INT", "20;5;10;15;NULL"},
	{`SELECT v AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w DESC LIMIT 2 OFFSET 1`, "w", "INT", "15;10"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w LIMIT 2`, "w,v", "INT,INT", "20|1;5|2"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY 1 LIMIT 3 OFFSET 1`, "w,v", "INT,INT", "5|2;10|3;15|4"},
	{`SELECT d.w AS __orderby_0, d.w AS v, d.id FROM (SELECT id,v,w FROM dwa) d ORDER BY d.v, d.id`, "__orderby_0,v,id", "INT,INT,INT", "5|5|3;2|2|2;3|3|1;4|4|3;1|1|2"},
	{`SELECT d.w AS __orderby_0, d.w AS v, d.id FROM (SELECT id,v,w FROM dwa) d ORDER BY 2, 3`, "__orderby_0,v,id", "INT,INT,INT", "1|1|2;2|2|2;3|3|1;4|4|3;5|5|3"},
	{`SELECT d.w AS __orderby_1, v AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY d.id, d.w`, "__orderby_1,w", "INT,INT", "3|10;1|20;2|5;4|15;5|NULL"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY w + 0`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w + 0`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT *, v AS k FROM (SELECT id,v,w FROM dwa) d ORDER BY 4, 1`, "id,v,w,k", "INT,INT,INT,INT", "3|NULL|5|NULL;2|5|2|5;1|10|3|10;3|15|4|15;2|20|1|20"},
	{`SELECT *, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.v, d.id`, "id,v,w,v", "INT,INT,INT,INT", "3|NULL|5|5;2|5|2|2;1|10|3|3;3|15|4|4;2|20|1|1"},
	{`SELECT v AS w, w AS v FROM dvc d ORDER BY 1`, "w,v", "BIGINT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v FROM dvc d ORDER BY d.w`, "w,v", "BIGINT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM dvc ORDER BY dvc.w DESC`, "w,v", "BIGINT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, w AS v FROM dvc d ORDER BY w`, "w,v", "BIGINT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`WITH c AS (SELECT id,v,w FROM dwa) SELECT v AS w, w AS v FROM c d ORDER BY d.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`WITH c AS (SELECT id,v,w FROM dwa) SELECT v AS w, w AS v FROM c d ORDER BY 1`, "w,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT v AS w, w AS v, ROW_NUMBER() OVER (ORDER BY d.w) AS r FROM (SELECT id,v,w FROM dwa) d ORDER BY r`, "w,v,r", "INT,INT,UNSIGNED BIGINT", "20|1|1;5|2|2;10|3|3;15|4|4;NULL|5|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w IS NULL, d.w`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY d.v DESC`, "v", "INT", "1;4;3;2;5"},
	{`SELECT v + 1 AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w`, "w", "BIGINT", "21;6;11;16;NULL"},
	{`SELECT d.v AS w, d.w AS w2 FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w DESC`, "w,w2", "INT,INT", "NULL|5;15|4;10|3;5|2;20|1"},
	{`SELECT v AS w, v AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w`, "w,w", "INT,INT", "20|20;5|5;10|10;15|15;NULL|NULL"},
	{`SELECT d.w AS __orderby_0 FROM (SELECT id,v,w FROM dwa) d ORDER BY __orderby_0 DESC`, "__orderby_0", "INT", "5;4;3;2;1"},
	{`SELECT d.v AS __orderby_0, d.w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY __orderby_0, v`, "__orderby_0,v", "INT,INT", "NULL|5;5|2;10|3;15|4;20|1"},
	{`SELECT d.id, v AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY 1 DESC, d.w`, "id,w", "INT,INT", "3|15;3|NULL;2|20;2|5;1|10"},
	{`SELECT DISTINCT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d ORDER BY 2`, "w,v", "INT,INT", "20|1;5|2;10|3;15|4;NULL|5"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa) d WHERE d.w > 1 ORDER BY d.w DESC`, "w,v", "INT,INT", "NULL|5;15|4;10|3;5|2"},
	{`SELECT v AS w, w AS v FROM (SELECT id,v,w FROM dwa UNION ALL SELECT 9,9,9) d ORDER BY d.w`, "w,v", "BIGINT,BIGINT", "20|1;5|2;10|3;15|4;NULL|5;9|9"},
	{`SELECT w, v AS w2 FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w DESC`, "w,w2", "INT,INT", "5|NULL;4|15;3|10;2|5;1|20"},
	{`SELECT d.* , d.v AS w FROM (SELECT id,v,w FROM dwa) d ORDER BY d.w DESC`, "id,v,w,w", "INT,INT,INT,INT", "3|NULL|5|NULL;3|15|4|15;1|10|3|10;2|5|2|5;2|20|1|20"},
}

func TestDerivedOrderKeyBinding(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range derivedOrderKeySetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range derivedOrderKeyCases {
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

func TestDerivedOrderKeyBindingOverProtocol(t *testing.T) {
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
	for _, q := range derivedOrderKeySetup {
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
	for _, tc := range derivedOrderKeyCases {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		if cols, types, got, err := collect(rows); err != nil || cols != tc.cols || types != tc.types || got != tc.rows {
			t.Errorf("query %s = [%s] {%s} %q (%v), want [%s] {%s} %q", tc.sql, cols, types, got, err, tc.cols, tc.types, tc.rows)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		if rows, err = stmt.QueryContext(ctx); err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if cols, types, got, err := collect(rows); err != nil || cols != tc.cols || types != tc.types || got != tc.rows {
			t.Errorf("execute %s = [%s] {%s} %q (%v), want [%s] {%s} %q", tc.sql, cols, types, got, err, tc.cols, tc.types, tc.rows)
		}
		_ = stmt.Close()
	}
}
