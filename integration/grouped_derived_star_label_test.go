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

// An unaliased select item of a grouped query over a derived table is
// named after its text when the select list has a star (#88): SELECT
// x.*, 1 FROM (SELECT v, w FROM t) x GROUP BY x.v, x.w names its third
// column 1, as MySQL does. CobaltDB named it col2: the star's expansion
// widened the select list past the item texts the parser records, so
// the generated name stayed. Covered: literals, expressions and
// aggregates after, before and around a star, a string literal (named by
// its value), repeated labels, a DECIMAL literal, aliases and
// column references (named as before), ORDER BY positions over the
// expanded list, LIMIT/OFFSET, empty inputs, and star-free controls.
// MySQL 8.4.13 and 8.0.46 agree on every case, over COM_QUERY and
// COM_STMT_PREPARE.

var groupedDerivedStarLabelSetup = []string{
	`CREATE TABLE gdl (id INT, v INT, w INT)`,
	`INSERT INTO gdl VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
}

// groupedDerivedStarLabelWireCases are checked over the wire only: the
// engine API returns DECIMAL literals as floats (2.5), the protocol at
// their scale (2.50).
var groupedDerivedStarLabelWireCases = []struct{ sql, cols, types, rows string }{
	{`SELECT x.*, 2.50 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,2.50", "INT,INT,DECIMAL", "NULL|5|2.50;5|2|2.50;10|3|2.50;15|4|2.50;20|1|2.50"},
}

// groupedDerivedStarLabelCases holds both pins' columns, types and rows.
var groupedDerivedStarLabelCases = []struct{ sql, cols, types, rows string }{
	{`SELECT x.*,1 FROM (SELECT v,w FROM gdl) x GROUP BY x.v,x.w`, "v,w,1", "INT,INT,BIGINT", "10|3|1;20|1|1;5|2|1;15|4|1;NULL|5|1"},
	{`SELECT x.*, 1 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,1", "INT,INT,BIGINT", "NULL|5|1;5|2|1;10|3|1;15|4|1;20|1|1"},
	{`SELECT x.*, 1 AS one FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,one", "INT,INT,BIGINT", "NULL|5|1;5|2|1;10|3|1;15|4|1;20|1|1"},
	{`SELECT 1, x.*, 2 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 2`, "1,v,w,2", "BIGINT,INT,INT,BIGINT", "1|NULL|5|2;1|5|2|2;1|10|3|2;1|15|4|2;1|20|1|2"},
	{`SELECT x.v, x.*, x.w + 1 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,v,w,x.w + 1", "INT,INT,INT,BIGINT", "NULL|NULL|5|6;5|5|2|3;10|10|3|4;15|15|4|5;20|20|1|2"},
	{`SELECT *, 'a' FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,a", "INT,INT,VARCHAR", "NULL|5|a;5|2|a;10|3|a;15|4|a;20|1|a"},
	{`SELECT x.*, COUNT(*) FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,COUNT(*)", "INT,INT,BIGINT", "NULL|5|1;5|2|1;10|3|1;15|4|1;20|1|1"},
	{`SELECT x.*, count(x.v), SUM(x.w) FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,count(x.v),SUM(x.w)", "INT,INT,BIGINT,DECIMAL", "NULL|5|0|5;5|2|1|2;10|3|1|3;15|4|1|4;20|1|1|1"},
	{`SELECT x.*, x.v * 2, 1 + 1 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 3 DESC`, "v,w,x.v * 2,1 + 1", "INT,INT,BIGINT,BIGINT", "20|1|40|2;15|4|30|2;10|3|20|2;5|2|10|2;NULL|5|NULL|2"},
	{`SELECT x.*, 1, 1 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,1,1", "INT,INT,BIGINT,BIGINT", "NULL|5|1|1;5|2|1|1;10|3|1|1;15|4|1|1;20|1|1|1"},
	{`SELECT x.*, 1 FROM (SELECT v, w FROM gdl WHERE v > 99) x GROUP BY x.v, x.w`, "v,w,1", "INT,INT,BIGINT", ""},
	{`SELECT 1, x.*, COUNT(*) FROM (SELECT v, w FROM gdl WHERE v > 99) x GROUP BY x.v, x.w`, "1,v,w,COUNT(*)", "BIGINT,INT,INT,BIGINT", ""},
	{`SELECT x.*, 1 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 3, 1 LIMIT 2 OFFSET 1`, "v,w,1", "INT,INT,BIGINT", "5|2|1;10|3|1"},
	{`SELECT x.*, x.v AS k, 7 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 3 DESC`, "v,w,k,7", "INT,INT,INT,BIGINT", "20|1|20|7;15|4|15|7;10|3|10|7;5|2|5|7;NULL|5|NULL|7"},
	{`SELECT x.v, 1 FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,1", "INT,BIGINT", "NULL|1;5|1;10|1;15|1;20|1"},
	{`SELECT x.v, COUNT(*), x.w FROM (SELECT v, w FROM gdl) x GROUP BY x.v, x.w ORDER BY 1`, "v,COUNT(*),w", "INT,BIGINT,INT", "NULL|1|5;5|1|2;10|1|3;15|1|4;20|1|1"},
}

func TestGroupedDerivedStarLabel(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range groupedDerivedStarLabelSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range groupedDerivedStarLabelCases {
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

func TestGroupedDerivedStarLabelOverProtocol(t *testing.T) {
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
	for _, q := range groupedDerivedStarLabelSetup {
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
	for _, tc := range groupedDerivedStarLabelCases {
		check(tc, true)
	}
	for _, tc := range groupedDerivedStarLabelWireCases {
		check(tc, true)
	}
}
