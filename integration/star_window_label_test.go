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

// An unaliased window expression beside a star is named after its text
// (#94), as MySQL 8.4.13 and 8.0.46 name it: SELECT x.*, ROW_NUMBER()
// OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x
// has the columns v, w, ROW_NUMBER() OVER (ORDER BY x.w) and COUNT(*)
// OVER (), where CobaltDB named them ROW_NUMBER and COUNT before #93's
// result slots (7e47f628). Pinned over evaluated derived tables (DISTINCT,
// UNION ALL, LIMIT 0, GROUP BY in the outer query), views evaluated as
// one (ORDER BY ... LIMIT, GROUP BY), an inlined CTE and a base table;
// qualified and bare stars, a window item before the star, explicit
// aliases, a window inside an expression, lower case and extra spaces as
// written, a named window extended in OVER (...), empty results and a
// star-free control; columns, types and rows, by COM_QUERY and prepared
// execution (the raw COM_STMT_PREPARE names are checked in pkg/protocol;
// the embedded API is checked for the names, its DECIMAL values carry no
// display scale).

var starWindowLabelSetup = []string{
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE TABLE dwe (id INT, v INT, w INT)`,
	`CREATE VIEW dwv AS SELECT v, w FROM dwa ORDER BY v LIMIT 10`,
	`CREATE VIEW dwg AS SELECT w, COUNT(*) AS n FROM dwa GROUP BY w`,
}

// starWindowLabelCases holds both pins' columns, types and rows.
var starWindowLabelCases = []struct{ sql, cols, types, rows string }{
	{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w),COUNT(*) OVER ()", "INT,INT,UNSIGNED BIGINT,BIGINT", "20|1|1|5;5|2|2|5;10|3|3|5;15|4|4|5;NULL|5|5|5"},
	{`SELECT *, ROW_NUMBER() OVER (ORDER BY w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER() OVER (ORDER BY w),COUNT(*) OVER ()", "INT,INT,UNSIGNED BIGINT,BIGINT", "20|1|1|5;5|2|2|5;10|3|3|5;15|4|4|5;NULL|5|5|5"},
	{`SELECT ROW_NUMBER() OVER (ORDER BY w), x.* FROM (SELECT v, w FROM dwa) x`, "ROW_NUMBER() OVER (ORDER BY w),v,w", "UNSIGNED BIGINT,INT,INT", "1|20|1;2|5|2;3|10|3;4|15|4;5|NULL|5"},
	{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) AS rn, COUNT(*) OVER () c FROM (SELECT v, w FROM dwa) x`, "v,w,rn,c", "INT,INT,UNSIGNED BIGINT,BIGINT", "20|1|1|5;5|2|2|5;10|3|3|5;15|4|4|5;NULL|5|5|5"},
	{`SELECT v, ROW_NUMBER() OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x`, "v,ROW_NUMBER() OVER (ORDER BY x.w),COUNT(*) OVER ()", "INT,UNSIGNED BIGINT,BIGINT", "20|1|5;5|2|5;10|3|5;15|4|5;NULL|5|5"},
	{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w), COUNT(*) OVER () FROM (SELECT v, w FROM dwe) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w),COUNT(*) OVER ()", "INT,INT,UNSIGNED BIGINT,BIGINT", ""},
	{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) FROM (SELECT v, w FROM dwa) x ORDER BY 3 DESC`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w)", "INT,INT,UNSIGNED BIGINT", "NULL|5|5;15|4|4;10|3|3;5|2|2;20|1|1"},
	{`SELECT t.*, ROW_NUMBER() OVER (ORDER BY t.w) FROM dwa t`, "id,v,w,ROW_NUMBER() OVER (ORDER BY t.w)", "INT,INT,INT,UNSIGNED BIGINT", "2|20|1|1;2|5|2|2;1|10|3|3;3|15|4|4;3|NULL|5|5"},
	{`WITH c AS (SELECT v, w FROM dwa) SELECT *, ROW_NUMBER() OVER (ORDER BY w) FROM c`, "v,w,ROW_NUMBER() OVER (ORDER BY w)", "INT,INT,UNSIGNED BIGINT", "20|1|1;5|2|2;10|3|3;15|4|4;NULL|5|5"},
	{`SELECT x.*, COUNT(*) OVER () FROM (SELECT v, w FROM dwa) x WHERE 1 = 0`, "v,w,COUNT(*) OVER ()", "INT,INT,BIGINT", ""},
	{`SELECT x.*, row_number() over (order by x.w) FROM (SELECT v, w FROM dwa) x`, "v,w,row_number() over (order by x.w)", "INT,INT,UNSIGNED BIGINT", "20|1|1;5|2|2;10|3|3;15|4|4;NULL|5|5"},
	{`SELECT x.*, ROW_NUMBER()   OVER   (ORDER BY x.w) FROM (SELECT v, w FROM dwa) x`, "v,w,ROW_NUMBER()   OVER   (ORDER BY x.w)", "INT,INT,UNSIGNED BIGINT", "20|1|1;5|2|2;10|3|3;15|4|4;NULL|5|5"},
	{`SELECT x.*, FIRST_VALUE(v) OVER (w1 ROWS UNBOUNDED PRECEDING) FROM (SELECT v, w FROM dwa) x WINDOW w1 AS (ORDER BY w)`, "v,w,FIRST_VALUE(v) OVER (w1 ROWS UNBOUNDED PRECEDING)", "INT,INT,BIGINT", "20|1|20;5|2|20;10|3|20;15|4|20;NULL|5|20"},
	{`SELECT dwv.*, ROW_NUMBER() OVER (ORDER BY w) FROM dwv`, "v,w,ROW_NUMBER() OVER (ORDER BY w)", "INT,INT,UNSIGNED BIGINT", "20|1|1;5|2|2;10|3|3;15|4|4;NULL|5|5"},
	{`SELECT g.*, SUM(n) OVER (ORDER BY w), NTILE(2) OVER (ORDER BY w) FROM dwg g`, "w,n,SUM(n) OVER (ORDER BY w),NTILE(2) OVER (ORDER BY w)", "INT,BIGINT,DECIMAL,UNSIGNED BIGINT", "1|1|1|1;2|1|2|1;3|1|3|1;4|1|4|2;5|1|5|2"},
	{`SELECT x.*, DENSE_RANK() OVER (ORDER BY x.w DESC), PERCENT_RANK() OVER (ORDER BY x.w), CUME_DIST() OVER (ORDER BY x.w) FROM (SELECT DISTINCT v, w FROM dwa) x`, "v,w,DENSE_RANK() OVER (ORDER BY x.w DESC),PERCENT_RANK() OVER (ORDER BY x.w),CUME_DIST() OVER (ORDER BY x.w)", "INT,INT,UNSIGNED BIGINT,DOUBLE,DOUBLE", "20|1|5|0|0.2;5|2|4|0.25|0.4;10|3|3|0.5|0.6;15|4|2|0.75|0.8;NULL|5|1|1|1"},
	{`SELECT x.*, AVG(v) OVER (PARTITION BY w % 2 ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (SELECT v, w FROM dwa UNION ALL SELECT 1, 2) x`, "v,w,AVG(v) OVER (PARTITION BY w % 2 ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "BIGINT,BIGINT,DECIMAL", "1|2|1.0000;5|2|3.0000;15|4|10.0000;NULL|5|NULL;10|3|10.0000;20|1|15.0000"},
	{`SELECT x.*, LEAD(v) OVER (ORDER BY w), NTH_VALUE(v, 2) OVER (ORDER BY w) FROM (SELECT v, w FROM dwa) AS x WHERE w > 1 ORDER BY w`, "v,w,LEAD(v) OVER (ORDER BY w),NTH_VALUE(v, 2) OVER (ORDER BY w)", "INT,INT,BIGINT,BIGINT", "5|2|10|NULL;10|3|15|10;15|4|NULL|10;NULL|5|NULL|10"},
	{`SELECT x.*, ROW_NUMBER() OVER (ORDER BY x.w) FROM (SELECT v, w FROM dwa LIMIT 0) x`, "v,w,ROW_NUMBER() OVER (ORDER BY x.w)", "INT,INT,UNSIGNED BIGINT", ""},
	{`SELECT x.*, MAX(v) OVER () FROM (SELECT v, w FROM dwa) x GROUP BY v, w`, "v,w,MAX(v) OVER ()", "INT,INT,BIGINT", "10|3|20;20|1|20;5|2|20;15|4|20;NULL|5|20"},
}

func TestStarWindowLabel(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starWindowLabelSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range starWindowLabelCases {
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
	}
}

func TestStarWindowLabelOverProtocol(t *testing.T) {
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
	for _, q := range starWindowLabelSetup {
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
	for _, tc := range starWindowLabelCases {
		check(tc, true)
	}
}
