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

// A bare NULL select item, aliased or not, has MySQL's NULL column type
// (#89) over COM_QUERY and prepared execution, with and without rows: in
// a base table query, a grouped one, an outer query over a derived table
// (also after a star) and a CTE. CobaltDB sent VARCHAR. Controls keep
// their types: a set operation of NULL and 1 is BIGINT, CAST(NULL AS
// SIGNED) BIGINT, CAST(NULL AS CHAR) VARCHAR, COALESCE(NULL, 1) BIGINT
// and a nullable INT column INT. MySQL 8.4.13 and 8.0.46 agree on every
// case.

var nullLiteralTypeSetup = []string{
	`CREATE TABLE nlt (id INT, v INT, w INT)`,
	`INSERT INTO nlt VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
}

// nullLiteralTypeCases holds both pins' columns, types and rows.
var nullLiteralTypeCases = []struct{ sql, cols, types, rows string }{
	{`SELECT NULL`, "NULL", "NULL", "NULL"},
	{`SELECT NULL AS n`, "n", "NULL", "NULL"},
	{`SELECT NULL FROM nlt GROUP BY nlt.v ORDER BY nlt.v`, "NULL", "NULL", "NULL;NULL;NULL;NULL;NULL"},
	{`SELECT NULL FROM nlt WHERE id > 99`, "NULL", "NULL", ""},
	{`SELECT NULL AS n FROM nlt WHERE id > 99`, "n", "NULL", ""},
	{`SELECT x.*, NULL FROM (SELECT v, w FROM nlt) x GROUP BY x.v, x.w ORDER BY 1`, "v,w,NULL", "INT,INT,NULL", "NULL|5|NULL;5|2|NULL;10|3|NULL;15|4|NULL;20|1|NULL"},
	{`SELECT x.*, NULL AS n FROM (SELECT v, w FROM nlt WHERE v > 99) x GROUP BY x.v, x.w`, "v,w,n", "INT,INT,NULL", ""},
	{`SELECT id, NULL AS n, v FROM nlt ORDER BY id, v`, "id,n,v", "INT,NULL,INT", "1|NULL|10;2|NULL|5;2|NULL|20;3|NULL|NULL;3|NULL|15"},
	{`SELECT NULL, COUNT(*) FROM nlt`, "NULL,COUNT(*)", "NULL,BIGINT", "NULL|5"},
	{`SELECT x.v, NULL FROM (SELECT v, w FROM nlt) x GROUP BY x.v ORDER BY 1`, "v,NULL", "INT,NULL", "NULL|NULL;5|NULL;10|NULL;15|NULL;20|NULL"},
	{`SELECT x.v, NULL AS n FROM (SELECT v, w FROM nlt) x ORDER BY 1 LIMIT 2`, "v,n", "INT,NULL", "NULL|NULL;5|NULL"},
	{`WITH c AS (SELECT v FROM nlt) SELECT c.v, NULL FROM c ORDER BY 1 LIMIT 2`, "v,NULL", "INT,NULL", "NULL|NULL;5|NULL"},
	{`SELECT NULL UNION SELECT 1`, "NULL", "BIGINT", "NULL;1"},
	{`SELECT 1 UNION SELECT NULL`, "1", "BIGINT", "1;NULL"},
	{`SELECT CAST(NULL AS SIGNED)`, "CAST(NULL AS SIGNED)", "BIGINT", "NULL"},
	{`SELECT CAST(NULL AS CHAR)`, "CAST(NULL AS CHAR)", "VARCHAR", "NULL"},
	{`SELECT COALESCE(NULL, 1)`, "COALESCE(NULL, 1)", "BIGINT", "1"},
	{`SELECT v FROM nlt WHERE v IS NULL`, "v", "INT", "NULL"},
}

func TestNullLiteralTypeOverProtocol(t *testing.T) {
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
	for _, q := range nullLiteralTypeSetup {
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
	for _, tc := range nullLiteralTypeCases {
		check(tc, true)
	}
}
