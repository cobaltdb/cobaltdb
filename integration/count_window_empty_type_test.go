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

// COUNT(*) and COUNT(expr) OVER (...) are BIGINT NOT NULL whatever the
// rows (#70): MySQL types the window function like the aggregate
// (https://dev.mysql.com/doc/refman/8.4/en/aggregate-functions.html:
// "COUNT(expr) ... The result is a BIGINT value"), and MySQL 8.4.13 and
// 8.0.46 both send LONGLONG with flags NOT_NULL NUM for these columns,
// also with no rows. CobaltDB typed the column from its values, so an
// empty result was VARCHAR. The text query and prepared execution both
// carry the column metadata checked here; the COM_STMT_PREPARE response
// itself is checked in pkg/protocol (TestCountWindowPrepareMetadata).

var countWindowTypeSetup = []string{
	`CREATE TABLE dwe (id INT, v INT, w INT)`,
	`CREATE TABLE dwa (id INT, v INT, w INT)`,
	`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`CREATE VIEW dwv AS SELECT id, v + 0 AS v, w FROM dwe`,
	`CREATE VIEW dwav AS SELECT id, v + 0 AS v, w FROM dwa`,
}

// meta lists name:type:nullable per column.
var countWindowTypeCases = []struct{ sql, want, meta string }{
	// Empty base, derived and evaluated-view inputs.
	{`SELECT id, SUM(v) AS t, COUNT(*) OVER () AS n FROM dwe GROUP BY id`, "", "id:INT:true,t:DECIMAL:true,n:BIGINT:false"},
	{`SELECT d.id, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwe) d`, "", "id:INT:true,n:BIGINT:false"},
	{`SELECT id, COUNT(v) OVER () AS n FROM dwe`, "", "id:INT:true,n:BIGINT:false"},
	{`SELECT id, COUNT(v) OVER () AS n FROM dwv`, "", "id:INT:true,n:BIGINT:false"},
	{`SELECT COUNT(*) OVER () FROM dwe`, "", "COUNT(*) OVER ():BIGINT:false"},
	{`SELECT id, COUNT(DISTINCT v) AS n, COUNT(*) OVER () AS c FROM dwe GROUP BY id`, "", "id:INT:true,n:BIGINT:false,c:BIGINT:false"},
	// Populated inputs, a NULL value and a NULL argument.
	{`SELECT id, COUNT(*) OVER (PARTITION BY id) AS n, COUNT(v) OVER (ORDER BY w) AS c FROM dwa ORDER BY w`,
		"2|2|1;2|2|2;1|1|3;3|2|4;3|2|4", "id:INT:true,n:BIGINT:false,c:BIGINT:false"},
	{`SELECT d.id, COUNT(d.v) OVER (PARTITION BY d.id) AS n FROM (SELECT id, v, w FROM dwa) d ORDER BY d.w`,
		"2|2;2|2;1|1;3|1;3|1", "id:INT:true,n:BIGINT:false"},
	{`SELECT id, COUNT(v) OVER (ORDER BY w) AS n FROM dwav ORDER BY w`, "2|1;2|2;1|3;3|4;3|4", "id:INT:true,n:BIGINT:false"},
	{`SELECT id, COUNT(NULL) OVER () AS n FROM dwa ORDER BY w`, "2|0;2|0;1|0;3|0;3|0", "id:INT:true,n:BIGINT:false"},
	// Controls: other window types and the aggregate COUNT.
	{`SELECT id, ROW_NUMBER() OVER () AS r, SUM(v) OVER () AS s, COUNT(*) OVER () AS c FROM dwe`, "", "id:INT:true,r:UNSIGNED BIGINT:false,s:DECIMAL:true,c:BIGINT:false"},
	{`SELECT id, COUNT(*) AS c FROM dwe GROUP BY id`, "", "id:INT:true,c:BIGINT:false"},
}

func TestCountWindowEmptyType(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range countWindowTypeSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range countWindowTypeCases {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

func TestCountWindowEmptyTypeOverProtocol(t *testing.T) {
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
	for _, q := range countWindowTypeSetup {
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
			nullable, _ := ct.Nullable()
			meta[i] = fmt.Sprintf("%s:%s:%v", ct.Name(), ct.DatabaseTypeName(), nullable)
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
	for _, tc := range countWindowTypeCases {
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
}
