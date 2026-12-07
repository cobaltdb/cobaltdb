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

// SUM/AVG windows over a grouped MIN/MAX of an integer column are DECIMAL
// (#66): MySQL 8.4.13 and 8.0.46 send SUM(MAX(w)) OVER (...) of an INT as
// NEWDECIMAL(32,0) and AVG(MAX(w)) OVER (...) as NEWDECIMAL(14,4), with
// rows and without ("The SUM() and AVG() functions return a DECIMAL value
// for exact-value arguments",
// https://dev.mysql.com/doc/refman/8.4/en/aggregate-functions.html).
// CobaltDB typed them from their values: BIGINT/DOUBLE, or VARCHAR with no
// rows. The values below are the pins' text results; the prepare response
// itself is checked in pkg/protocol (TestGroupedAggregateWindowPrepareMetadata).

var groupedAggregateWindowSetup = []string{
	`CREATE TABLE gaw (id INT, w INT, b BIGINT, s SMALLINT, d DOUBLE, x DECIMAL(5,2))`,
	`CREATE TABLE gawe (id INT, w INT, b BIGINT, s SMALLINT, d DOUBLE, x DECIMAL(5,2))`,
	`INSERT INTO gaw VALUES (1,3,30,2,1.5,1.25),(1,4,40,5,2.5,2.50),(2,7,70,1,0.5,3.75),(3,NULL,NULL,NULL,NULL,NULL)`,
}

// meta lists name:type:nullable per column, and precision,scale for DECIMAL.
var groupedAggregateWindowCases = []struct{ sql, want, meta string }{
	{`SELECT id, SUM(MAX(w)) OVER (ORDER BY id) AS r FROM gaw GROUP BY id`,
		"1|4;2|11;3|11", "id:INT:true,r:DECIMAL:true:32,0"},
	{`SELECT id, SUM(MAX(w)) OVER (ORDER BY id) AS r FROM gawe GROUP BY id`,
		"", "id:INT:true,r:DECIMAL:true:32,0"},
	{`SELECT id, AVG(MAX(w)) OVER (ORDER BY id) AS r FROM gaw GROUP BY id`,
		"1|4.0000;2|5.5000;3|5.5000", "id:INT:true,r:DECIMAL:true:14,4"},
	{`SELECT id, AVG(MAX(w)) OVER (ORDER BY id) AS r FROM gawe GROUP BY id`,
		"", "id:INT:true,r:DECIMAL:true:14,4"},
	{`SELECT id, SUM(MIN(w)) OVER () AS r, AVG(MIN(w)) OVER () AS a FROM gaw GROUP BY id ORDER BY id`,
		"1|10|5.0000;2|10|5.0000;3|10|5.0000", "id:INT:true,r:DECIMAL:true:32,0,a:DECIMAL:true:14,4"},
	{`SELECT id, SUM(MIN(w)) OVER () AS r, AVG(MIN(w)) OVER () AS a FROM gawe GROUP BY id`,
		"", "id:INT:true,r:DECIMAL:true:32,0,a:DECIMAL:true:14,4"},
	{`SELECT id, SUM(MAX(b)) OVER () AS r, AVG(MAX(b)) OVER () AS a, SUM(MAX(s)) OVER () AS q FROM gaw GROUP BY id ORDER BY id`,
		"1|110|55.0000|6;2|110|55.0000|6;3|110|55.0000|6", "id:INT:true,r:DECIMAL:true:41,0,a:DECIMAL:true:23,4,q:DECIMAL:true:27,0"},
	{`SELECT id, SUM(MAX(b)) OVER () AS r, AVG(MAX(b)) OVER () AS a, SUM(MAX(s)) OVER () AS q FROM gawe GROUP BY id`,
		"", "id:INT:true,r:DECIMAL:true:41,0,a:DECIMAL:true:23,4,q:DECIMAL:true:27,0"},
	// Controls: approximate and exact DECIMAL inputs, plain windows, the
	// grouped MAX itself and COUNT windows keep their types and values.
	{`SELECT id, SUM(MAX(d)) OVER () AS r, AVG(MAX(d)) OVER () AS a FROM gaw GROUP BY id ORDER BY id`,
		"1|3|1.5;2|3|1.5;3|3|1.5", "id:INT:true,r:DOUBLE:true,a:DOUBLE:true"},
	{`SELECT id, SUM(MAX(x)) OVER () AS r, AVG(MAX(x)) OVER () AS a FROM gaw GROUP BY id ORDER BY id`,
		"1|6.25|3.125000;2|6.25|3.125000;3|6.25|3.125000", "id:INT:true,r:DECIMAL:true:27,2,a:DECIMAL:true:9,6"},
	{`SELECT id, SUM(MAX(x)) OVER () AS r, AVG(MAX(x)) OVER () AS a FROM gawe GROUP BY id`,
		"", "id:INT:true,r:DECIMAL:true:27,2,a:DECIMAL:true:9,6"},
	{`SELECT id, MAX(w) AS m, SUM(w) OVER () AS s FROM gaw GROUP BY id, w ORDER BY id, w`,
		"1|3|14;1|4|14;2|7|14;3|NULL|14", "id:INT:true,m:INT:true,s:DECIMAL:true:32,0"},
	{`SELECT id, SUM(w) OVER () AS s, AVG(w) OVER () AS a FROM gawe`,
		"", "id:INT:true,s:DECIMAL:true:32,0,a:DECIMAL:true:14,4"},
	{`SELECT id, MAX(w) AS m, COUNT(*) OVER () AS c FROM gawe GROUP BY id`,
		"", "id:INT:true,m:INT:true,c:BIGINT:false"},
}

func TestGroupedAggregateWindowTypeOverProtocol(t *testing.T) {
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
	for _, q := range groupedAggregateWindowSetup {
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
			if p, s, ok := ct.DecimalSize(); ok && ct.DatabaseTypeName() == "DECIMAL" {
				meta[i] += fmt.Sprintf(":%d,%d", p, s)
			}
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
	for _, tc := range groupedAggregateWindowCases {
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
