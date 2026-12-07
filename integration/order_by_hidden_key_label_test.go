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

// A qualified or expression ORDER BY key that is not a select item gets a
// generated per-row column (addHiddenOrderByCols), labelled __orderby_N
// after its ORDER BY position. The sort found that column by its label,
// which a select alias can spell (audit #546 of #65): with
//
//	SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY dn.v, id
//
// the sort read the visible item w instead of the source column dn.v. A
// qualified name is a column reference, never an alias, and an expression
// key is evaluated over the row
// (https://dev.mysql.com/doc/refman/8.4/en/select.html), so MySQL 8.4.13
// and 8.0.46 (identical results) sort by dn.v here. Generated keys are
// now found by their identity (selectColInfo.orderByKey), not their
// label, at any ORDER BY index, also with windows; a bare name is still
// the visible alias and a position the select item.

var orderHiddenLabelSetup = []string{
	`CREATE TABLE dn (id INT, v INT, w INT, g INT)`,
	`INSERT INTO dn VALUES (1,30,5,1),(2,NULL,4,2),(3,50,1,1),(4,20,3,2),(5,40,2,1)`,
	`CREATE TABLE de (id INT, v INT, w INT, g INT)`,
	`CREATE TABLE ds (id INT, s VARCHAR(10) COLLATE utf8mb4_general_ci)`,
	`INSERT INTO ds VALUES (1,'b'),(2,'A'),(3,'a'),(4,'B')`,
}

var orderHiddenLabelCases = []struct{ sql, want, meta string }{
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY dn.v, id`,
		"4|4|2;3|3|4;5|5|1;2|2|5;1|1|3", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY dn.v DESC, id`,
		"1|1|3;2|2|5;5|5|1;3|3|4;4|4|2", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT v AS __orderby_0, v AS w, id FROM dn ORDER BY dn.w, id`,
		"50|50|3;40|40|5;20|20|4;NULL|NULL|2;30|30|1", "__orderby_0:INT,w:INT,id:INT"},
	{`SELECT v AS __orderby_0, v AS w, id FROM dn ORDER BY dn.w DESC, id`,
		"30|30|1;NULL|NULL|2;20|20|4;40|40|5;50|50|3", "__orderby_0:INT,w:INT,id:INT"},
	{`SELECT w AS __orderby_1, w AS v, id FROM dn ORDER BY g, dn.v, id`,
		"5|5|1;2|2|5;1|1|3;4|4|2;3|3|4", "__orderby_1:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_1, w AS v, id FROM dn ORDER BY g DESC, dn.v DESC, id`,
		"3|3|4;4|4|2;1|1|3;2|2|5;5|5|1", "__orderby_1:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, id FROM dn ORDER BY dn.v, id`,
		"4|2;3|4;5|1;2|5;1|3", "__orderby_0:INT,id:INT"},
	{`SELECT id, w AS __orderby_0 FROM dn ORDER BY dn.v, id`,
		"2|4;4|3;1|5;5|2;3|1", "id:INT,__orderby_0:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn d ORDER BY d.v, id`,
		"4|4|2;3|3|4;5|5|1;2|2|5;1|1|3", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn WHERE id > 1 ORDER BY dn.v, id`,
		"4|4|2;3|3|4;2|2|5;1|1|3", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT v + 0 AS __orderby_0, id FROM dn ORDER BY dn.w`,
		"50|3;40|5;20|4;NULL|2;30|1", "__orderby_0:BIGINT,id:INT"},
	{`SELECT v + 0 AS __orderby_0, id FROM dn ORDER BY w + 0`,
		"50|3;40|5;20|4;NULL|2;30|1", "__orderby_0:BIGINT,id:INT"},
	{`SELECT id, v + 0 AS __orderby_1 FROM dn ORDER BY g, w + 0`,
		"3|50;5|40;1|30;4|20;2|NULL", "id:INT,__orderby_1:BIGINT"},
	{`SELECT id, CONCAT(s, '') AS __orderby_0 FROM ds ORDER BY ds.s, id`,
		"2|A;3|a;1|b;4|B", "id:INT,__orderby_0:VARCHAR"},
	{`SELECT id AS __orderby_0, s FROM ds ORDER BY ds.s, id`,
		"2|A;3|a;1|b;4|B", "__orderby_0:INT,s:VARCHAR"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY dn.v, id LIMIT 2`,
		"4|4|2;3|3|4", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY dn.v DESC, id LIMIT 2 OFFSET 1`,
		"2|2|5;5|5|1", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM de ORDER BY de.v, id`,
		"", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM dn ORDER BY dn.v, id`,
		"4|4|2|2;3|3|4|4;5|5|1|1;2|2|5|5;1|1|3|3", "__orderby_0:INT,v:INT,id:INT,r:UNSIGNED BIGINT"},
	{`SELECT v AS __orderby_0, v AS w, id, SUM(v) OVER () AS s FROM dn ORDER BY dn.w DESC, id`,
		"30|30|1|140;NULL|NULL|2|140;20|20|4|140;40|40|5|140;50|50|3|140", "__orderby_0:INT,w:INT,id:INT,s:DECIMAL"},
	{`SELECT w AS __orderby_1, w AS v, id, ROW_NUMBER() OVER (ORDER BY id DESC) AS r FROM dn ORDER BY g, dn.v, id`,
		"5|5|1|5;2|2|5|1;1|1|3|3;4|4|2|4;3|3|4|2", "__orderby_1:INT,v:INT,id:INT,r:UNSIGNED BIGINT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY __orderby_0`,
		"1|1|3;2|2|5;3|3|4;4|4|2;5|5|1", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY __orderby_0 DESC`,
		"5|5|1;4|4|2;3|3|4;2|2|5;1|1|3", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY v DESC`,
		"5|5|1;4|4|2;3|3|4;2|2|5;1|1|3", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY 2 DESC`,
		"5|5|1;4|4|2;3|3|4;2|2|5;1|1|3", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY 3 DESC, 1`,
		"2|2|5;3|3|4;1|1|3;4|4|2;5|5|1", "__orderby_0:INT,v:INT,id:INT"},
	{`SELECT v AS w, w AS v, id FROM dn ORDER BY 2, 1`,
		"50|1|3;40|2|5;20|3|4;NULL|4|2;30|5|1", "w:INT,v:INT,id:INT"},
	{`SELECT w AS v, id FROM dn ORDER BY v`,
		"1|3;2|5;3|4;4|2;5|1", "v:INT,id:INT"},
	{`SELECT w AS v, id FROM dn ORDER BY dn.v, id`,
		"4|2;3|4;5|1;2|5;1|3", "v:INT,id:INT"},
	{`SELECT v + 0 AS __orderby_0, id FROM dn ORDER BY id`,
		"30|1;NULL|2;50|3;20|4;40|5", "__orderby_0:BIGINT,id:INT"},
	{`SELECT UPPER(s) AS __orderby_0, id FROM ds ORDER BY id`,
		"B|1;A|2;A|3;B|4", "__orderby_0:VARCHAR,id:INT"},
}

// orderHiddenLabelErrors keep #65's position error.
var orderHiddenLabelErrors = []string{
	`SELECT w AS __orderby_0, w AS v, id FROM dn ORDER BY 4`,
}

func TestOrderByHiddenKeyLabel(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range orderHiddenLabelSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range orderHiddenLabelCases {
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
	for _, q := range orderHiddenLabelErrors {
		if got := rowsToStr(t, db, ctx, q); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s = %q, want 1054", q, got)
		}
	}
}

// Over the MySQL protocol the text query and COM_STMT_PREPARE/EXECUTE
// return MySQL's rows, column names and types (no hidden column is
// sent); a position past the select list is 1054 from both.
func TestOrderByHiddenKeyLabelOverProtocol(t *testing.T) {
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
	for _, q := range orderHiddenLabelSetup {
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
	for _, tc := range orderHiddenLabelCases {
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
			return fmt.Sprintf("error %v, want MySQL error 1054", err)
		}
		if me.Number != 1054 || string(me.SQLState[:]) != "42S22" || me.Message != "Unknown column '4' in 'order clause'" {
			return fmt.Sprintf("got %d %s %q, want 1054 42S22", me.Number, me.SQLState[:], me.Message)
		}
		return ""
	}
	for _, q := range orderHiddenLabelErrors {
		stmt, err := db.PrepareContext(ctx, q)
		if err == nil {
			_ = stmt.Close()
			t.Errorf("prepare %s: succeeded, want 1054", q)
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
