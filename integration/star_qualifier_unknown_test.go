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

// A qualified star that names no table of its SELECT's FROM clause is
// MySQL's 1051 (42S02) "Unknown table 'y'", with the qualifier as written
// and no schema (#74). MySQL 8.4.13 and 8.0.46 both refuse it whether the
// source is a base table, a join, a grouped or windowed query, a derived
// table, a view or a CTE, populated or empty, and before the select
// list's and WHERE's unknown columns (1054); an aliased table is named by
// its alias only (`SELECT dw.* FROM dw d` is 1051 'dw'), and a table the
// FROM clause does not name is unknown even when it exists. A missing
// table anywhere in the statement is reported first (1146). The select
// list of an EXISTS subquery is not checked. CobaltDB returned no
// columns, every column of an unrelated derived source, or NULLs, and the
// one path that refused it (#67) sent 'p.y'.

var starQualifierSetup = []string{
	`CREATE TABLE dw (id INT, v INT, w INT)`,
	`CREATE TABLE de (id INT, v INT, w INT)`,
	`CREATE TABLE x (id INT, z INT)`,
	`INSERT INTO dw VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	`INSERT INTO x VALUES (1,100)`,
	`CREATE VIEW dv AS SELECT id, v + 0 AS v, w FROM dw`,
	`CREATE VIEW dev AS SELECT id, v + 0 AS v, w FROM de`,
}

// starQualifierErrors lists statements both pins refuse with 1051 and the
// table the message names.
var starQualifierErrors = []struct{ sql, table string }{
	{`SELECT y.* FROM dw d`, "y"},
	{`SELECT y.* FROM de d`, "y"},
	{`SELECT y.* FROM dw`, "y"},
	{`SELECT y.* FROM dw d GROUP BY d.id`, "y"},
	{`SELECT y.*, d.id FROM dw d GROUP BY d.id HAVING COUNT(*) > 1`, "y"},
	{`SELECT y.*, SUM(d.v) OVER () AS s FROM dw d`, "y"},
	{`SELECT y.* FROM (SELECT id, v, w FROM dw) d`, "y"},
	{`SELECT y.* FROM (SELECT id, v, w FROM de) d`, "y"},
	{`SELECT y.*, COUNT(*) AS c FROM (SELECT id, v, w FROM dw) d`, "y"},
	{`SELECT y.*, SUM(d.v) AS s FROM (SELECT id, v, w FROM dw) d GROUP BY d.id`, "y"},
	{`SELECT y.* FROM dv`, "y"},
	{`SELECT y.* FROM dev v`, "y"},
	{`SELECT y.* FROM dw a JOIN de b ON a.id = b.id`, "y"},
	{`SELECT a.*, y.* FROM dw a JOIN dw b ON a.id = b.id`, "y"},
	{`SELECT y.* FROM dw d LEFT JOIN de e ON d.id = e.id`, "y"},
	{`SELECT y.* FROM dw a JOIN (de b JOIN dw c ON b.id = c.id) ON a.id = b.id`, "y"},
	{`SELECT y.* FROM dw d, (SELECT 1 AS k) z`, "y"},
	{`SELECT dw.* FROM dw d`, "dw"},
	{`SELECT dw.* FROM de d`, "dw"},
	{`SELECT x.* FROM dw d`, "x"},
	{`WITH c AS (SELECT * FROM dw) SELECT y.* FROM c`, "y"},
	{`WITH c AS (SELECT * FROM dw) SELECT c.* FROM c k`, "c"},
	{`SELECT * FROM (SELECT y.* FROM dw d) t`, "y"},
	{`SELECT y.* FROM dw d UNION SELECT * FROM dw`, "y"},
	{`SELECT * FROM dw d UNION SELECT y.* FROM de`, "y"},
	// Before unknown columns, in WHERE, the select list and ORDER BY.
	{`SELECT y.* FROM dw d WHERE d.zz = 1`, "y"},
	{`SELECT y.* FROM dw d WHERE nosuchcol = 1`, "y"},
	{`SELECT d.zz, y.* FROM dw d`, "y"},
	{`SELECT y.* FROM dw d ORDER BY y.id`, "y"},
	{`SELECT y.* FROM dw d LIMIT 0`, "y"},
}

// starQualifierControls are statements both pins answer: visible
// qualifiers, a missing table reported as 1146 first, and the EXISTS
// select list. err is "" or the expected MySQL error number.
var starQualifierControls = []struct {
	sql, cols, rows string
	errno           uint16
}{
	{`SELECT d.* FROM dw d ORDER BY id, w`, "id,v,w", "1|10|3;2|20|1;2|5|2;3|15|4;3|NULL|5", 0},
	{`SELECT dw.* FROM dw ORDER BY w`, "id,v,w", "2|20|1;2|5|2;1|10|3;3|15|4;3|NULL|5", 0},
	{`SELECT x.* FROM dw x ORDER BY w`, "id,v,w", "2|20|1;2|5|2;1|10|3;3|15|4;3|NULL|5", 0},
	{`SELECT a.*, b.* FROM dw a JOIN x b ON a.id = b.id ORDER BY a.w`, "id,v,w,id,z", "1|10|3|1|100", 0},
	{`SELECT dw.* FROM dw d JOIN dw ON d.id = dw.id ORDER BY dw.w, d.w LIMIT 2`, "id,v,w", "2|20|1;2|20|1", 0},
	{`SELECT d.*, SUM(d.v) OVER () AS s FROM (SELECT id, v, w FROM dw) d ORDER BY d.w`, "id,v,w,s", "2|20|1|50;2|5|2|50;1|10|3|50;3|15|4|50;3|NULL|5|50", 0},
	{`WITH c AS (SELECT * FROM dw) SELECT c.* FROM c ORDER BY w`, "id,v,w", "2|20|1;2|5|2;1|10|3;3|15|4;3|NULL|5", 0},
	{`SELECT v.* FROM dev v`, "id,v,w", "", 0},
	{`SELECT d.*, d.* FROM dw d WHERE id = 1`, "id,v,w,id,v,w", "1|10|3|1|10|3", 0},
	{`SELECT * FROM (SELECT 1 AS k) z WHERE EXISTS (SELECT y.* FROM dw d)`, "k", "1", 0},
	{`SELECT y.* FROM nosuch d`, "", "", 1146},
	{`SELECT y.* FROM dw d, nosuch n`, "", "", 1146},
}

func TestUnknownStarQualifier(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starQualifierSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range starQualifierErrors {
		rows, err := db.Query(ctx, tc.sql)
		if err == nil {
			_ = rows.Close()
			t.Errorf("%s: no error, want Unknown table '%s'", tc.sql, tc.table)
			continue
		}
		if want := fmt.Sprintf("Unknown table '%s'", tc.table); err.Error() != want {
			t.Errorf("%s: %v, want %s", tc.sql, err, want)
		}
	}
	for _, tc := range starQualifierControls {
		if tc.errno != 0 {
			continue
		}
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.rows {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.rows)
		}
	}
}

func TestUnknownStarQualifierOverProtocol(t *testing.T) {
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
	for _, q := range starQualifierSetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	collect := func(rows *sql.Rows) (string, string, error) {
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			return "", "", err
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", "", err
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
		return strings.Join(cols, ","), strings.Join(out, ";"), rows.Err()
	}
	// checkErr wants MySQL's error number, SQLSTATE and, for 1051, text.
	checkErr := func(where, sqlText string, err error, errno uint16, table string) {
		t.Helper()
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			t.Errorf("%s %s: %v, want MySQL error %d", where, sqlText, err, errno)
			return
		}
		if me.Number != errno || string(me.SQLState[:]) != "42S02" {
			t.Errorf("%s %s: %d (%s) %s, want %d (42S02)", where, sqlText, me.Number, me.SQLState, me.Message, errno)
			return
		}
		if errno == 1051 {
			if want := fmt.Sprintf("Unknown table '%s'", table); me.Message != want {
				t.Errorf("%s %s: message %q, want %q", where, sqlText, me.Message, want)
			}
		}
	}
	for _, tc := range starQualifierErrors {
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			_ = rows.Close()
		}
		checkErr("query", tc.sql, err, 1051, tc.table)
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err == nil {
			_ = stmt.Close()
		}
		checkErr("prepare", tc.sql, err, 1051, tc.table)
	}
	for _, tc := range starQualifierControls {
		rows, err := db.QueryContext(ctx, tc.sql)
		if tc.errno != 0 {
			if err == nil {
				_ = rows.Close()
			}
			checkErr("query", tc.sql, err, tc.errno, "")
			continue
		}
		if err != nil {
			t.Errorf("query %s: %v", tc.sql, err)
			continue
		}
		if cols, got, err := collect(rows); err != nil || cols != tc.cols || got != tc.rows {
			t.Errorf("query %s = [%s] %q (%v), want [%s] %q", tc.sql, cols, got, err, tc.cols, tc.rows)
		}
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		if rows, err = stmt.QueryContext(ctx); err != nil {
			t.Errorf("execute %s: %v", tc.sql, err)
		} else if cols, got, err := collect(rows); err != nil || cols != tc.cols || got != tc.rows {
			t.Errorf("execute %s = [%s] %q (%v), want [%s] %q", tc.sql, cols, got, err, tc.cols, tc.rows)
		}
		_ = stmt.Close()
	}
	// DROP TABLE keeps its schema-qualified 1051 wording.
	for _, q := range []string{`DROP TABLE nosuch`, `DROP TABLE p.nosuch`} {
		_, err := db.ExecContext(ctx, q)
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1051 || me.Message != "Unknown table 'p.nosuch'" {
			t.Errorf("%s: %v, want 1051 Unknown table 'p.nosuch'", q, err)
		}
	}
}
