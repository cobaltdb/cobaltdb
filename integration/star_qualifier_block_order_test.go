package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// MySQL binds query blocks one at a time and reports the first error
// (#74, audit #602), so a qualified star naming no source (1051) does not
// hide an error of a block bound before it. MySQL 8.4.13 and 8.0.46 agree
// on every case below, with populated and empty tables: UNION branches
// bind left to right; a block's FROM-clause derived tables and the CTEs
// it references bind before its own select list (a CTE nothing
// references never binds, even over a missing table); within a block,
// USING columns ('from clause'), the select list, WHERE, ON, GROUP BY,
// HAVING, ORDER BY and the windows bind in that order, and a same-block
// bad star still beats unknown columns; a set operation's ORDER BY binds
// against its first branch's names; a missing table read by a block that
// binds is 1146 first. CobaltDB reported the statement-wide 1051 instead,
// wrapped derived errors as 1105 and CTE errors as "CTE c: ...".

var starBlockOrderSetup = []string{
	`CREATE TABLE dw (id INT, v INT, w INT)`,
	`CREATE TABLE dx (id INT, k INT)`,
	`CREATE TABLE dwe (id INT, v INT, w INT)`,
	`CREATE TABLE dxe (id INT, k INT)`,
	`INSERT INTO dw VALUES (1,10,3),(2,20,1)`,
	`INSERT INTO dx VALUES (1,7)`,
}

// starBlockOrderCases holds both pins' answers: an error (number,
// SQLSTATE, message) or the columns and rows over the populated tables
// and over the empty ones (dwe/dxe in place of dw/dx).
var starBlockOrderCases = []struct {
	sql              string
	errno            uint16
	state, msg       string
	cols, rows, none string
}{
	{`SELECT d.nosuch FROM dw d UNION ALL SELECT y.* FROM dw e`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`SELECT d.id FROM dw d WHERE d.nosuch=1 UNION SELECT y.* FROM dw e`, 1054, "42S22", "Unknown column 'd.nosuch' in 'where clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.nosuch FROM dw d) e`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`SELECT * FROM (SELECT d.nosuch FROM dw d) a, (SELECT y.* FROM dw e) b`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`WITH c AS (SELECT y.* FROM dw e) SELECT d.nosuch FROM dw d`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`SELECT nosuch FROM dw d UNION ALL SELECT y.* FROM dw e`, 1054, "42S22", "Unknown column 'nosuch' in 'field list'", "", "", ""},
	{`SELECT d.id FROM dw d UNION ALL SELECT d.nosuch FROM dw d UNION ALL SELECT y.* FROM dw e`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`SELECT y.* FROM (SELECT id FROM dw d WHERE nosuch = 1) e`, 1054, "42S22", "Unknown column 'nosuch' in 'where clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d JOIN dw f ON d.id = f.nosuch) e`, 1054, "42S22", "Unknown column 'f.nosuch' in 'on clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d GROUP BY d.gg) e`, 1054, "42S22", "Unknown column 'd.gg' in 'group statement'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d GROUP BY d.id HAVING d.hh > 1) e`, 1054, "42S22", "Unknown column 'd.hh' in 'having clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d ORDER BY oo) e`, 1054, "42S22", "Unknown column 'oo' in 'order clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT id FROM dw a JOIN dw b ON a.id = b.id) e`, 1052, "23000", "Column 'id' in field list is ambiguous", "", "", ""},
	{`SELECT y.* FROM (SELECT d.zz FROM dw d WHERE d.nosuch = 1) e`, 1054, "42S22", "Unknown column 'd.zz' in 'field list'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id, SUM(d.v) OVER (PARTITION BY d.pp) FROM dw d) e`, 1054, "42S22", "Unknown column 'd.pp' in 'window partition by'", "", "", ""},
	{`SELECT y.* FROM (SELECT SUM(d.v) OVER (PARTITION BY d.id ORDER BY d.qq) FROM dw d) e`, 1054, "42S22", "Unknown column 'd.qq' in 'window order by'", "", "", ""},
	{`SELECT y.* FROM (SELECT SUM(d.v) OVER (ORDER BY d.qq) FROM dw d ORDER BY d.oo) e`, 1054, "42S22", "Unknown column 'd.oo' in 'order clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id AS k, SUM(d.v) OVER (PARTITION BY k) FROM dw d) e`, 1054, "42S22", "Unknown column 'k' in 'window partition by'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d JOIN dx f USING (nosuch)) e`, 1054, "42S22", "Unknown column 'nosuch' in 'from clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.zz FROM dw d JOIN dx f USING (k)) e`, 1054, "42S22", "Unknown column 'k' in 'from clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.zz FROM dw d JOIN dx f USING (id)) e`, 1054, "42S22", "Unknown column 'd.zz' in 'field list'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d NATURAL JOIN dx f WHERE d.nosuch = 1) e`, 1054, "42S22", "Unknown column 'd.nosuch' in 'where clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d UNION SELECT e.id FROM dw e ORDER BY nosuch) z`, 1054, "42S22", "Unknown column 'nosuch' in 'order clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id AS q FROM dw d UNION SELECT e.id FROM dw e ORDER BY id) z`, 1054, "42S22", "Unknown column 'id' in 'order clause'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d UNION SELECT e.id FROM dw e ORDER BY 2) z`, 1054, "42S22", "Unknown column '2' in 'order clause'", "", "", ""},
	{`WITH c AS (SELECT d.nosuch FROM dw d) SELECT y.* FROM c`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`WITH c AS (SELECT d.nosuch FROM dw d), k AS (SELECT y.* FROM dw e) SELECT * FROM c, k`, 1054, "42S22", "Unknown column 'd.nosuch' in 'field list'", "", "", ""},
	{`SELECT y.* FROM dw e UNION ALL SELECT d.nosuch FROM dw d`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT y.* FROM dw e UNION SELECT d.id FROM dw d WHERE d.nosuch=1`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT d.nosuch FROM (SELECT y.* FROM dw e) d`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT * FROM (SELECT y.* FROM dw e) b, (SELECT d.nosuch FROM dw d) a`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT a.nosuch FROM (SELECT id FROM dw) a, (SELECT y.* FROM dw e) b`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`WITH c AS (SELECT y.* FROM dw e) SELECT c.id FROM c`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`WITH c AS (SELECT y.* FROM dw e) SELECT d.nosuch FROM dw d, c`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`WITH c AS (SELECT y.* FROM dw e), k AS (SELECT * FROM c) SELECT k.id FROM k`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`WITH c AS (SELECT y.* FROM dw e) SELECT d.id FROM dw d WHERE d.id IN (SELECT id FROM c)`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`WITH c AS (SELECT d.nosuch FROM dw d), k AS (SELECT y.* FROM dw e) SELECT * FROM k, c`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`WITH c AS (SELECT d.nosuch FROM dw d) SELECT y.* FROM dw e`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT d.nosuch, y.* FROM dw d`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT y.* FROM dw d WHERE d.nosuch=1`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d UNION SELECT e.id FROM dw e ORDER BY id) z`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT y.* FROM (SELECT d.id FROM dw d JOIN dx f USING (id) JOIN dw g USING (id)) e`, 1051, "42S02", "Unknown table 'y'", "", "", ""},
	{`SELECT d.nosuch FROM dw d UNION ALL SELECT y.* FROM nosuchtab e`, 1146, "42S02", "Table 'p.nosuchtab' doesn't exist", "", "", ""},
	{`SELECT y.* FROM dw d UNION ALL SELECT * FROM nosuchtab`, 1146, "42S02", "Table 'p.nosuchtab' doesn't exist", "", "", ""},
	{`WITH c AS (SELECT y.* FROM dw e) SELECT d.id FROM dw d ORDER BY d.id`, 0, "", "", "id", "1;2", ""},
	{`WITH c AS (SELECT y.* FROM nosuchtab e) SELECT d.id FROM dw d ORDER BY d.id`, 0, "", "", "id", "1;2", ""},
	{`WITH c AS (SELECT y.* FROM dw e), k AS (SELECT * FROM c) SELECT d.id FROM dw d ORDER BY d.id`, 0, "", "", "id", "1;2", ""},
	{`WITH c AS (SELECT d.nosuch FROM dw d) SELECT e.* FROM dw e ORDER BY e.id`, 0, "", "", "id,v,w", "1|10|3;2|20|1", ""},
	{`SELECT d.id FROM dw d UNION ALL SELECT e.* FROM dw e ORDER BY 1`, 1222, "21000", "The used SELECT statements have a different number of columns", "", "", ""},
	{`SELECT d.* FROM (SELECT id, v FROM dw) d ORDER BY d.id`, 0, "", "", "id,v", "1|10;2|20", ""},
}

var starBlockEmptyTables = regexp.MustCompile(`\b(dw|dx)\b`)

// starBlockVariants gives each case over the populated tables and over
// the empty ones.
func starBlockVariants(sql string) [2]string {
	return [2]string{sql, starBlockEmptyTables.ReplaceAllString(sql, "${1}e")}
}

// starBlockEngineMessage is the engine's own wording of a pinned error
// (the protocol sends MySQL's, as the wire test checks); "" checks only
// that the statement fails.
func starBlockEngineMessage(errno uint16, msg string) string {
	switch errno {
	case 1051, 1054:
		return msg
	case 1052:
		return "ambiguous column name: id in field list"
	case 1146:
		return "table 'nosuchtab' not found"
	}
	return ""
}

func TestStarQualifierBlockOrder(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range starBlockOrderSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range starBlockOrderCases {
		for i, q := range starBlockVariants(tc.sql) {
			if tc.errno == 0 {
				want := tc.rows
				if i == 1 {
					want = tc.none
				}
				if got := rowsToStr(t, db, ctx, q); got != want {
					t.Errorf("%s = %q, want %q", q, got, want)
				}
				continue
			}
			rows, err := db.Query(ctx, q)
			if err == nil {
				_ = rows.Close()
				t.Errorf("%s: no error, want %d %s", q, tc.errno, tc.msg)
				continue
			}
			if want := starBlockEngineMessage(tc.errno, tc.msg); want != "" && err.Error() != want {
				t.Errorf("%s: %v, want %s", q, err, want)
			}
		}
	}
}

func TestStarQualifierBlockOrderOverProtocol(t *testing.T) {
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
	for _, q := range starBlockOrderSetup {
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
	checkErr := func(where, q string, err error, errno uint16, state, msg string) {
		t.Helper()
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != errno || string(me.SQLState[:]) != state || me.Message != msg {
			t.Errorf("%s %s: %v, want %d (%s) %s", where, q, err, errno, state, msg)
		}
	}
	for _, tc := range starBlockOrderCases {
		for i, q := range starBlockVariants(tc.sql) {
			if tc.errno != 0 {
				rows, err := db.QueryContext(ctx, q)
				if err == nil {
					_ = rows.Close()
				}
				checkErr("query", q, err, tc.errno, tc.state, tc.msg)
				stmt, err := db.PrepareContext(ctx, q)
				if err == nil {
					_ = stmt.Close()
				}
				checkErr("prepare", q, err, tc.errno, tc.state, tc.msg)
				continue
			}
			want := tc.rows
			if i == 1 {
				want = tc.none
			}
			rows, err := db.QueryContext(ctx, q)
			if err != nil {
				t.Errorf("query %s: %v", q, err)
				continue
			}
			if cols, got, err := collect(rows); err != nil || cols != tc.cols || got != want {
				t.Errorf("query %s = [%s] %q (%v), want [%s] %q", q, cols, got, err, tc.cols, want)
			}
			stmt, err := db.PrepareContext(ctx, q)
			if err != nil {
				t.Errorf("prepare %s: %v", q, err)
				continue
			}
			if rows, err = stmt.QueryContext(ctx); err != nil {
				t.Errorf("execute %s: %v", q, err)
			} else if cols, got, err := collect(rows); err != nil || cols != tc.cols || got != want {
				t.Errorf("execute %s = [%s] %q (%v), want [%s] %q", q, cols, got, err, tc.cols, want)
			}
			_ = stmt.Close()
		}
	}
}
