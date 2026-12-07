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

// SQL-level PREPARE binds a SELECT's names (#61): MySQL 8.4.13 and 8.0.46
// refuse an unknown column (1054) and a name two sources share (1052:
// a USING join's merged name next to an ON join, window partitions, a
// window in a nested query) at PREPARE, with empty tables too, as
// COM_STMT_PREPARE does. CobaltDB checked only that the tables exist, so
// the statement was stored and failed at each EXECUTE. A PREPARE that
// fails leaves no statement of that name, also when one existed
// (https://dev.mysql.com/doc/refman/8.4/en/prepare.html: "if the new
// statement contains an error and cannot be prepared, an error is
// returned and no statement with the given name exists"); EXECUTE is then
// 1243. A missing table is still 1146 first.

var sqlPrepareBindingSetup = []string{
	`CREATE TABLE nwa (id INT, v INT)`,
	`CREATE TABLE nwb (id INT, x INT)`,
	`CREATE TABLE nwc (id INT, z INT)`,
	`CREATE TABLE nwe (id INT, v INT)`,
	`CREATE TABLE ut_e1 (id INT PRIMARY KEY)`,
	`INSERT INTO nwa VALUES (1,10),(2,20),(2,5)`,
	`INSERT INTO nwb VALUES (1,100),(2,200)`,
	`INSERT INTO nwc VALUES (1,7),(2,8)`,
}

// sqlPrepareBindingErrors are PREPAREs both pins refuse, with MySQL's
// number, SQLSTATE and message.
var sqlPrepareBindingErrors = []struct {
	stmt  string
	errno uint16
	state string
	msg   string
}{
	{`SELECT id FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id`, 1052, "23000", "Column 'id' in field list is ambiguous"},
	{`SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id`, 1052, "23000", "Column 'id' in window partition by is ambiguous"},
	{`SELECT (SELECT SUM(v) OVER (PARTITION BY id) FROM nwa JOIN nwb USING (id) JOIN nwc ON nwc.id = nwa.id LIMIT 1) AS s FROM ut_e1 o`, 1052, "23000", "Column 'id' in window partition by is ambiguous"},
	{`SELECT nosuch FROM nwa`, 1054, "42S22", "Unknown column 'nosuch' in 'field list'"},
	{`SELECT nosuch FROM nwe`, 1054, "42S22", "Unknown column 'nosuch' in 'field list'"},
	{`SELECT id FROM nwa WHERE nosuch = 1`, 1054, "42S22", "Unknown column 'nosuch' in 'where clause'"},
	{`SELECT nwa.nosuch FROM nwa`, 1054, "42S22", "Unknown column 'nwa.nosuch' in 'field list'"},
	{`SELECT id FROM nwa ORDER BY nosuch`, 1054, "42S22", "Unknown column 'nosuch' in 'order clause'"},
	{`SELECT id FROM nwa GROUP BY nosuch`, 1054, "42S22", "Unknown column 'nosuch' in 'group statement'"},
	{`SELECT id, nosuch FROM nwa WHERE id = ?`, 1054, "42S22", "Unknown column 'nosuch' in 'field list'"},
	{`SELECT id FROM nwa a JOIN nwb b ON a.id = b.id`, 1052, "23000", "Column 'id' in field list is ambiguous"},
	{`SELECT nosuch FROM nosuchtable`, 1146, "42S02", "Table 'p.nosuchtable' doesn't exist"},
}

func TestSQLPrepareBindsNames(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, q := range sqlPrepareBindingSetup {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range sqlPrepareBindingErrors {
		if tc.errno == 1146 {
			continue // PREPARE checks tables itself; the wire test checks MySQL's text
		}
		// The engine keeps its own wording (the protocol sends MySQL's, as
		// the wire test checks): PREPARE fails as the SELECT itself does.
		args := make([]interface{}, strings.Count(tc.stmt, "?"))
		rows, qerr := db.Query(ctx, tc.stmt, args...)
		if qerr == nil {
			_ = rows.Close()
			t.Fatalf("%s: runs without error", tc.stmt)
		}
		_, err := db.Exec(ctx, "PREPARE s FROM '"+tc.stmt+"'")
		if err == nil || err.Error() != qerr.Error() {
			t.Errorf("PREPARE %s: %v, want %v", tc.stmt, err, qerr)
		}
		if _, err := db.Exec(ctx, "EXECUTE s"); err == nil || !strings.Contains(err.Error(), "Unknown prepared statement handler (s)") {
			t.Errorf("EXECUTE after PREPARE %s: %v, want unknown handler", tc.stmt, err)
		}
	}
}

func TestSQLPrepareBindsNamesOverProtocol(t *testing.T) {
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
	sdb, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/p?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer sdb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := sdb.Conn(ctx) // one session: prepared statements and temporary tables are its own
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(q string) error {
		_, err := conn.ExecContext(ctx, q)
		return err
	}
	for _, q := range sqlPrepareBindingSetup {
		if err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	wantErr := func(q string, err error, errno uint16, state, msg string) {
		t.Helper()
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != errno || string(me.SQLState[:]) != state || me.Message != msg {
			t.Errorf("%s: %v, want %d (%s) %s", q, err, errno, state, msg)
		}
	}
	rowsOf := func(q string) (string, error) {
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			return "", err
		}
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			return "", err
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "", err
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
		return strings.Join(out, ";"), rows.Err()
	}
	// A failed PREPARE leaves no statement, also replacing an existing one.
	if err := exec(`PREPARE s FROM 'SELECT id FROM nwa ORDER BY id LIMIT 1'`); err != nil {
		t.Fatal(err)
	}
	if got, err := rowsOf(`EXECUTE s`); err != nil || got != "1" {
		t.Fatalf("EXECUTE s = %q (%v), want 1", got, err)
	}
	for _, tc := range sqlPrepareBindingErrors {
		q := "PREPARE s FROM '" + tc.stmt + "'"
		wantErr(q, exec(q), tc.errno, tc.state, tc.msg)
		_, err := rowsOf(`EXECUTE s`)
		wantErr("EXECUTE s after "+q, err, 1243, "HY000", "Unknown prepared statement handler (s) given to EXECUTE")
		// The same text over COM_STMT_PREPARE fails alike.
		st, err := conn.PrepareContext(ctx, tc.stmt)
		if err == nil {
			_ = st.Close()
		}
		wantErr("COM_STMT_PREPARE "+tc.stmt, err, tc.errno, tc.state, tc.msg)
	}
	// Valid statements prepare, execute and deallocate: placeholders, a
	// session variable's text, windows, empty tables, derived tables and
	// a session temporary table.
	for _, tc := range []struct{ steps, query, want string }{
		{`PREPARE c1 FROM 'SELECT id, v FROM nwa WHERE id = ? ORDER BY v'; SET @a = 2`, `EXECUTE c1 USING @a`, "2|5;2|20"},
		{`SET @q = 'SELECT id, x FROM nwa JOIN nwb USING (id) ORDER BY v'; PREPARE c2 FROM @q`, `EXECUTE c2`, "2|200;1|100;2|200"},
		{`CREATE TEMPORARY TABLE tt (id INT, k INT); INSERT INTO tt VALUES (1, 9); PREPARE c3 FROM 'SELECT id, k FROM tt'`, `EXECUTE c3`, "1|9"},
		{`PREPARE c4 FROM 'SELECT id, SUM(v) OVER (PARTITION BY id) AS s FROM nwa ORDER BY id, v'`, `EXECUTE c4`, "1|10;2|25;2|25"},
		{`PREPARE c5 FROM 'SELECT id, v FROM nwe'`, `EXECUTE c5`, ""},
		{`PREPARE c6 FROM 'SELECT d.id FROM (SELECT id FROM nwa) d ORDER BY d.id'`, `EXECUTE c6`, "1;2;2"},
		{`PREPARE c7 FROM 'SELECT a.id, b.x FROM nwa a JOIN nwb b ON a.id = b.id WHERE a.v > 5 ORDER BY a.v'`, `EXECUTE c7`, "1|100;2|200"},
	} {
		for s := range strings.SplitSeq(tc.steps, "; ") {
			if err := exec(s); err != nil {
				t.Fatalf("%s: %v", s, err)
			}
		}
		if got, err := rowsOf(tc.query); err != nil || got != tc.want {
			t.Errorf("%s after %s = %q (%v), want %q", tc.query, tc.steps, got, err, tc.want)
		}
		name := strings.Fields(tc.query)[1]
		if err := exec("DEALLOCATE PREPARE " + name); err != nil {
			t.Errorf("DEALLOCATE PREPARE %s: %v", name, err)
		}
	}
	// A temporary table dropped after PREPARE: EXECUTE reads the base
	// name, which does not exist (1146), as in MySQL.
	for _, s := range []string{`PREPARE c8 FROM 'SELECT k FROM tt'`, `DROP TEMPORARY TABLE tt`} {
		if err := exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	_, err = rowsOf(`EXECUTE c8`)
	wantErr("EXECUTE c8", err, 1146, "42S02", "Table 'p.tt' doesn't exist")
}
