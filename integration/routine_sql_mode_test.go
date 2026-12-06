package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// MySQL runs a stored procedure's, function's or trigger's body under the
// sql_mode in effect when it was created, and evaluates CALL arguments
// under the caller's (https://dev.mysql.com/doc/refman/8.4/en/create-procedure.html:
// "MySQL stores the sql_mode system variable setting in effect when a
// routine is created or altered, and always executes the routine with this
// setting in force, regardless of the current server SQL mode when the
// routine begins executing"; the same for triggers,
// https://dev.mysql.com/doc/refman/8.4/en/create-trigger.html). So a body
// created under sql_mode='' groups loosely from a strict caller, and one
// created under the default mode refuses an invalid grouping (1055) from a
// relaxed caller; the caller's mode comes back after every CALL, also
// after a nested one or an error. #9 enforced ONLY_FULL_GROUP_BY under the
// caller's mode, so relaxed-created bodies failed (audit #221). The wanted
// results are MySQL 8.4.13's and 8.0.46's (identical), and they must
// survive a reopen of the database file.
//
// Definitions created without a session (the embedded API) store no mode:
// they keep the grouping behavior they had before #9 (no check) and report
// the default mode, as every definition did before.

const routineModeDefault = catalog.DefaultSQLMode

const routineModeGroupErr = "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"

var routineModeSetup = []string{
	`CREATE TABLE g (id INT PRIMARY KEY, label VARCHAR(20), n INT)`,
	`INSERT INTO g VALUES (1,'one',10),(2,'two',20),(3,'one',30)`,
	`CREATE TABLE src (id INT PRIMARY KEY)`,
	`CREATE TABLE src2 (id INT PRIMARY KEY)`,
	`CREATE TABLE src4 (id INT PRIMARY KEY)`,
	`CREATE TABLE log (id INT PRIMARY KEY, v INT)`,
}

// routineModeLegacy is created through the embedded API: no session, so no
// stored mode.
var routineModeLegacy = []string{
	`CREATE PROCEDURE legacy_p() SELECT label, n FROM g GROUP BY label ORDER BY label`,
	`CREATE FUNCTION legacy_f() RETURNS INT READS SQL DATA BEGIN DECLARE r INT; SELECT n INTO r FROM g GROUP BY label ORDER BY label LIMIT 1; RETURN r; END`,
	`CREATE TRIGGER legacy_t AFTER INSERT ON src4 FOR EACH ROW INSERT INTO log SELECT NEW.id, n FROM g GROUP BY label ORDER BY label LIMIT 1`,
}

var routineModeCreate = []string{
	`SET SESSION sql_mode = ''`,
	`CREATE PROCEDURE loose_p() SELECT label, n FROM g GROUP BY label ORDER BY label`,
	`CREATE PROCEDURE mode_p() SELECT @@SESSION.sql_mode AS m`,
	`CREATE PROCEDURE outer_p() BEGIN CALL strict_p(); END`,
	`CREATE PROCEDURE fail_p() BEGIN SELECT @@SESSION.sql_mode AS m; SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom'; END`,
	`CREATE PROCEDURE arg_p(x INT) SELECT x`,
	`CREATE PROCEDURE lenient_p(i INT) INSERT INTO log VALUES (i, 'abc')`,
	`CREATE PROCEDURE nest_mode_set_p() BEGIN CALL strict_mode_set_p(); SELECT @inner_mode AS i, @@SESSION.sql_mode AS m; END`,
	`CREATE PROCEDURE loose_set_p() SELECT n INTO @loose_n FROM g GROUP BY label ORDER BY label LIMIT 1`,
	`CREATE FUNCTION loose_f() RETURNS INT READS SQL DATA BEGIN DECLARE r INT; SELECT n INTO r FROM g GROUP BY label ORDER BY label LIMIT 1; RETURN r; END`,
	`CREATE TRIGGER loose_t AFTER INSERT ON src FOR EACH ROW INSERT INTO log SELECT NEW.id, n FROM g GROUP BY label ORDER BY label LIMIT 1`,
	`SET SESSION sql_mode = DEFAULT`,
	`CREATE PROCEDURE strict_p() SELECT label, n FROM g GROUP BY label ORDER BY label`,
	`CREATE PROCEDURE strict_mode_p() SELECT @@SESSION.sql_mode AS m`,
	`CREATE PROCEDURE strict_mode_set_p() SET @inner_mode = @@SESSION.sql_mode`,
	`CREATE PROCEDURE strict_nest_ok_p() BEGIN CALL loose_set_p(); SELECT @loose_n AS v, @@SESSION.sql_mode AS m; END`,
	`CREATE PROCEDURE strict_outer_p() BEGIN CALL loose_p(); SELECT label, n FROM g GROUP BY label ORDER BY label; END`,
	`CREATE FUNCTION strict_f() RETURNS INT READS SQL DATA BEGIN DECLARE r INT; SELECT n INTO r FROM g GROUP BY label ORDER BY label LIMIT 1; RETURN r; END`,
	`CREATE TRIGGER strict_t AFTER INSERT ON src2 FOR EACH ROW INSERT INTO log SELECT NEW.id, n FROM g GROUP BY label ORDER BY label LIMIT 1`,
}

type routineModeServer struct {
	edb *engine.DB
	srv *protocol.MySQLServer
	db  *sql.DB
}

func openRoutineModeServer(t *testing.T, path string) *routineModeServer {
	t.Helper()
	edb, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		_ = edb.Close()
		t.Fatal(err)
	}
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/p?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1) // one session: SET sql_mode applies to what follows
	return &routineModeServer{edb: edb, srv: srv, db: db}
}

func (s *routineModeServer) close(t *testing.T) {
	t.Helper()
	_ = s.db.Close()
	_ = s.srv.Close()
	if err := s.edb.Close(); err != nil {
		t.Fatal(err)
	}
}

// routineModeResults reads every result set of a statement as "a|b" rows
// joined by ";", result sets joined by " || "; an error after some result
// sets is appended as " !! <code message>".
func routineModeResults(ctx context.Context, db *sql.DB, q string) string {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return "!! " + routineModeErr(err)
	}
	defer func() { _ = rows.Close() }()
	var sets []string
	for {
		cols, err := rows.Columns()
		if err != nil {
			return strings.Join(sets, " || ") + " !! " + routineModeErr(err)
		}
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return strings.Join(sets, " || ") + " !! " + routineModeErr(err)
			}
			parts := make([]string, len(cols))
			for i, v := range vals {
				parts[i] = "NULL"
				if v.Valid {
					parts[i] = v.String
				}
			}
			out = append(out, strings.Join(parts, "|"))
		}
		if len(cols) > 0 {
			sets = append(sets, strings.Join(out, ";"))
		}
		if err := rows.Err(); err != nil {
			return strings.Join(sets, " || ") + " !! " + routineModeErr(err)
		}
		if !rows.NextResultSet() {
			if err := rows.Err(); err != nil {
				return strings.Join(sets, " || ") + " !! " + routineModeErr(err)
			}
			break
		}
	}
	return strings.Join(sets, " || ")
}

func routineModeErr(err error) string {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return "error " + err.Error()
	}
	s := fmt.Sprintf("%d %s", me.Number, me.Message)
	if me.Number == 1055 && string(me.SQLState[:]) != "42000" {
		s += " (SQLSTATE " + string(me.SQLState[:]) + ")"
	}
	return s
}

// routineModeChecks runs the calls of one round; base offsets the ids the
// round writes so a second round (after reopen) writes new rows.
func routineModeChecks(t *testing.T, ctx context.Context, db *sql.DB, round string, base int) {
	t.Helper()
	id := func(n int) string { return fmt.Sprint(base + n) }
	steps := []struct{ sql, want string }{
		// A strict caller.
		{`SET SESSION sql_mode = DEFAULT`, ""},
		{`CALL loose_p()`, "one|10;two|20"},
		{`CALL mode_p()`, ""},
		{`SELECT @@SESSION.sql_mode`, routineModeDefault},
		{`CALL strict_p()`, "!! " + routineModeGroupErr},
		{`CALL outer_p()`, "!! " + routineModeGroupErr},
		{`SELECT @@SESSION.sql_mode`, routineModeDefault},
		{`CALL fail_p()`, "* !! 1644 boom"},
		{`SELECT @@SESSION.sql_mode`, routineModeDefault},
		// A nested CALL runs under its own creation mode and gives the
		// outer procedure's back.
		{`SET @inner_mode = NULL, @loose_n = NULL`, ""},
		{`CALL nest_mode_set_p()`, routineModeDefault + "|"},
		{`SELECT @@SESSION.sql_mode`, routineModeDefault},
		{`CALL strict_nest_ok_p()`, "10|" + routineModeDefault},
		// MySQL sends loose_p's rows before the error; CobaltDB sends
		// neither a nested CALL's result sets nor those before an error
		// (a wire difference outside sql_mode, tracked separately).
		{`CALL strict_outer_p()`, "* !! " + routineModeGroupErr},
		{`SELECT @@SESSION.sql_mode`, routineModeDefault},
		// CALL arguments are evaluated under the caller's mode.
		{`CALL arg_p((SELECT n FROM g GROUP BY label ORDER BY label LIMIT 1))`, "!! 1055 "},
		{`SELECT loose_f()`, "10"},
		{`INSERT INTO log VALUES (` + id(100) + `, loose_f())`, ""},
		{`SELECT strict_f()`, "!! 1055 "},
		{`INSERT INTO src VALUES (` + id(1) + `)`, ""},
		{`INSERT INTO src2 VALUES (` + id(2) + `)`, "!! 1055 "},
		// The procedure's whole mode applies: '' stores 'abc' as 0.
		{`CALL lenient_p(` + id(200) + `)`, ""},
		// Definitions without a stored mode group as before #9.
		{`CALL legacy_p()`, "one|10;two|20"},
		{`SELECT legacy_f()`, "10"},
		{`INSERT INTO log VALUES (` + id(110) + `, legacy_f())`, ""},
		{`INSERT INTO src4 VALUES (` + id(5) + `)`, ""},
		// A relaxed caller.
		{`SET SESSION sql_mode = ''`, ""},
		{`CALL strict_p()`, "!! " + routineModeGroupErr},
		{`CALL loose_p()`, "one|10;two|20"},
		{`CALL mode_p()`, ""},
		{`SELECT @@SESSION.sql_mode`, ""},
		{`SET @inner_mode = NULL, @loose_n = NULL`, ""},
		{`CALL nest_mode_set_p()`, routineModeDefault + "|"},
		{`CALL strict_nest_ok_p()`, "10|" + routineModeDefault},
		{`CALL strict_mode_p()`, routineModeDefault},
		{`SELECT @@SESSION.sql_mode`, ""},
		{`CALL arg_p((SELECT n FROM g GROUP BY label ORDER BY label LIMIT 1))`, "10"},
		{`SELECT strict_f()`, "!! 1055 "},
		{`INSERT INTO log VALUES (` + id(101) + `, strict_f())`, "!! 1055 "},
		{`INSERT INTO src2 VALUES (` + id(3) + `)`, "!! 1055 "},
		{`INSERT INTO src VALUES (` + id(4) + `)`, ""},
		{`CALL legacy_p()`, "one|10;two|20"},
		{`SET SESSION sql_mode = DEFAULT`, ""},
		{`SELECT id - ` + fmt.Sprint(base) + `, v FROM log WHERE id >= ` + fmt.Sprint(base) + ` AND id < ` + fmt.Sprint(base+1000) + ` ORDER BY id`,
			"1|10;4|10;5|10;100|10;110|10;200|0"},
	}
	for _, s := range steps {
		got := routineModeResults(ctx, db, s.sql)
		ok := got == s.want
		switch {
		case strings.HasPrefix(s.want, "* "):
			ok = strings.HasSuffix(got, strings.TrimPrefix(s.want, "* "))
		case strings.HasSuffix(s.want, " ") && strings.HasPrefix(s.want, "!! "):
			// The code alone (the message names the expression).
			ok = strings.HasPrefix(got, s.want) && !strings.Contains(got, "SQLSTATE")
		}
		if !ok {
			t.Errorf("%s: %s = %q, want %q", round, s.sql, got, s.want)
		}
	}
}

func routineModeMetadata(t *testing.T, ctx context.Context, db *sql.DB, round string) {
	t.Helper()
	d := routineModeDefault
	for _, s := range []struct{ sql, want string }{
		{`SELECT ROUTINE_NAME, SQL_MODE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = 'p' ORDER BY ROUTINE_NAME`,
			"arg_p|;fail_p|;legacy_f|" + d + ";legacy_p|" + d + ";lenient_p|;loose_f|;loose_p|;loose_set_p|;mode_p|;nest_mode_set_p|;outer_p|;strict_f|" + d +
				";strict_mode_p|" + d + ";strict_mode_set_p|" + d + ";strict_nest_ok_p|" + d + ";strict_outer_p|" + d + ";strict_p|" + d},
		{`SELECT TRIGGER_NAME, SQL_MODE FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = 'p' ORDER BY TRIGGER_NAME`,
			"legacy_t|" + d + ";loose_t|;strict_t|" + d},
		{`SELECT ROUTINE_NAME, SQL_MODE FROM information_schema.ROUTINES WHERE SQL_MODE = '' ORDER BY ROUTINE_NAME`,
			"arg_p|;fail_p|;lenient_p|;loose_f|;loose_p|;loose_set_p|;mode_p|;nest_mode_set_p|;outer_p|"},
	} {
		if got := routineModeResults(ctx, db, s.sql); got != s.want {
			t.Errorf("%s: %s = %q, want %q", round, s.sql, got, s.want)
		}
	}
	for _, s := range []struct{ sql, mode string }{
		{`SHOW CREATE PROCEDURE loose_p`, ""},
		{`SHOW CREATE PROCEDURE strict_p`, d},
		{`SHOW CREATE PROCEDURE legacy_p`, d},
		{`SHOW CREATE FUNCTION loose_f`, ""},
		{`SHOW CREATE FUNCTION strict_f`, d},
		{`SHOW CREATE TRIGGER loose_t`, ""},
		{`SHOW CREATE TRIGGER strict_t`, d},
		{`SHOW CREATE TRIGGER legacy_t`, d},
	} {
		got := routineModeResults(ctx, db, s.sql)
		parts := strings.Split(got, "|")
		if len(parts) < 3 || parts[1] != s.mode {
			t.Errorf("%s: %s sql_mode = %q, want %q", round, s.sql, got, s.mode)
		}
	}
}

// routineModePrepared runs the functions through COM_STMT_PREPARE/EXECUTE:
// their bodies group under their creation modes on the binary path too.
func routineModePrepared(t *testing.T, ctx context.Context, db *sql.DB, round string) {
	t.Helper()
	for _, caller := range []string{"DEFAULT", "''"} {
		if _, err := db.ExecContext(ctx, "SET SESSION sql_mode = "+caller); err != nil {
			t.Fatal(err)
		}
		for _, s := range []struct{ fn, want string }{
			{"loose_f", "11"}, {"legacy_f", "11"}, {"strict_f", "1055"},
		} {
			// COM_STMT_PREPARE learns the columns by running the SELECT
			// with LIMIT 0, which calls the function, so strict_f's 1055
			// comes at prepare (MySQL's at execute).
			var v sql.NullString
			stmt, err := db.PrepareContext(ctx, "SELECT "+s.fn+"() + ?")
			if err == nil {
				err = stmt.QueryRowContext(ctx, 1).Scan(&v)
				_ = stmt.Close()
			}
			got := v.String
			if err != nil {
				got = routineModeErr(err)
				if len(got) > 4 {
					got = got[:4]
				}
			}
			if got != s.want {
				t.Errorf("%s: caller %s: prepared SELECT %s() + ? = %q (%v), want %q", round, caller, s.fn, got, err, s.want)
			}
		}
	}
	if _, err := db.ExecContext(ctx, "SET SESSION sql_mode = DEFAULT"); err != nil {
		t.Fatal(err)
	}
}

// routineModeKeptByDDL checks that a trigger moved by RENAME TABLE and a
// routine whose DROP is rolled back (the embedded API's transactional DDL)
// keep their modes.
func routineModeKeptByDDL(t *testing.T, ctx context.Context, s *routineModeServer) {
	t.Helper()
	for _, q := range []string{`RENAME TABLE src TO src_r`, `RENAME TABLE src_r TO src`} {
		if _, err := s.db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	tx, err := s.edb.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DROP PROCEDURE loose_p`, `DROP FUNCTION strict_f`, `DROP TRIGGER loose_t`} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestRoutineSQLModeAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "routine_mode.db")
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	s := openRoutineModeServer(t, path)
	for _, q := range routineModeSetup {
		if _, err := s.edb.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range routineModeLegacy {
		if _, err := s.edb.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range routineModeCreate {
		if _, err := s.db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	routineModeChecks(t, ctx, s.db, "before reopen", 0)
	routineModeMetadata(t, ctx, s.db, "before reopen")
	routineModePrepared(t, ctx, s.db, "before reopen")
	routineModeKeptByDDL(t, ctx, s)
	routineModeMetadata(t, ctx, s.db, "after RENAME and rolled-back DROP")
	s.close(t)

	s = openRoutineModeServer(t, path)
	defer s.close(t)
	routineModeChecks(t, ctx, s.db, "after reopen", 1000)
	routineModeMetadata(t, ctx, s.db, "after reopen")
	routineModePrepared(t, ctx, s.db, "after reopen")
}
