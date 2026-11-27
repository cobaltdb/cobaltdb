package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// Every statement error was sent as error 1 with SQLSTATE 42000. Drivers
// and ORMs classify errors by code (1062 is a unique violation, 1452/1451
// foreign key violations, 1213 with SQLSTATE 40001 means "retry the
// transaction"), so none of them could. Messages were also cut at the
// first "/", which turned "'a/b'" into "(internal error)".
func TestMySQLErrorCodes(t *testing.T) {
	edb, err := engine.Open(t.TempDir()+"/codes.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE p (id INTEGER PRIMARY KEY, email VARCHAR(255) UNIQUE, n INTEGER NOT NULL DEFAULT 0, CHECK (n >= 0))",
		"CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))",
		"INSERT INTO p (id, email) VALUES (1, 'a/b')",
		"INSERT INTO c VALUES (1, 1)",
		"CREATE TABLE sized (id INT PRIMARY KEY, code VARCHAR(3), small TINYINT, twice INT AS (small * 2))",
		"CREATE TABLE docs (id INT PRIMARY KEY, body JSON)",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	for _, c := range []struct {
		sql   string
		code  uint16
		state string
		text  string // part of the message
	}{
		{"INSERT INTO p (id, email) VALUES (1, 'x')", 1062, "23000", "Duplicate entry '1' for key 'p.PRIMARY'"},
		{"INSERT INTO p (id, email) VALUES (2, 'a/b')", 1062, "23000", "Duplicate entry 'a/b' for key 'p.email'"},
		{"INSERT INTO p (id, email, n) VALUES (3, 'n', NULL)", 1048, "23000", "cannot be null"},
		{"INSERT INTO p (id, email, n) VALUES (4, 'c', -1)", 3819, "HY000", "Check constraint 'p_chk_1' is violated."},
		{"INSERT INTO c VALUES (2, 99)", 1452, "23000", "Cannot add or update a child row: a foreign key constraint fails"},
		{"DELETE FROM p WHERE id = 1", 1451, "23000", "Cannot delete or update a parent row: a foreign key constraint fails"},
		{"ALTER TABLE p DROP PRIMARY KEY", 1553, "HY000", "needed in a foreign key"},
		{"SELECT * FROM nope", 1146, "42S02", "nope"},
		{"SELECT nope FROM p", 1054, "42S22", "nope"},
		{"INSERT INTO p (id, bogus) VALUES (5, 1)", 1054, "42S22", "bogus"},
		{"SELEC 1", 1064, "42000", "SELEC"},
		{"CREATE TABLE p (id INT)", 1050, "42S01", "exists"},
		{"DROP TABLE nope", 1051, "42S02", "Unknown table 'cobaltdb.nope'"},
		{"SELECT * FROM nope", 1146, "42S02", "doesn't exist"},
		// A division by zero fails in a data change (strict mode with
		// ERROR_FOR_DIVISION_BY_ZERO); in a query it is NULL.
		{"INSERT INTO p (id, email, n) VALUES (8, 'z', 1/0)", 1365, "22012", "Division by 0"},
		{"INSERT INTO p (id, n) VALUES (6, 'abc')", 1366, "HY000", "abc"},
		{"INSERT INTO p VALUES (7)", 1136, "21S01", "doesn't match value count"},
		{"INSERT INTO sized (id, code) VALUES (1, 'abcd')", 1406, "22001", "too long"},
		{"INSERT INTO sized (id, small) VALUES (2, 300)", 1264, "22003", "out of range"},
		{"UPDATE sized SET twice = 1", 3105, "HY000", "generated column"},
		{"INSERT INTO docs VALUES (1, '{bad')", 3140, "22032", "invalid JSON text"},
	} {
		_, err := db.ExecContext(ctx, c.sql)
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			t.Errorf("%s: %v, want MySQL error %d", c.sql, err, c.code)
			continue
		}
		if me.Number != c.code || string(me.SQLState[:]) != c.state || !strings.Contains(strings.ToLower(me.Message), strings.ToLower(c.text)) {
			t.Errorf("%s: error %d (%s) %q, want %d (%s) mentioning %q", c.sql, me.Number, string(me.SQLState[:]), me.Message, c.code, c.state, c.text)
		}
	}

	// A deadlock is 1213 with SQLSTATE 40001: the error ORMs retry. (A
	// concurrent write to a locked row waits for the lock, as in InnoDB.)
	if _, err := db.ExecContext(ctx, "INSERT INTO p (id, email) VALUES (100, 'd')"); err != nil {
		t.Fatal(err)
	}
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	for _, step := range []struct {
		c *sql.Conn
		s string
	}{{c1, "BEGIN"}, {c1, "UPDATE p SET n = n + 1 WHERE id = 1"}, {c2, "BEGIN"}, {c2, "UPDATE p SET n = n + 1 WHERE id = 100"}} {
		if _, err := step.c.ExecContext(ctx, step.s); err != nil {
			t.Fatal(step.s, err)
		}
	}
	waiting := make(chan error, 1)
	go func() {
		_, err := c1.ExecContext(ctx, "UPDATE p SET n = n + 1 WHERE id = 100")
		waiting <- err
	}()
	time.Sleep(200 * time.Millisecond) // c1 waits for c2's row lock
	_, err = c2.ExecContext(ctx, "UPDATE p SET n = n + 1 WHERE id = 1")
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1213 || string(me.SQLState[:]) != "40001" {
		t.Fatalf("closing a lock cycle: %v, want error 1213 (40001)", err)
	}
	if err := <-waiting; err != nil {
		t.Fatalf("the surviving transaction: %v", err)
	}
	if _, err := c1.ExecContext(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
}
