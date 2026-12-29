package engine

import (
	"context"
	"strings"
	"testing"
)

func TestSessionForeignKeyChecks(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	ctx := WithSession(context.Background(), sess)
	exec := func(s string) error {
		_, err := db.Exec(ctx, s)
		return err
	}
	for _, s := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id))",
	} {
		if err := exec(s); err != nil {
			t.Fatal(err)
		}
	}
	if err := exec("INSERT INTO c VALUES (1, 9)"); err == nil {
		t.Fatal("dangling child accepted with checks on")
	}
	if err := exec("SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0"); err != nil {
		t.Fatal(err)
	}
	if sess.ForeignKeyChecks() {
		t.Fatal("FOREIGN_KEY_CHECKS=0 did not turn checks off")
	}
	if err := exec("INSERT INTO c VALUES (1, 9)"); err != nil {
		t.Fatalf("insert with checks off: %v", err)
	}
	// Another context (another connection) is not affected.
	if _, err := db.Exec(context.Background(), "INSERT INTO c VALUES (2, 9)"); err == nil {
		t.Fatal("checks were off outside the session")
	}
	if err := exec("SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS"); err != nil {
		t.Fatal(err)
	}
	if !sess.ForeignKeyChecks() {
		t.Fatal("restoring @OLD_FOREIGN_KEY_CHECKS did not turn checks back on")
	}
	if err := exec("INSERT INTO c VALUES (3, 9)"); err == nil {
		t.Fatal("dangling child accepted after checks were restored")
	}
	for _, tc := range []struct {
		set  string
		want bool
	}{
		{"SET SESSION FOREIGN_KEY_CHECKS = OFF", false},
		{"SET @@session.foreign_key_checks = 1", true},
		{"SET foreign_key_checks = 0", false},
		{"SET FOREIGN_KEY_CHECKS = ON", true},
	} {
		if err := exec(tc.set); err != nil {
			t.Fatalf("%s: %v", tc.set, err)
		}
		if got := sess.ForeignKeyChecks(); got != tc.want {
			t.Errorf("%s: checks = %v, want %v", tc.set, got, tc.want)
		}
	}
	// NULL, an unset variable's value, is refused (1231), as in MySQL.
	if err := exec("SET FOREIGN_KEY_CHECKS = @unset"); err == nil || !strings.Contains(err.Error(), "can't be set to the value of 'NULL'") {
		t.Errorf("SET FOREIGN_KEY_CHECKS = @unset: %v", err)
	}
}

// TestSessionUserVariablesInStatements: SET @v stored the value but every
// other statement saw @v as NULL. Statements that reference a variable are
// parsed per session, so the plan cache must not leak one session's value
// into another's.
func TestSessionUserVariablesInStatements(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatal(err)
	}
	a := WithSession(ctx, NewSession())
	b := WithSession(ctx, NewSession())
	for ctx, set := range map[context.Context]string{a: "SET @lim = 1", b: "SET @lim = 2"} {
		if _, err := db.Exec(ctx, set); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(a, "INSERT INTO t VALUES (@lim, @lim * 10)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(b, "INSERT INTO t VALUES (@lim, @lim * 10)"); err != nil {
		t.Fatal(err)
	}
	count := func(ctx context.Context) (n int64) {
		t.Helper()
		if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE id <= @lim AND v > ?", 0).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if got := count(a); got != 1 {
		t.Errorf("session a: %d rows, want 1", got)
	}
	if got := count(b); got != 2 {
		t.Errorf("session b: %d rows, want 2", got)
	}
	// Without a session an unset variable is NULL, as before.
	if got := count(ctx); got != 0 {
		t.Errorf("no session: %d rows, want 0", got)
	}
}

// TestSetEvaluatesExpressions: SET kept the value as text with the quotes
// of string literals removed, so SET @v = (SELECT ...), CONCAT(...) or a
// string with a comma stored garbage, and a procedure's SET out = 'abc'
// treated abc as a column name.
func TestSetEvaluatesExpressions(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, name TEXT)",
		"INSERT INTO t VALUES (1, 'a'), (7, 'b')",
		"SET @m = (SELECT MAX(id) FROM t), @s = 'x, y'",
		"SET @c = CONCAT(@s, '-', @m + 1)",
		"SET @n = (SELECT name FROM t WHERE id = @m)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	var m int64
	var str, c, n string
	if err := db.QueryRow(ctx, "SELECT @m, @s, @c, @n").Scan(&m, &str, &c, &n); err != nil {
		t.Fatal(err)
	}
	if m != 7 || str != "x, y" || c != "x, y-8" || n != "b" {
		t.Errorf("got @m=%d @s=%q @c=%q @n=%q, want 7, \"x, y\", \"x, y-8\", \"b\"", m, str, c, n)
	}
	if _, err := db.Exec(ctx, "SET @bad = (SELECT nosuch FROM t)"); err == nil {
		t.Error("SET with an invalid expression succeeded")
	}

	if _, err := db.Exec(ctx, `CREATE PROCEDURE greet(OUT msg TEXT)
		BEGIN
			SET msg = 'hello world';
		END`); err != nil {
		t.Fatal(err)
	}
	// In a session an OUT parameter is read through the user variable
	// given for it, as in MySQL (CALL returns no result set for it).
	if _, err := db.Exec(ctx, "CALL greet(@greeting)"); err != nil {
		t.Fatal(err)
	}
	var msg string
	if err := db.QueryRow(ctx, "SELECT @greeting").Scan(&msg); err != nil || msg != "hello world" {
		t.Errorf("OUT msg = %q, %v; want \"hello world\"", msg, err)
	}
}

// FOUND_ROWS() is 0 before any SELECT and, with SQL_CALC_FOUND_ROWS, counts
// past LIMIT and OFFSET, including LIMIT placeholders.
func TestSessionFoundRows(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	foundRows := func() int64 {
		t.Helper()
		var n int64
		if err := db.QueryRow(ctx, "SELECT FOUND_ROWS()").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := foundRows(); n != 0 {
		t.Errorf("FOUND_ROWS() before any SELECT = %d, want 0", n)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (1), (2), (3), (4), (5)"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, "SELECT SQL_CALC_FOUND_ROWS id FROM t WHERE id > ? ORDER BY id LIMIT ? OFFSET ?", 1, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if n := foundRows(); n != 4 {
		t.Errorf("FOUND_ROWS() = %d, want 4", n)
	}
}
