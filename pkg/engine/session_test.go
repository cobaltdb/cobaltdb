package engine

import (
	"context"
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
		{"SET FOREIGN_KEY_CHECKS = @unset", true},
	} {
		if err := exec(tc.set); err != nil {
			t.Fatalf("%s: %v", tc.set, err)
		}
		if got := sess.ForeignKeyChecks(); got != tc.want {
			t.Errorf("%s: checks = %v, want %v", tc.set, got, tc.want)
		}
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
