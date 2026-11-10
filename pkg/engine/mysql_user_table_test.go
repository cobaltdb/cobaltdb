package engine

import (
	"context"
	"testing"
)

// Installers (OpenEMR) check whether their account exists with a query of
// mysql.user before CREATE USER; the table did not exist ("Table
// 'cobaltdb.user' doesn't exist") and the install stopped.
func TestMySQLUserTableListsAccounts(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	count := func(q string, args ...interface{}) int {
		t.Helper()
		rows, err := db.Query(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			n++
		}
		return n
	}
	if n := count("SELECT user FROM mysql.user WHERE user = 'app' AND host = '%'"); n != 0 {
		t.Fatalf("no lister: %d rows", n)
	}
	db.SetAccountLister(func() []string { return []string{"root", "app"} })
	if n := count("SELECT user FROM mysql.user WHERE user = ? AND host = ?", "app", "%"); n != 1 {
		t.Fatalf("app: %d rows", n)
	}
	if n := count("SELECT User, Host FROM mysql.user WHERE User = 'nobody'"); n != 0 {
		t.Fatalf("nobody: %d rows", n)
	}
	rows, err := db.Query(ctx, "SELECT user FROM mysql.user ORDER BY user")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		got = append(got, s)
	}
	if len(got) != 2 || got[0] != "app" || got[1] != "root" {
		t.Fatalf("users = %v", got)
	}
	// A user table of the database itself is unaffected.
	if _, err := db.Exec(ctx, "CREATE TABLE user (id INT)"); err != nil {
		t.Fatal(err)
	}
	if n := count("SELECT * FROM user"); n != 0 {
		t.Fatalf("own user table: %d rows", n)
	}
}
