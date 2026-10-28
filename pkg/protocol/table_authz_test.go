package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
)

// MySQL authorization checked only the statement's first keyword against a
// global grant: table-scoped grants never worked, a global grant reached
// every table, and a user with CREATE and DROP could drop another user's RLS
// policy and add USING (1 = 1), bypassing row-level security (S5).
// Authorization is now per table, and security/server-state statements are
// admin-only.
func TestTableScopedMySQLAuthorization(t *testing.T) {
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	for _, u := range []struct {
		name  string
		admin bool
	}{{"admin", true}, {"tblreader", false}, {"creator", false}} {
		if err := a.CreateUser(u.name, "Str0ng-Pass-word!", u.admin); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.GrantPermission("tblreader", "", "pub", []string{"SELECT"}); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("creator", "", "", []string{"SELECT", "CREATE", "DROP", "ALTER"}); err != nil {
		t.Fatal(err)
	}
	srv := NewMySQLServer(nil, "test")
	srv.SetAuthenticator(a)
	client := func(user string) *MySQLClient { return &MySQLClient{server: srv, username: user} }

	cases := []struct {
		user, sql string
		allowed   bool
	}{
		{"tblreader", "SELECT * FROM pub", true},
		{"tblreader", "SELECT * FROM secret", false},
		{"tblreader", "SELECT * FROM pub WHERE id IN (SELECT id FROM secret)", false},
		{"tblreader", "SELECT * FROM pub JOIN secret ON pub.id = secret.id", false},
		{"tblreader", "WITH c AS (SELECT * FROM pub) SELECT * FROM c", true},
		{"tblreader", "SELECT 1", true},
		{"tblreader", "INSERT INTO pub VALUES (1)", false},
		{"tblreader", "EXPLAIN SELECT * FROM secret", false},
		{"creator", "DROP POLICY own ON secret", false},
		{"creator", "CREATE POLICY mine ON secret USING (1 = 1)", false},
		{"creator", "CREATE FOREIGN TABLE hn (h TEXT) WRAPPER 'csv' OPTIONS (file '/etc/passwd')", false},
		{"creator", "CREATE TABLE t2 (id INT)", true},
		{"creator", "INSERT INTO pub VALUES (1)", false},
		{"admin", "DROP POLICY own ON secret", true},
	}
	for _, tc := range cases {
		err := client(tc.user).authorizeStatement(tc.sql)
		if (err == nil) != tc.allowed {
			t.Errorf("%s> %s: err = %v, want allowed=%v", tc.user, tc.sql, err, tc.allowed)
		}
	}
}

// TestUpsertAndReturningSubqueriesNeedReadAccess: tables read by the
// assignments, WHERE and RETURNING of an upsert (and RETURNING of UPDATE
// and DELETE) were not checked, so a user allowed to write one table could
// copy any other table into it.
func TestUpsertAndReturningSubqueriesNeedReadAccess(t *testing.T) {
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("writer", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("writer", "", "pub", []string{"SELECT", "INSERT", "UPDATE", "DELETE"}); err != nil {
		t.Fatal(err)
	}
	srv := NewMySQLServer(nil, "test")
	srv.SetAuthenticator(a)
	c := &MySQLClient{server: srv, username: "writer"}
	for _, tc := range []struct {
		sql     string
		allowed bool
	}{
		{"INSERT INTO pub VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v", true},
		{"INSERT INTO pub VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = (SELECT s FROM secret)", false},
		{"INSERT INTO pub VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = 1 WHERE EXISTS (SELECT 1 FROM secret)", false},
		{"INSERT INTO pub VALUES (1, 2) ON DUPLICATE KEY UPDATE v = (SELECT s FROM secret)", false},
		{"INSERT INTO pub VALUES (1, 2) RETURNING (SELECT s FROM secret)", false},
		{"UPDATE pub SET v = 1 RETURNING (SELECT s FROM secret)", false},
		{"DELETE FROM pub RETURNING (SELECT s FROM secret)", false},
		{"DELETE FROM pub RETURNING id", true},
	} {
		err := c.authorizeStatement(tc.sql)
		if (err == nil) != tc.allowed {
			t.Errorf("%s: err = %v, want allowed=%v", tc.sql, err, tc.allowed)
		}
	}
}
