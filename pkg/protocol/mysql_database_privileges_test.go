package protocol

import "testing"

// MySQL lets a user holding the global CREATE, ALTER or DROP privilege run
// CREATE, ALTER or DROP DATABASE; CobaltDB made them admin-only, so Rails'
// db:create (Huginn's container start) failed for an application user
// granted ALL on every table. A table-scoped grant is still not enough.
func TestDatabaseStatementsNeedGlobalPrivilege(t *testing.T) {
	a := newTestAuthorizer(t)
	if err := a.CreateUser("app", "Ap9-Str0ng-P@ss!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("app", "", "", []string{"*"}); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateUser("tabler", "T4b-Str0ng-P@ss!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("tabler", "", "t", []string{"*"}); err != nil {
		t.Fatal(err)
	}
	server := NewMySQLServer(nil, "test")
	server.SetAuthenticator(a)
	statements := []string{
		"CREATE DATABASE IF NOT EXISTS app DEFAULT CHARACTER SET utf8mb4",
		"ALTER DATABASE app CHARACTER SET utf8 COLLATE utf8_unicode_ci",
		"DROP DATABASE IF EXISTS app",
	}
	for _, sql := range statements {
		if err := (&MySQLClient{server: server, username: "app"}).authorizeStatement(sql); err != nil {
			t.Errorf("app (global ALL) refused %q: %v", sql, err)
		}
		for _, user := range []string{"tabler", "reader"} {
			if err := (&MySQLClient{server: server, username: user}).authorizeStatement(sql); err == nil {
				t.Errorf("%s allowed %q", user, sql)
			}
		}
	}
}
