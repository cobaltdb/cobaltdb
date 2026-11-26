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

// Stored programs run their bodies without per-statement checks, so they
// were administrator-only; Flyway and Liquibase create procedures and
// triggers as the application's account. A user holding every privilege
// on every table may now create, drop and call them, unless the body holds
// an administrator-only statement. Table-scoped users are still refused.
func TestStoredProgramsNeedAllPrivileges(t *testing.T) {
	a := newTestAuthorizer(t)
	if err := a.CreateUser("app", "Ap9-Str0ng-P@ss!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("app", "", "", []string{"*"}); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateUser("crud", "Cr9-Str0ng-P@ss!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("crud", "", "", []string{"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER"}); err != nil {
		t.Fatal(err)
	}
	server := NewMySQLServer(nil, "test")
	server.SetAuthenticator(a)
	allowed := []string{
		"CREATE PROCEDURE add_order(IN c INT) BEGIN DECLARE n INT DEFAULT 0; INSERT INTO orders (c) VALUES (c); IF n > 0 THEN SIGNAL SQLSTATE '45000'; END IF; END",
		"CREATE TRIGGER trg BEFORE UPDATE ON orders FOR EACH ROW BEGIN IF NEW.status = 'x' THEN SET NEW.status = 'y'; END IF; END",
		"CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC RETURN x + 1",
		"CREATE EVENT ev ON SCHEDULE EVERY 1 DAY DO DELETE FROM orders WHERE c < 0",
		"CALL add_order(1)",
		"DROP PROCEDURE IF EXISTS add_order",
		"DROP TRIGGER trg",
	}
	for _, sql := range allowed {
		if err := (&MySQLClient{server: server, username: "app"}).authorizeStatement(sql); err != nil {
			t.Errorf("app (ALL) refused %q: %v", sql, err)
		}
		for _, user := range []string{"crud", "reader"} {
			if err := (&MySQLClient{server: server, username: user}).authorizeStatement(sql); err == nil {
				t.Errorf("%s allowed %q", user, sql)
			}
		}
	}
	for _, sql := range []string{
		"CREATE PROCEDURE leak() BEGIN SELECT * FROM orders INTO OUTFILE '/tmp/x'; END",
		"CREATE PROCEDURE pol() BEGIN WHILE 1 DO CREATE POLICY p ON orders USING (true); END WHILE; END",
	} {
		if err := (&MySQLClient{server: server, username: "app"}).authorizeStatement(sql); err == nil {
			t.Errorf("app allowed an administrator-only body: %q", sql)
		}
	}
}
