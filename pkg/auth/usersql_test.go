package auth

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestParseUserStatement(t *testing.T) {
	cases := []struct {
		sql  string
		want UserStatement
	}{
		{"CREATE USER app IDENTIFIED BY 'S3cret-Pass!'", UserStatement{Kind: "CREATE USER", Username: "app", Password: "S3cret-Pass!"}},
		{"create user if not exists 'ops'@'%' identified by 'p''w' admin", UserStatement{Kind: "CREATE USER", Username: "ops", Password: "p'w", IfNotExists: true, Admin: true}},
		{"DROP USER IF EXISTS `app`;", UserStatement{Kind: "DROP USER", Username: "app", IfExists: true}},
		{"ALTER USER app IDENTIFIED BY 'n3w-Pass!'", UserStatement{Kind: "ALTER USER", Username: "app", Password: "n3w-Pass!"}},
		{"GRANT SELECT, INSERT ON orders TO app", UserStatement{Kind: "GRANT", Username: "app", Table: "orders", Actions: []string{"SELECT", "INSERT"}}},
		{"GRANT ALL PRIVILEGES ON *.* TO 'app'@'localhost'", UserStatement{Kind: "GRANT", Username: "app", Actions: []string{"*"}}},
		{"REVOKE DELETE ON shop.orders FROM app", UserStatement{Kind: "REVOKE", Username: "app", Database: "shop", Table: "orders", Actions: []string{"DELETE"}}},
		{"GRANT SELECT ON shop.* TO app", UserStatement{Kind: "GRANT", Username: "app", Database: "shop", Actions: []string{"SELECT"}}},
	}
	for _, tc := range cases {
		got, err := ParseUserStatement(tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		g := *got
		g.Usernames, g.Hosts, g.NewUsernames = nil, nil, nil // checked by TestUserStatementsAsMySQL
		if !reflect.DeepEqual(g, tc.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.sql, g, tc.want)
		}
	}
	for _, bad := range []string{
		"CREATE USER app",
		"CREATE USER app IDENTIFIED BY password",
		"GRANT SUPER ON *.* TO app",
		"GRANT SELECT ON t TO app EXTRA",
		"REVOKE SELECT ON t TO app",
	} {
		if _, err := ParseUserStatement(bad); err == nil {
			t.Errorf("%s: parsed, want an error", bad)
		}
	}
	for _, notUser := range []string{"CREATE TABLE users (id INT)", "SELECT * FROM grants", "DROP TABLE user"} {
		if IsUserStatement(notUser) {
			t.Errorf("IsUserStatement(%q) = true", notUser)
		}
	}
}

// Users and grants lived only in memory, so the standalone server could not
// keep any account but the startup admin across a restart (S4).
func TestUserStorePersistsUsersAndGrants(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	a := NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if _, err := a.OpenUserStore(path); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"CREATE USER app IDENTIFIED BY 'Fir5t-Pass!'",
		"GRANT SELECT, INSERT ON orders TO app",
		"ALTER USER app IDENTIFIED BY 'Sec0nd-Pass!'",
	} {
		st, err := ParseUserStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.ExecUserStatement(st); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("store file: %v, mode %v (want 0600)", err, info.Mode().Perm())
	}

	b := NewAuthenticator()
	defer b.Stop()
	b.Enable()
	if loaded, err := b.OpenUserStore(path); err != nil || !loaded {
		t.Fatalf("reload: loaded=%v err=%v", loaded, err)
	}
	if !b.HasPermission("app", "", "orders", "INSERT") || b.HasPermission("app", "", "secrets", "SELECT") {
		t.Fatal("grants not restored exactly")
	}
	if err := b.ValidateCredentials("app", "Sec0nd-Pass!"); err != nil {
		t.Fatalf("changed password not persisted: %v", err)
	}
	if err := b.ValidateCredentials("app", "Fir5t-Pass!"); err == nil {
		t.Fatal("old password still valid after ALTER USER")
	}

	st, _ := ParseUserStatement("DROP USER app")
	if err := b.ExecUserStatement(st); err != nil {
		t.Fatal(err)
	}
	c := NewAuthenticator()
	defer c.Stop()
	if _, err := c.OpenUserStore(path); err != nil {
		t.Fatal(err)
	}
	if c.UserExists("app") {
		t.Fatal("dropped user came back after reload")
	}
}

// DROP USER takes several accounts and is atomic, RENAME USER moves an
// account, and the IF [NOT] EXISTS forms and failures read as MySQL's
// (notes 3162/3163, "Operation ... failed for 'u'@'h'").
func TestUserStatementsAsMySQL(t *testing.T) {
	a := NewAuthenticator()
	defer a.Stop()
	a.Enable()
	run := func(sql string) (*UserStatement, error) {
		st, err := ParseUserStatement(sql)
		if err != nil {
			return nil, err
		}
		return st, a.ExecUserStatement(st)
	}
	for _, sql := range []string{
		"CREATE USER u1@'%' IDENTIFIED BY 'Fir5t-Pass!'",
		"CREATE USER 'u2'@'localhost' IDENTIFIED BY 'Fir5t-Pass!'",
		"GRANT SELECT ON orders TO u1",
	} {
		if _, err := run(sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if st, err := run("CREATE USER IF NOT EXISTS u1 IDENTIFIED BY 'Fir5t-Pass!'"); err != nil || len(st.Notes) != 1 || st.Notes[0].Code != 3163 || st.Notes[0].Message != "Authorization ID 'u1'@'%' already exists." {
		t.Errorf("CREATE USER IF NOT EXISTS: %v %+v", err, st)
	}
	if _, err := run("CREATE USER u1@'%' IDENTIFIED BY 'Fir5t-Pass!'"); err == nil || err.Error() != "Operation CREATE USER failed for 'u1'@'%'" {
		t.Errorf("CREATE USER of an existing account: %v", err)
	}
	if _, err := run("DROP USER u1, nope@'h', u2"); err == nil || err.Error() != "Operation DROP USER failed for 'nope'@'h'" {
		t.Errorf("DROP USER with a missing account: %v", err)
	}
	if _, err := a.GetUser("u1"); err != nil {
		t.Errorf("a failed DROP USER dropped u1: %v", err)
	}
	if _, err := run("RENAME USER u1 TO u3"); err != nil {
		t.Fatal(err)
	}
	if !a.HasPermission("u3", "", "orders", "SELECT") {
		t.Error("RENAME USER lost the grants")
	}
	if _, err := run("RENAME USER u3 TO u2"); err == nil || err.Error() != "Operation RENAME USER failed for 'u3'@'%'" {
		t.Errorf("RENAME USER onto an existing account: %v", err)
	}
	if st, err := run("DROP USER IF EXISTS u3, nope, u2"); err != nil || len(st.Notes) != 1 || st.Notes[0].Message != "Authorization ID 'nope'@'%' does not exist." {
		t.Errorf("DROP USER IF EXISTS: %v %+v", err, st)
	}
	for _, name := range []string{"u2", "u3"} {
		if _, err := a.GetUser(name); err == nil {
			t.Errorf("%s not dropped", name)
		}
	}
}

// TestSetPassword: SET PASSWORD [FOR user] = 'pw' changes the password
// (it was parsed as a session variable and did nothing); without FOR it
// names the session's account; an unknown account is MySQL's 1133.
func TestSetPassword(t *testing.T) {
	a := NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("pu", "Fir5t-Pass!", false); err != nil {
		t.Fatal(err)
	}
	if !IsUserStatement("SET PASSWORD='Sec0nd-Pass!'") || IsUserStatement("SET password_history = 5") {
		t.Fatal("IsUserStatement")
	}
	st, err := ParseUserStatement("SET PASSWORD='Sec0nd-Pass!'")
	if err != nil {
		t.Fatal(err)
	}
	if !st.BindCurrentUser("pu") || st.Username != "pu" {
		t.Fatalf("BindCurrentUser: %+v", st)
	}
	if err := a.ExecUserStatement(st); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Authenticate("pu", "Sec0nd-Pass!"); err != nil {
		t.Errorf("new password refused: %v", err)
	}
	st, err = ParseUserStatement("SET PASSWORD FOR 'pu'@'%' = 'Th1rd-Pass!' REPLACE 'Sec0nd-Pass!' RETAIN CURRENT PASSWORD")
	if err != nil {
		t.Fatal(err)
	}
	if st.BindCurrentUser("other") {
		t.Error("FOR pu is not other's own password")
	}
	if err := a.ExecUserStatement(st); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Authenticate("pu", "Th1rd-Pass!"); err != nil {
		t.Errorf("third password refused: %v", err)
	}
	st, err = ParseUserStatement("SET PASSWORD FOR nouser = 'x'")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ExecUserStatement(st); !errors.Is(err, ErrNoMatchingUser) {
		t.Errorf("unknown account: %v", err)
	}
}
