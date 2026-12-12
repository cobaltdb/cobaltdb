package auth

import (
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
		if !reflect.DeepEqual(*got, tc.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.sql, *got, tc.want)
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
