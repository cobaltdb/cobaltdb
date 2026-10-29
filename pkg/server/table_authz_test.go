package server

import "testing"

// The native wire protocol, like the MySQL listener, checked only the first
// keyword against a global grant (S5): table-scoped grants never worked and a
// user with CREATE/DROP could rewrite RLS policies or read server files
// through a foreign table.
func TestNativeTableScopedAuthorization(t *testing.T) {
	srv, err := New(nil, &Config{AuthEnabled: true, DefaultAdminUser: "admin", DefaultAdminPass: "Str0ng-Pass-word!"})
	if err != nil {
		t.Fatal(err)
	}
	a := srv.GetAuthenticator()
	if err := a.CreateUser("tblreader", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("tblreader", "", "pub", []string{"SELECT"}); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateUser("creator", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("creator", "", "", []string{"SELECT", "CREATE", "DROP"}); err != nil {
		t.Fatal(err)
	}
	conn := func(user string) *ClientConn { return &ClientConn{Server: srv, authed: true, username: user} }
	cases := []struct {
		user, sql string
		allowed   bool
	}{
		{"tblreader", "SELECT * FROM pub", true},
		{"tblreader", "SELECT * FROM secret", false},
		{"tblreader", "SELECT * FROM pub WHERE id IN (SELECT id FROM secret)", false},
		{"creator", "DROP POLICY own ON secret", false},
		{"creator", "CREATE POLICY mine ON secret USING (1 = 1)", false},
		{"creator", "CREATE FOREIGN TABLE hn (h TEXT) WRAPPER 'csv' OPTIONS (file '/etc/passwd')", false},
		{"creator", "CREATE TABLE t2 (id INT)", true},
		{"tblreader", "SHOW TABLES", true},
	}
	for _, tc := range cases {
		if got := conn(tc.user).checkPermission(tc.sql); got != tc.allowed {
			t.Errorf("%s> %s: allowed = %v, want %v", tc.user, tc.sql, got, tc.allowed)
		}
	}
}

// information_schema and SHOW listed every table to any user with a grant;
// the native protocol's sessions now list only the tables the user holds a
// privilege on.
func TestNativeTableVisibility(t *testing.T) {
	srv, err := New(nil, &Config{AuthEnabled: true, DefaultAdminUser: "admin", DefaultAdminPass: "Str0ng-Pass-word!"})
	if err != nil {
		t.Fatal(err)
	}
	a := srv.GetAuthenticator()
	if err := a.CreateUser("tblreader", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("tblreader", "", "pub", []string{"SELECT"}); err != nil {
		t.Fatal(err)
	}
	reader := &ClientConn{Server: srv, authed: true, username: "tblreader"}
	admin := &ClientConn{Server: srv, authed: true, username: "admin"}
	anon := &ClientConn{Server: srv, username: "tblreader"}
	for _, tc := range []struct {
		c     *ClientConn
		table string
		want  bool
	}{
		{reader, "pub", true}, {reader, "secret", false}, {admin, "secret", true}, {anon, "pub", false},
	} {
		if got := tc.c.tableVisible(tc.table); got != tc.want {
			t.Errorf("%s (authed=%v) sees %s = %v, want %v", tc.c.username, tc.c.authed, tc.table, got, tc.want)
		}
	}
}
