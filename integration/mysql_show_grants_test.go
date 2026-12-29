package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// TestMySQLShowGrants pins SHOW GRANTS on an authenticating server: it
// answers from the account (every user got root's ALL PRIVILEGES from the
// engine), FOR another account needs an administrator (1044), and an
// unknown account is 1141.
func TestMySQLShowGrants(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("boss", "Str0ng-Pass-word!", true); err != nil {
		t.Fatal(err)
	}
	if err := a.CreateUser("reader", "Str0ng-Pass-word!", false); err != nil {
		t.Fatal(err)
	}
	if err := a.GrantPermission("reader", "", "orders", []string{"SELECT", "INSERT"}); err != nil {
		t.Fatal(err)
	}
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	srv.SetAuthenticator(a)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	grants := func(user, q string) (string, error) {
		db, err := sql.Open("mysql", fmt.Sprintf("%s:Str0ng-Pass-word!@tcp(%s)/?timeout=3s&readTimeout=5s", user, srv.Addr()))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			return "", err
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return strings.Join(out, ";"), rows.Err()
	}
	for _, tc := range []struct{ user, q, want string }{
		{"reader", "SHOW GRANTS", "GRANT USAGE ON *.* TO `reader`@`%`;GRANT SELECT, INSERT ON `orders` TO `reader`@`%`"},
		{"boss", "SHOW GRANTS FOR CURRENT_USER()", "GRANT ALL PRIVILEGES ON *.* TO `boss`@`%` WITH GRANT OPTION"},
		{"boss", "SHOW GRANTS FOR 'reader'@'%'", "GRANT USAGE ON *.* TO `reader`@`%`;GRANT SELECT, INSERT ON `orders` TO `reader`@`%`"},
	} {
		got, err := grants(tc.user, tc.q)
		if err != nil || got != tc.want {
			t.Errorf("%s as %s: %q, %v; want %q", tc.q, tc.user, got, err, tc.want)
		}
	}
	if _, err := grants("reader", "SHOW GRANTS FOR boss"); err == nil || !strings.Contains(err.Error(), "1044") {
		t.Errorf("reader reading boss's grants: %v", err)
	}
	if _, err := grants("boss", "SHOW GRANTS FOR 'nobody'@'%'"); err == nil || !strings.Contains(err.Error(), "1141") {
		t.Errorf("unknown account: %v", err)
	}
	// SHOW CREATE USER has MySQL's statement shape without the password
	// hash (it was a parse error), under SHOW GRANTS' rules; accounts use
	// the default plugin, caching_sha2_password.
	const tail = " IDENTIFIED WITH 'caching_sha2_password' REQUIRE NONE PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT PASSWORD REQUIRE CURRENT DEFAULT"
	for _, tc := range []struct{ user, q, want string }{
		{"reader", "SHOW CREATE USER reader", "CREATE USER `reader`@`%`" + tail},
		{"boss", "SHOW CREATE USER CURRENT_USER()", "CREATE USER `boss`@`%`" + tail},
		{"boss", "SHOW CREATE USER 'reader'@'%'", "CREATE USER `reader`@`%`" + tail},
	} {
		got, err := grants(tc.user, tc.q)
		if err != nil || got != tc.want {
			t.Errorf("%s as %s: %q, %v; want %q", tc.q, tc.user, got, err, tc.want)
		}
	}
	if _, err := grants("reader", "SHOW CREATE USER boss"); err == nil || !strings.Contains(err.Error(), "Error 1044 (42000)") {
		t.Errorf("reader reading boss's account: %v", err)
	}
	if _, err := grants("boss", "SHOW CREATE USER nobody"); err == nil || !strings.Contains(err.Error(), "1396") {
		t.Errorf("unknown account: %v", err)
	}
}

// TestDefaultCollationReported pins the default collation SHOW CHARACTER
// SET and SHOW COLLATION report for utf8mb4: the server's default
// collation (it was always utf8mb4_bin, also on a server whose tables are
// created utf8mb4_0900_ai_ci).
func TestDefaultCollationReported(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	opts.DefaultCollation = "utf8mb4_0900_ai_ci"
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if got := rowsToStr(t, db, ctx, "SELECT DEFAULT_COLLATE_NAME FROM information_schema.CHARACTER_SETS WHERE CHARACTER_SET_NAME = 'utf8mb4'"); got != "utf8mb4_0900_ai_ci" {
		t.Errorf("CHARACTER_SETS default = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COLLATION_NAME FROM information_schema.COLLATIONS WHERE IS_DEFAULT = 'Yes' AND CHARACTER_SET_NAME = 'utf8mb4'"); got != "utf8mb4_0900_ai_ci" {
		t.Errorf("COLLATIONS default = %s", got)
	}
}
