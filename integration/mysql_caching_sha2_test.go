package integration

import (
	"context"
	"crypto/tls"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// TestMySQLCachingSHA2Password: the server offered and accepted only
// mysql_native_password, which MySQL 9 client libraries no longer ship, so
// they could not connect. With caching_sha2_password the first login runs
// full authentication (RSA-encrypted without TLS, cleartext over TLS) and
// later logins use the cached digest; a wrong password, before or after
// caching, and a stale cache after a password change are refused.
func TestMySQLCachingSHA2Password(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("app", "Str0ng-Pass-word!", true); err != nil {
		t.Fatal(err)
	}
	var events []string
	a.SetAuthEventHook(func(e auth.AuthEvent) { events = append(events, fmt.Sprintf("%s:%v", e.Method, e.Success)) })
	serverTLS, roots := selfSignedTLS(t)
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	srv.SetAuthenticator(a)
	srv.SetTLSConfig(serverTLS, false)
	if err := srv.SetAuthPlugin("caching_sha2_password"); err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := mysql.RegisterTLSConfig("cobaltdb-sha2", &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12}); err != nil {
		t.Fatal(err)
	}
	defer mysql.DeregisterTLSConfig("cobaltdb-sha2")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	connect := func(password, tlsParam string) error {
		t.Helper()
		db, err := sql.Open("mysql", fmt.Sprintf("app:%s@tcp(%s)/?timeout=3s&tls=%s", password, srv.Addr(), tlsParam))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var one int
		return db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
	}
	mustConnect := func(what, password, tlsParam string) {
		t.Helper()
		if err := connect(password, tlsParam); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	mustFail := func(what, password, tlsParam string) {
		t.Helper()
		if err := connect(password, tlsParam); err == nil || !strings.Contains(err.Error(), "Access denied") {
			t.Fatalf("%s: got %v, want access denied", what, err)
		}
	}

	mustFail("wrong password, nothing cached", "wrong-password", "false")
	mustConnect("full authentication over RSA", "Str0ng-Pass-word!", "false")
	mustConnect("fast authentication", "Str0ng-Pass-word!", "false")
	mustFail("wrong password, digest cached", "wrong-password", "false")
	mustConnect("fast authentication over TLS", "Str0ng-Pass-word!", "cobaltdb-sha2")

	if err := a.SetUserPassword("app", "N3w-Str0ng-Pass!"); err != nil {
		t.Fatal(err)
	}
	mustFail("old password after a change", "Str0ng-Pass-word!", "false")
	mustConnect("full authentication over TLS", "N3w-Str0ng-Pass!", "cobaltdb-sha2")
	mustConnect("fast authentication with the new password", "N3w-Str0ng-Pass!", "false")

	joined := strings.Join(events, ",")
	if !strings.Contains(joined, "caching_sha2_password:true") || !strings.Contains(joined, "caching_sha2_password:false") {
		t.Errorf("auth events %s: want caching_sha2_password successes and failures", joined)
	}
}

// TestMySQLHandshakeWithoutDatabase: without CLIENT_CONNECT_WITH_DB the
// handshake response's auth plugin name was read as the database, so
// DATABASE() returned 'mysql_native_password'.
func TestMySQLHandshakeWithoutDatabase(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("admin@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var name sql.NullString
	if err := db.QueryRow("SELECT DATABASE()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name.String == "mysql_native_password" {
		t.Errorf("DATABASE() = %q: the auth plugin name was taken for the database", name.String)
	}
}
