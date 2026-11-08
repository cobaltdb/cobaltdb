package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// Without -tls the MySQL protocol offered no TLS, so clients that require
// it (MariaDB 11.4+ tools, --ssl-mode=REQUIRED) could not connect. Like
// MySQL's auto_generate_certs, the server now offers optional TLS with a
// self-signed certificate kept in the data directory; plaintext clients
// still connect.
func TestMySQLAutoTLSOffersOptionalTLS(t *testing.T) {
	dir := t.TempDir()
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	comp := &MySQLServerComponent{
		server:     protocol.NewMySQLServer(db, "8.0.36-CobaltDB"),
		addr:       "127.0.0.1:0",
		autoTLS:    true,
		autoTLSDir: dir,
	}
	if err := comp.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer comp.Stop(context.Background())
	for _, f := range []string{"mysql-server-cert.pem", "mysql-server-key.pem"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Errorf("%s not created: %v", f, err)
		}
	}
	for _, mode := range []string{"skip-verify", "false"} {
		conn, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?tls=%s&timeout=3s", comp.server.Addr(), mode))
		if err != nil {
			t.Fatal(err)
		}
		var n int
		if err := conn.QueryRow("SELECT 1").Scan(&n); err != nil || n != 1 {
			t.Errorf("tls=%s: %d, %v", mode, n, err)
		}
		conn.Close()
	}
	// A restart reuses the certificate.
	cert1, _ := os.ReadFile(filepath.Join(dir, "mysql-server-cert.pem"))
	if _, err := comp.autoTLSConfig(); err != nil {
		t.Fatal(err)
	}
	cert2, _ := os.ReadFile(filepath.Join(dir, "mysql-server-cert.pem"))
	if string(cert1) != string(cert2) {
		t.Error("certificate regenerated although still valid")
	}
}
