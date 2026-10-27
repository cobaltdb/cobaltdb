package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"fmt"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

func selfSignedTLS(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "cobaltdb-test"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion:   tls.VersionTLS12,
	}, pool
}

// TestMySQLProtocolTLS: the MySQL listener had no TLS (CLIENT_SSL was never
// advertised), so a remote MySQL client could only authenticate over
// plaintext. With a TLS config the server upgrades clients that ask for it
// and, when TLS is required, refuses the ones that do not.
func TestMySQLProtocolTLS(t *testing.T) {
	engineDB, err := engine.Open(":memory:", &engine.Options{CoreStorage: engine.CoreStorage{InMemory: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer engineDB.Close()

	authenticator := auth.NewAuthenticator()
	authenticator.Enable()
	if err := authenticator.CreateUser("app", "s3cret-pass", true); err != nil {
		t.Fatal(err)
	}
	serverTLS, roots := selfSignedTLS(t)
	srv := protocol.NewMySQLServer(engineDB, "5.7.0-CobaltDB-Test")
	srv.SetAuthenticator(authenticator)
	srv.SetTLSConfig(serverTLS, true)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer srv.Close()

	if err := mysql.RegisterTLSConfig("cobaltdb-test", &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12}); err != nil {
		t.Fatal(err)
	}
	defer mysql.DeregisterTLSConfig("cobaltdb-test")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	open := func(tlsParam string) *sql.DB {
		dsn := fmt.Sprintf("app:s3cret-pass@tcp(%s)/?timeout=3s&readTimeout=3s&writeTimeout=3s&tls=%s", srv.Addr().String(), tlsParam)
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		return db
	}

	secure := open("cobaltdb-test")
	defer secure.Close()
	if _, err := secure.ExecContext(ctx, "CREATE TABLE tls_t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("CREATE over TLS: %v", err)
	}
	if _, err := secure.ExecContext(ctx, "INSERT INTO tls_t VALUES (?, ?)", 1, "over tls"); err != nil {
		t.Fatalf("prepared INSERT over TLS: %v", err)
	}
	var v string
	if err := secure.QueryRowContext(ctx, "SELECT v FROM tls_t WHERE id = ?", 1).Scan(&v); err != nil || v != "over tls" {
		t.Fatalf("SELECT over TLS = %q, %v", v, err)
	}

	// TLS is required: a plaintext client is refused before authenticating.
	plain := open("false")
	defer plain.Close()
	err = plain.PingContext(ctx)
	if err == nil || !strings.Contains(err.Error(), "insecure transport") {
		t.Fatalf("plaintext client with TLS required: got %v, want an insecure-transport refusal", err)
	}

	// A client that does not trust the certificate cannot connect either.
	untrusted := open("true") // verifies against the system roots
	defer untrusted.Close()
	if err := untrusted.PingContext(ctx); err == nil {
		t.Fatal("a client that does not trust the server certificate connected")
	}
}
