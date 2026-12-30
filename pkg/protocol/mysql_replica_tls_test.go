package protocol

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func generateTestReplicaTLSCert(t *testing.T, dir string) (tls.Certificate, string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, certPEM, 0600); err != nil {
		t.Fatalf("write ca.pem: %v", err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return cert, caPath
}

func TestInboundReplicationOverRealTLS(t *testing.T) {
	dir := t.TempDir()
	cert, caPath := generateTestReplicaTLSCert(t, dir)

	// 1. Start primary with TLS + MySQL v4 binlog.
	primaryDB, err := engine.Open(filepath.Join(dir, "primary.cdb"), nil)
	if err != nil {
		t.Fatalf("open primary: %v", err)
	}
	defer primaryDB.Close()

	binlogDir := filepath.Join(dir, "binlog")
	bw, err := binlog.OpenWriter(binlog.Config{
		Dir:           binlogDir,
		ServerID:      1,
		ServerUUID:    primaryDB.ServerUUID(),
		ServerVersion: "8.4.0-CobaltDB",
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	defer bw.Close()
	primaryDB.SetBinlogWriter(bw)

	primarySrv := NewMySQLServer(primaryDB, "8.4.0-CobaltDB")
	primarySrv.SetBinlogDir(binlogDir)
	primarySrv.SetBinlogWriter(bw)
	primarySrv.SetTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}, true) // require TLS!
	if err := primarySrv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("primary Listen: %v", err)
	}
	defer primarySrv.Close()

	ctx := context.Background()
	if _, err := primaryDB.Exec(ctx, "CREATE TABLE tls_items (id INT PRIMARY KEY, name VARCHAR(64))"); err != nil {
		t.Fatalf("primary create table: %v", err)
	}
	if _, err := primaryDB.Exec(ctx, "INSERT INTO tls_items (id, name) VALUES (1, 'encrypted-row')"); err != nil {
		t.Fatalf("primary insert: %v", err)
	}
	if _, err := primaryDB.FlushCommittedBinlogRows("app"); err != nil {
		t.Fatalf("FlushCommittedBinlogRows: %v", err)
	}

	// 2. Start replica and pull from primary over verified TLS using SOURCE_SSL=1 + SOURCE_SSL_CA.
	replicaDB, err := engine.Open(filepath.Join(dir, "replica.cdb"), nil)
	if err != nil {
		t.Fatalf("open replica: %v", err)
	}
	defer replicaDB.Close()
	if _, err := replicaDB.Exec(ctx, "CREATE TABLE tls_items (id INT PRIMARY KEY, name VARCHAR(64))"); err != nil {
		t.Fatalf("replica create table: %v", err)
	}

	caBytes, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("read ca: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caBytes)

	host, _, _ := strings.Cut(primarySrv.Addr().String(), ":")
	syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	gtids, err := replicaDB.SyncFromMySQLSource(syncCtx, binlog.ReplicaClientConfig{
		Address:  primarySrv.Addr().String(),
		Username: "repl",
		ServerID: 2,
		TLSConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
			RootCAs:    pool,
		},
	})
	if err != nil {
		t.Fatalf("SyncFromMySQLSource over TLS failed: %v", err)
	}
	if gtids == nil || gtids.String() == "" {
		t.Fatalf("expected non-empty GTIDs after TLS sync, got %v", gtids)
	}

	rows, err := replicaDB.Query(ctx, "SELECT name FROM tls_items WHERE id = 1")
	if err != nil {
		t.Fatalf("replica query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected replicated row id=1 over TLS")
	}
	var name string
	if err := rows.Scan(&name); err != nil || name != "encrypted-row" {
		t.Fatalf("replicated name = %q, err = %v; want encrypted-row", name, err)
	}
	_ = fmt.Sprintf("verified TLS replication with GTIDs=%s", gtids.String())
}
