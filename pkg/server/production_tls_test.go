package server

import (
	"crypto/tls"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestProductionHealthServerSupportsTLS(t *testing.T) {
	certDir := t.TempDir()
	certFile := filepath.Join(certDir, "server.crt")
	keyFile := filepath.Join(certDir, "server.key")
	tlsCfg := DefaultTLSConfig()
	tlsCfg.CertFile = certFile
	tlsCfg.KeyFile = keyFile
	if err := generateSelfSignedCert(tlsCfg); err != nil {
		t.Fatalf("generateSelfSignedCert: %v", err)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatalf("LoadX509KeyPair: %v", err)
	}

	db, err := engine.Open(":memory:", &engine.Options{InMemory: true})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	defer db.Close()

	cfg := DefaultProductionConfig()
	cfg.HealthAddr = "127.0.0.1:18443"
	cfg.HealthTLSConfig = &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	cfg.Lifecycle.EnableSignalHandling = false

	ps := NewProductionServer(db, cfg)
	if err := ps.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer ps.Stop()

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // #nosec G402 -- self-signed test cert
		},
	}
	resp, err := client.Get("https://" + cfg.HealthAddr + "/healthz")
	if err != nil {
		t.Fatalf("HTTPS GET /healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS /healthz status = %d, want 200", resp.StatusCode)
	}
}
