package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

type binlogSyncCommand struct{}

func (c *binlogSyncCommand) Name() string { return "binlog-sync" }
func (c *binlogSyncCommand) Run(args []string, path string, inMemory bool) {
	executed, err := runBinlogSyncCommand(args, path, inMemory)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Binlog synced into %s (executed GTIDs: %s)\n", path, executed.String())
}

func runBinlogSyncCommand(args []string, path string, inMemory bool) (*binlog.GTIDSet, error) {
	fs := flag.NewFlagSet("binlog-sync", flag.ContinueOnError)
	source := fs.String("source", "", "Primary MySQL/CobaltDB TCP address (host:port)")
	user := fs.String("user", "root", "Replication username")
	password := fs.String("password", "", "Replication password (or COBALTDB_REPL_PASSWORD)")
	serverID := fs.Uint("server-id", 2, "Replica server ID")
	hostname := fs.String("hostname", "", "Replica hostname reported in COM_REGISTER_REPLICA")
	executedStr := fs.String("executed-gtid", "", "Optional already-executed GTID set to skip (e.g. uuid:1-5)")
	timeout := fs.Duration("timeout", 30*time.Second, "Sync timeout")
	useSSL := fs.Bool("ssl", false, "Upgrade replication connection to TLS 1.2+ (MySQL CLIENT_SSL)")
	sslCA := fs.String("ssl-ca", "", "Optional PEM CA certificate file to verify the primary's TLS certificate")
	sslVerify := fs.Bool("ssl-verify-server-cert", false, "Verify the primary's TLS certificate against system roots or -ssl-ca")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if inMemory || path == "" || path == ":memory:" {
		return nil, fmt.Errorf("binlog-sync requires a disk database (-path <file>)")
	}
	addr := strings.TrimSpace(*source)
	if addr == "" {
		return nil, fmt.Errorf("usage: cobaltdb-cli -path <db> binlog-sync -source <host:port> [-user root] [-password pw] [-server-id 2] [-executed-gtid <set>] [-ssl] [-ssl-ca <ca.pem>] [-ssl-verify-server-cert] [-timeout 30s]")
	}
	pw := *password
	if pw == "" {
		pw = os.Getenv("COBALTDB_REPL_PASSWORD")
	}

	var tlsCfg *tls.Config
	if *useSSL || strings.TrimSpace(*sslCA) != "" || *sslVerify {
		host, _, _ := net.SplitHostPort(addr)
		tlsCfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
		}
		if caPath := strings.TrimSpace(*sslCA); caPath != "" {
			pemBytes, err := os.ReadFile(caPath) // #nosec G304 -- operator-supplied CA path.
			if err != nil {
				return nil, fmt.Errorf("read -ssl-ca %q: %w", caPath, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("parse -ssl-ca %q: no valid PEM certificates", caPath)
			}
			tlsCfg.RootCAs = pool
		} else if !*sslVerify {
			tlsCfg.InsecureSkipVerify = true // #nosec G402 -- explicit -ssl without -ssl-verify-server-cert or -ssl-ca.
		}
	}

	var executed *binlog.GTIDSet
	if s := strings.TrimSpace(*executedStr); s != "" {
		parsed, err := binlog.ParseGTIDSet(s)
		if err != nil {
			return nil, fmt.Errorf("invalid -executed-gtid: %w", err)
		}
		executed = parsed
	}

	var openOpts *engine.Options
	encKeyPath := strings.TrimSpace(flagEncryptionKeyFile)
	if encKeyPath == "" {
		encKeyPath = strings.TrimSpace(os.Getenv("COBALTDB_ENCRYPTION_KEY_FILE"))
	}
	if encKeyPath != "" {
		key, err := loadEncryptionKeyFile(encKeyPath)
		if err != nil {
			return nil, fmt.Errorf("load encryption key file: %w", err)
		}
		openOpts = &engine.Options{Security: engine.Security{EncryptionKey: key}}
	}

	db, err := engine.Open(path, openOpts)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer func() { _ = db.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	return db.SyncFromMySQLSource(ctx, binlog.ReplicaClientConfig{
		Address:       addr,
		Username:      *user,
		Password:      pw,
		ServerID:      uint32(*serverID),
		Hostname:      *hostname,
		ExecutedGTIDs: executed,
		TLSConfig:     tlsCfg,
	})
}
