package main

import (
	"context"
	"flag"
	"fmt"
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
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if inMemory || path == "" || path == ":memory:" {
		return nil, fmt.Errorf("binlog-sync requires a disk database (-path <file>)")
	}
	addr := strings.TrimSpace(*source)
	if addr == "" {
		return nil, fmt.Errorf("usage: cobaltdb-cli -path <db> binlog-sync -source <host:port> [-user root] [-password pw] [-server-id 2] [-executed-gtid <set>] [-timeout 30s]")
	}
	pw := *password
	if pw == "" {
		pw = os.Getenv("COBALTDB_REPL_PASSWORD")
	}

	var executed *binlog.GTIDSet
	if s := strings.TrimSpace(*executedStr); s != "" {
		parsed, err := binlog.ParseGTIDSet(s)
		if err != nil {
			return nil, fmt.Errorf("invalid -executed-gtid: %w", err)
		}
		executed = parsed
	}

	db, err := engine.Open(path, nil)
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
	})
}
