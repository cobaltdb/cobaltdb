package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// replicationFlags are the server's replication settings: -replication-*
// flags, else the config file's [replication] section. A master ships
// what each transaction committed (row-based) and DDL by its text to
// slaves, which refuse writes from their own clients (read_only).
type replicationFlags struct {
	role, listen, master, mode, tokenFile string
	tlsCert, tlsKey, tlsCA, tlsServerName string
	syncTimeout                           time.Duration
}

func registerReplicationFlags() *replicationFlags {
	f := &replicationFlags{}
	flag.StringVar(&f.role, "replication-role", "", "replication role: master or slave (default: no replication)")
	flag.StringVar(&f.listen, "replication-listen", "127.0.0.1:4500", "master: address slaves connect to")
	flag.StringVar(&f.master, "replication-master", "", "slave: the master's replication address (host:port)")
	flag.StringVar(&f.mode, "replication-mode", "async", "master: async, sync (wait for a slave's acknowledgement, else continue) or full_sync (fail without one)")
	flag.StringVar(&f.tokenFile, "replication-token-file", "", "file holding the shared replication token (or COBALTDB_REPLICATION_TOKEN); required with -replication-role")
	flag.StringVar(&f.tlsCert, "replication-tls-cert", "", "TLS certificate: the master's server certificate, or a slave's client certificate")
	flag.StringVar(&f.tlsKey, "replication-tls-key", "", "private key of -replication-tls-cert")
	flag.StringVar(&f.tlsCA, "replication-tls-ca", "", "CA: on the master, client certificates must chain to it; on a slave, the master's certificate")
	flag.StringVar(&f.tlsServerName, "replication-tls-server-name", "", "slave: name to verify in the master's certificate (default: the host of -replication-master)")
	flag.DurationVar(&f.syncTimeout, "replication-sync-timeout", 0, "master: how long sync/full_sync writes wait for an acknowledgement (default 5s)")
	return f
}

// replicationConfigValues is the config file's [replication] section.
type replicationConfigValues struct {
	Role, Listen, Master, Mode, TokenFile string
	TLSCert, TLSKey, TLSCA, TLSServerName string
	SyncTimeout                           time.Duration
}

// applyReplicationOptions fills opts.Replication from the flags (an
// explicit flag wins over the config file). The token comes from
// COBALTDB_REPLICATION_TOKEN or the token file, never the command line.
func applyReplicationOptions(f *replicationFlags, explicit map[string]bool, cfg *configFileValues, inMemory bool, dataDir string, opts *engine.Options) error {
	pick := func(flagName, flagValue, cfgValue string) string {
		if !explicit[flagName] && cfgValue != "" {
			return cfgValue
		}
		return flagValue
	}
	var rc replicationConfigValues
	if cfg != nil {
		rc = cfg.Replication
	}
	role := strings.ToLower(pick("replication-role", f.role, rc.Role))
	if role == "" {
		return nil
	}
	if role != "master" && role != "slave" {
		return fmt.Errorf("replication role %q: must be master or slave", role)
	}
	if inMemory {
		return errors.New("replication needs a disk database (not -memory): the master ships rows through its WAL")
	}
	token := os.Getenv("COBALTDB_REPLICATION_TOKEN")
	if tokenFile := pick("replication-token-file", f.tokenFile, rc.TokenFile); token == "" && tokenFile != "" {
		data, err := os.ReadFile(filepath.Clean(tokenFile))
		if err != nil {
			return fmt.Errorf("replication token file: %w", err)
		}
		token = strings.TrimSpace(string(data))
	}
	if len(token) < 16 {
		return errors.New("replication needs a shared token of at least 16 characters (-replication-token-file or COBALTDB_REPLICATION_TOKEN)")
	}
	r := &opts.Replication
	r.Role = role
	r.AuthToken = token
	r.Mode = strings.ToLower(pick("replication-mode", f.mode, rc.Mode))
	r.SSLCert = pick("replication-tls-cert", f.tlsCert, rc.TLSCert)
	r.SSLKey = pick("replication-tls-key", f.tlsKey, rc.TLSKey)
	r.SSLCA = pick("replication-tls-ca", f.tlsCA, rc.TLSCA)
	r.SSLServerName = pick("replication-tls-server-name", f.tlsServerName, rc.TLSServerName)
	r.SyncTimeout = f.syncTimeout
	if !explicit["replication-sync-timeout"] && rc.SyncTimeout > 0 {
		r.SyncTimeout = rc.SyncTimeout
	}
	switch role {
	case "master":
		r.ListenAddr = pick("replication-listen", f.listen, rc.Listen)
		if r.ListenAddr == "" {
			return errors.New("replication master needs -replication-listen")
		}
	case "slave":
		r.MasterAddr = pick("replication-master", f.master, rc.Master)
		if r.MasterAddr == "" {
			return errors.New("replication slave needs -replication-master")
		}
		r.StateFile = filepath.Join(dataDir, "replication-state.json")
	}
	return nil
}
