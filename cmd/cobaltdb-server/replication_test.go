package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// The server exposes replication through -replication-* flags and the
// config file's [replication] section; the shared token comes from a file
// or the environment, never the command line, and is required.
func TestApplyReplicationOptions(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("0123456789abcdef-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("COBALTDB_REPLICATION_TOKEN", "")
	flags := &replicationFlags{listen: "127.0.0.1:4500", mode: "async"}
	opts := engine.DefaultOptions()
	if err := applyReplicationOptions(flags, nil, nil, false, dir, opts); err != nil || opts.Replication.Role != "" {
		t.Fatalf("no role: %v %+v", err, opts.Replication)
	}
	for _, tc := range []struct {
		name     string
		flags    replicationFlags
		explicit map[string]bool
		cfg      *configFileValues
		inMemory bool
		wantErr  string
		check    func(r engine.ReplicationConfig) bool
	}{
		{name: "master", flags: replicationFlags{role: "master", listen: "0.0.0.0:4600", mode: "sync", tokenFile: tokenFile},
			check: func(r engine.ReplicationConfig) bool {
				return r.Role == "master" && r.ListenAddr == "0.0.0.0:4600" && r.Mode == "sync" && r.AuthToken == "0123456789abcdef-token"
			}},
		{name: "slave from config", flags: replicationFlags{listen: "127.0.0.1:4500", mode: "async"},
			cfg: &configFileValues{Replication: replicationConfigValues{Role: "slave", Master: "primary:4500", TokenFile: tokenFile}},
			check: func(r engine.ReplicationConfig) bool {
				return r.Role == "slave" && r.MasterAddr == "primary:4500" && r.StateFile == filepath.Join(dir, "replication-state.json")
			}},
		{name: "flag beats config", flags: replicationFlags{role: "slave", master: "other:1", tokenFile: tokenFile},
			explicit: map[string]bool{"replication-master": true},
			cfg:      &configFileValues{Replication: replicationConfigValues{Master: "primary:4500"}},
			check:    func(r engine.ReplicationConfig) bool { return r.MasterAddr == "other:1" }},
		{name: "no token", flags: replicationFlags{role: "master", listen: "127.0.0.1:1"}, wantErr: "token"},
		{name: "short token", flags: replicationFlags{role: "master", listen: "127.0.0.1:1"}, wantErr: "token",
			cfg: &configFileValues{Replication: replicationConfigValues{TokenFile: tokenFile + "-missing"}}},
		{name: "memory", flags: replicationFlags{role: "master", listen: "127.0.0.1:1", tokenFile: tokenFile}, inMemory: true, wantErr: "disk database"},
		{name: "bad role", flags: replicationFlags{role: "primary", tokenFile: tokenFile}, wantErr: "master or slave"},
		{name: "slave without master", flags: replicationFlags{role: "slave", tokenFile: tokenFile}, wantErr: "-replication-master"},
	} {
		opts := engine.DefaultOptions()
		f := tc.flags
		err := applyReplicationOptions(&f, tc.explicit, tc.cfg, tc.inMemory, dir, opts)
		switch {
		case tc.wantErr != "":
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: err = %v, want %q", tc.name, err, tc.wantErr)
			}
		case err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case !tc.check(opts.Replication):
			t.Errorf("%s: %+v", tc.name, opts.Replication)
		}
	}
	t.Setenv("COBALTDB_REPLICATION_TOKEN", "env-token-of-sixteen+")
	opts = engine.DefaultOptions()
	if err := applyReplicationOptions(&replicationFlags{role: "master", listen: "127.0.0.1:1"}, nil, nil, false, dir, opts); err != nil || opts.Replication.AuthToken != "env-token-of-sixteen+" {
		t.Errorf("token from the environment: %v %q", err, opts.Replication.AuthToken)
	}
}
