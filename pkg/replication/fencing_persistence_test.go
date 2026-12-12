package replication

import (
	"path/filepath"
	"testing"
	"time"
)

func TestFencePrimaryPersistsAcrossRestart(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "repl-state.json")
	cfg := DefaultConfig()
	cfg.Role = RoleMaster
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.StateFile = statePath

	m1 := NewManager(cfg)
	if err := m1.FencePrimary(PrimaryFenceRequest{
		FencingToken: "fence-token-1",
		Epoch:        7,
		ExpiresAt:    time.Now().Add(time.Minute),
	}); err != nil {
		t.Fatalf("FencePrimary: %v", err)
	}

	// Simulate a primary restart with the same StateFile: the fence MUST survive.
	m2 := NewManager(cfg)
	if err := m2.Start(); err != nil {
		t.Fatalf("restarted Start: %v", err)
	}
	defer func() { _ = m2.Stop() }()

	if err := m2.ReplicateWALEntry([]byte("INSERT INTO t VALUES (1)")); err == nil {
		t.Fatal("fenced primary accepted WAL entry after restart (split-brain risk)")
	}
}
