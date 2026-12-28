package txn

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/metrics"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestBeginWithContextRecordsActiveTxnMetrics(t *testing.T) {
	m := NewManager(nil)
	tm := metrics.GetTransactionMetrics()
	before := tm.ActiveTxns.Load()

	tx := m.BeginWithContext(context.Background(), nil)
	if got := tm.ActiveTxns.Load(); got != before+1 {
		t.Fatalf("ActiveTxns after BeginWithContext = %d, want %d", got, before+1)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := tm.ActiveTxns.Load(); got != before {
		t.Fatalf("ActiveTxns after Commit = %d, want %d", got, before)
	}
}

func TestReadOnlyZeroWriteCommitSkipsWAL(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "test.wal")
	wal, err := storage.OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer wal.Close()

	m := NewManager(wal)
	lsnBefore := wal.LSN()

	tx := m.Begin(&Options{ReadOnly: true})
	if err := tx.Commit(); err != nil {
		t.Fatalf("read-only Commit: %v", err)
	}
	if got := wal.LSN(); got != lsnBefore {
		t.Fatalf("WAL LSN advanced on 0-write commit: before=%d after=%d", lsnBefore, got)
	}
}

func TestSingleWriteFastPathUpdatesPeak(t *testing.T) {
	m := NewManager(nil)
	for i := 0; i < 400; i++ {
		tx := m.Begin(nil)
		tx.SetWrite("t", "k"+strconv.Itoa(i), []byte("v"))
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit %d: %v", i, err)
		}
	}
	maxPeak := 0
	for i := range m.versionShards {
		m.versionShards[i].mu.Lock()
		if m.versionShards[i].peak > maxPeak {
			maxPeak = m.versionShards[i].peak
		}
		m.versionShards[i].mu.Unlock()
	}
	if maxPeak == 0 {
		t.Fatal("expected single-write fast path to update versionShard.peak")
	}
}
