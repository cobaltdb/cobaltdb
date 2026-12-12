package storage

import (
	"path/filepath"
	"testing"
)

func TestWALRecoverUpToStopsAtTargetLSN(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "pitr.wal")

	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}

	// Transaction 1: logical insert + commit
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALInsert, Data: []byte("tx1-op")}); err != nil {
		t.Fatalf("append tx1 insert: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALCommit}); err != nil {
		t.Fatalf("append tx1 commit: %v", err)
	}
	lsnAfterTx1 := wal.LSN()

	// Transaction 2: logical insert + commit (after target LSN)
	if err := wal.Append(&WALRecord{TxnID: 2, Type: WALInsert, Data: []byte("tx2-op")}); err != nil {
		t.Fatalf("append tx2 insert: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 2, Type: WALCommit}); err != nil {
		t.Fatalf("append tx2 commit: %v", err)
	}

	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen WAL and recover ONLY up to lsnAfterTx1.
	wal2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	defer wal2.Close()

	bp, err := NewBufferPoolWithError(8, NewMemory())
	if err != nil {
		t.Fatalf("NewBufferPoolWithError: %v", err)
	}
	defer bp.Close()

	if err := wal2.RecoverUpTo(bp, lsnAfterTx1); err != nil {
		t.Fatalf("RecoverUpTo(%d): %v", lsnAfterTx1, err)
	}

	ops := wal2.GetReplayOps()
	if len(ops) != 1 {
		t.Fatalf("expected 1 replay op up to LSN %d, got %d (%+v)", lsnAfterTx1, len(ops), ops)
	}
	if ops[0].TxnID != 1 || string(ops[0].Data) != "tx1-op" {
		t.Fatalf("unexpected replay op: %+v", ops[0])
	}

	// Recovering with maxLSN=0 should replay both committed transactions.
	if err := wal2.RecoverUpTo(bp, 0); err != nil {
		t.Fatalf("RecoverUpTo(0): %v", err)
	}
	allOps := wal2.GetReplayOps()
	if len(allOps) != 2 {
		t.Fatalf("expected 2 replay ops with maxLSN=0, got %d", len(allOps))
	}
}
