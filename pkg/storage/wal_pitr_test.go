package storage

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"path/filepath"
	"testing"
	"time"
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

func TestWALRecoverUntilTimePlaintextAndEncrypted(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plaintext"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			walPath := filepath.Join(t.TempDir(), "pitr_time.wal")
			wal, err := OpenWAL(walPath)
			if err != nil {
				t.Fatalf("OpenWAL: %v", err)
			}
			var aead cipher.AEAD
			if encrypted {
				block, err := aes.NewCipher(bytes.Repeat([]byte{0x5a}, 32))
				if err != nil {
					t.Fatalf("aes.NewCipher: %v", err)
				}
				aead, err = cipher.NewGCM(block)
				if err != nil {
					t.Fatalf("cipher.NewGCM: %v", err)
				}
				wal.SetEncryptionCipher(aead)
			}

			t1 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
			t2 := t1.Add(10 * time.Second)
			t3 := t1.Add(20 * time.Second)

			// Tx 1 via WALUpdateCommit at t1
			if err := wal.AppendBatch([]*WALRecord{{
				TxnID: 1, Type: WALUpdateCommit, Data: []byte("tx1-single"), CommitTime: t1.UnixNano(),
			}}); err != nil {
				t.Fatalf("append tx1: %v", err)
			}
			// Tx 2 via WALInsert + WALCommit at t2
			if err := wal.AppendBatch([]*WALRecord{
				{TxnID: 2, Type: WALInsert, Data: []byte("tx2-multi")},
				{TxnID: 2, Type: WALCommit, CommitTime: t2.UnixNano()},
			}); err != nil {
				t.Fatalf("append tx2: %v", err)
			}
			// Tx 3 via WALUpdateCommit at t3 (after cutoff)
			if err := wal.AppendBatch([]*WALRecord{{
				TxnID: 3, Type: WALUpdateCommit, Data: []byte("tx3-late"), CommitTime: t3.UnixNano(),
			}}); err != nil {
				t.Fatalf("append tx3: %v", err)
			}
			if err := wal.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			wal2, err := OpenWAL(walPath)
			if err != nil {
				t.Fatalf("reopen WAL: %v", err)
			}
			defer wal2.Close()
			if aead != nil {
				wal2.SetEncryptionCipher(aead)
			}

			bp, err := NewBufferPoolWithError(8, NewMemory())
			if err != nil {
				t.Fatalf("NewBufferPoolWithError: %v", err)
			}
			defer bp.Close()

			// Cutoff at t2 + 5s should include tx1 and tx2, excluding tx3.
			if err := wal2.RecoverUntilTime(bp, t2.Add(5*time.Second)); err != nil {
				t.Fatalf("RecoverUntilTime: %v", err)
			}
			ops := wal2.GetReplayOps()
			if len(ops) != 2 {
				t.Fatalf("expected 2 ops up to t2+5s, got %d (%+v)", len(ops), ops)
			}
			if string(ops[0].Data) != "tx1-single" || string(ops[1].Data) != "tx2-multi" {
				t.Fatalf("unexpected ops: %q, %q", ops[0].Data, ops[1].Data)
			}
		})
	}
}
