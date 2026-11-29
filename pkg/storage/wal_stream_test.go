package storage

import (
	"fmt"
	"path/filepath"
	"testing"
)

// AppendStreamDeferred formats and writes a large batch a chunk at a time;
// recovery must read every record, in order, encrypted or not.
func TestWALAppendStreamRecovers(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", encrypted), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.wal")
			wal, err := OpenWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			if encrypted {
				wal.SetEncryptionCipher(makeTestCipher(t))
			}
			const n = 30000 // several chunks
			payload := func(i int) string { return fmt.Sprintf("tree:key-%06d value %d %0100d", i, i, i) }
			var buf []byte
			wait, err := wal.AppendStreamDeferred(func(emit func(*WALRecord) error) error {
				rec := WALRecord{TxnID: 7, Type: WALUpdate}
				for i := 0; i < n; i++ {
					buf = append(buf[:0], payload(i)...) // reused: emit copies
					rec.Data = buf
					if err := emit(&rec); err != nil {
						return err
					}
				}
				return emit(&WALRecord{TxnID: 7, Type: WALCommit})
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := wait(); err != nil {
				t.Fatal(err)
			}
			if got := wal.LSN(); got != n+1 {
				t.Fatalf("LSN after the stream = %d, want %d", got, n+1)
			}
			if err := wal.Close(); err != nil {
				t.Fatal(err)
			}
			wal2, err := OpenWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			defer wal2.Close()
			if encrypted {
				wal2.SetEncryptionCipher(makeTestCipher(t))
			}
			pool := NewBufferPool(4, NewMemory())
			defer pool.Close()
			if err := wal2.Recover(pool); err != nil {
				t.Fatalf("Recover: %v", err)
			}
			ops := wal2.GetReplayOps()
			if len(ops) != n {
				t.Fatalf("recovered %d operations, want %d", len(ops), n)
			}
			for i, op := range ops {
				if string(op.Data) != payload(i) {
					t.Fatalf("operation %d = %q, want %q", i, op.Data, payload(i))
				}
			}
		})
	}
}

// A record refused before anything was written fails the call, not the
// WAL: its LSN is unchanged and later appends work.
func TestWALAppendStreamRefusedRecordKeepsWAL(t *testing.T) {
	wal, err := OpenWAL(filepath.Join(t.TempDir(), "r.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	_, err = wal.AppendStreamDeferred(func(emit func(*WALRecord) error) error {
		if err := emit(&WALRecord{TxnID: 1, Type: WALUpdate, Data: []byte("a")}); err != nil {
			return err
		}
		return emit(&WALRecord{TxnID: 1, Type: WALRecordType(0xEE)})
	})
	if err == nil {
		t.Fatal("an unknown record type was accepted")
	}
	if wal.Failure() != nil || wal.LSN() != 0 {
		t.Fatalf("after a refused stream: failure %v, LSN %d", wal.Failure(), wal.LSN())
	}
	if err := wal.AppendBatch([]*WALRecord{{TxnID: 2, Type: WALUpdate, Data: []byte("b")}, {TxnID: 2, Type: WALCommit}, {TxnID: 2, Type: WALCommit}}); err != nil {
		t.Fatal(err)
	}
	if wal.LSN() != 3 {
		t.Fatalf("LSN = %d, want 3", wal.LSN())
	}
}
