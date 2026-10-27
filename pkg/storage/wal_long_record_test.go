package storage

import (
	"bytes"
	"path/filepath"
	"testing"
)

// TestWALRecordsLargerThan64KiB pins P8: the record length was a uint16, so a
// row past ~64 KiB could not be written at all. Long logical records use the
// flagged header form and must replay byte for byte, plain and encrypted,
// next to short records written in the original form.
func TestWALRecordsLargerThan64KiB(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "long.wal")
		w, err := OpenWAL(path)
		if err != nil {
			t.Fatal(err)
		}
		if encrypted {
			w.SetEncryptionCipher(makeTestCipher(t))
		}
		long := bytes.Repeat([]byte("0123456789abcdef"), 1<<16) // 1 MiB
		payloads := [][]byte{[]byte("short"), long, []byte("after")}
		for _, p := range payloads {
			if err := w.Append(&WALRecord{TxnID: 1, Type: WALInsert, Data: p}); err != nil {
				t.Fatalf("encrypted=%v: append %d bytes: %v", encrypted, len(p), err)
			}
		}
		if err := w.Append(&WALRecord{TxnID: 1, Type: WALCommit}); err != nil {
			t.Fatal(err)
		}
		if err := w.Append(&WALRecord{TxnID: 2, Type: WALInsert, Data: make([]byte, WALMaxRecordDataSize+1)}); err == nil {
			t.Fatalf("encrypted=%v: a record past WALMaxRecordDataSize was accepted", encrypted)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		r, err := OpenWAL(path)
		if err != nil {
			t.Fatalf("encrypted=%v: reopen: %v", encrypted, err)
		}
		if encrypted {
			r.SetEncryptionCipher(makeTestCipher(t))
		}
		bp, err := NewBufferPoolWithError(16, NewMemory())
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Recover(bp); err != nil {
			t.Fatalf("encrypted=%v: recover: %v", encrypted, err)
		}
		ops := r.GetReplayOps()
		if len(ops) != len(payloads) {
			t.Fatalf("encrypted=%v: %d replay ops, want %d", encrypted, len(ops), len(payloads))
		}
		for i, p := range payloads {
			if ops[i].Type != WALInsert || !bytes.Equal(ops[i].Data, p) {
				t.Fatalf("encrypted=%v: op %d: type %v, %d bytes; want insert of %d bytes", encrypted, i, ops[i].Type, len(ops[i].Data), len(p))
			}
		}
		_ = r.Close()
	}
}
