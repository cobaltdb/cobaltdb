package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeTestWAL(t *testing.T, path string, records int) {
	t.Helper()
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	for i := 0; i < records; i++ {
		if err := w.Append(&WALRecord{TxnID: uint64(i + 1), Type: WALInsert, Data: []byte("payload-0123456789")}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close WAL: %v", err)
	}
}

// A checksum failure in the WAL's final record used to be fatal, so a crash
// that tore the last (never acknowledged) append left the database
// unopenable. A torn tail is now truncated; damage followed by intact records
// is still refused, because dropping it would discard acknowledged writes.
func TestWALRecoveryTornTail(t *testing.T) {
	const records = 10
	cases := []struct {
		name    string
		damage  func(t *testing.T, path string)
		wantLSN uint64
		wantErr bool
	}{
		{"zero bytes appended", func(t *testing.T, path string) {
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.Write(make([]byte, 64)); err != nil {
				t.Fatal(err)
			}
		}, records, false},
		{"last record checksum broken", func(t *testing.T, path string) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[len(data)-1] ^= 0xFF
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}, records - 1, false},
		{"middle record checksum broken", func(t *testing.T, path string) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[walHeaderSize+2] ^= 0xFF // inside the first record's payload
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "torn.wal")
			writeTestWAL(t, path, records)
			tc.damage(t, path)

			w, err := OpenWAL(path)
			if tc.wantErr {
				if err == nil {
					_ = w.Close()
					t.Fatal("recovery accepted a WAL damaged before intact records")
				}
				if !errors.Is(err, ErrWALCorrupted) {
					t.Fatalf("err = %v, want ErrWALCorrupted", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("recovery failed on a torn tail: %v", err)
			}
			defer w.Close()
			if got := w.LSN(); got != tc.wantLSN {
				t.Fatalf("recovered LSN = %d, want %d", got, tc.wantLSN)
			}
			// The log must accept new appends after the truncated tail.
			if err := w.Append(&WALRecord{TxnID: 99, Type: WALInsert, Data: []byte("after")}); err != nil {
				t.Fatalf("append after recovery: %v", err)
			}
		})
	}
}
