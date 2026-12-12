package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenDiskReadOnlyChmod0444SharedLockAndJournalGuard(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "readonly.db")

	// Create a valid disk file with 1 page.
	rw, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	payload := bytes.Repeat([]byte("A"), PageSize)
	if _, err := rw.WriteAt(payload, 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := CommitJournal(rw); err != nil {
		t.Fatalf("CommitJournal: %v", err)
	}
	// While exclusive writer holds LOCK_EX, OpenDiskReadOnly must fail with errFileLocked.
	if _, err := OpenDiskReadOnly(dbPath); !errors.Is(err, errFileLocked) {
		t.Fatalf("OpenDiskReadOnly while writer open = %v, want errFileLocked", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("rw.Close: %v", err)
	}

	// Make the file strictly OS read-only (0444).
	if err := os.Chmod(dbPath, 0444); err != nil {
		t.Fatalf("Chmod 0444: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dbPath, 0600) })

	// Two concurrent read-only openers must succeed simultaneously via shared flock.
	ro1, err := OpenDiskReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenDiskReadOnly #1 on 0444 file: %v", err)
	}
	defer ro1.Close()

	ro2, err := OpenDiskReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenDiskReadOnly #2 concurrent reader: %v", err)
	}
	defer ro2.Close()

	got := make([]byte, PageSize)
	if _, err := ro1.ReadAt(got, 0); err != nil {
		t.Fatalf("ro1.ReadAt: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("ro1 read unexpected bytes")
	}

	// Mutations must fail with ErrReadOnlyBackend.
	if _, err := ro1.WriteAt(payload, 0); !errors.Is(err, ErrReadOnlyBackend) {
		t.Fatalf("WriteAt on readonly = %v, want ErrReadOnlyBackend", err)
	}
	if err := ro1.Truncate(0); !errors.Is(err, ErrReadOnlyBackend) {
		t.Fatalf("Truncate on readonly = %v, want ErrReadOnlyBackend", err)
	}
	if err := ro1.Sync(); err != nil {
		t.Fatalf("Sync on readonly should be no-op, got %v", err)
	}

	// Close readers, plant a non-empty rollback journal, and verify OpenDiskReadOnly refuses it.
	if err := ro1.Close(); err != nil {
		t.Fatalf("ro1.Close: %v", err)
	}
	if err := ro2.Close(); err != nil {
		t.Fatalf("ro2.Close: %v", err)
	}
	if err := os.WriteFile(JournalPath(dbPath), []byte("unrecovered-journal"), 0600); err != nil {
		t.Fatalf("WriteFile journal: %v", err)
	}
	if _, err := OpenDiskReadOnly(dbPath); err == nil {
		t.Fatal("OpenDiskReadOnly must refuse database with unrecovered rollback journal")
	}
}
