//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly || windows

package storage

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A second handle on an open database file must be refused: two owners keep
// independent caches and WALs and silently overwrite each other's writes.
// Regression: the file was opened O_RDWR with no lock and both owners'
// acknowledged writes were partially lost on reopen.
func TestOpenDiskRefusesSecondOwner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owned.db")
	first, err := OpenDisk(path)
	if err != nil {
		t.Fatalf("first open: %v", err)
	}

	if second, err := OpenDisk(path); err == nil {
		_ = second.Close()
		t.Fatal("second OpenDisk of an owned file succeeded")
	} else if !errors.Is(err, errFileLocked) {
		t.Fatalf("second OpenDisk error = %v, want errFileLocked", err)
	}

	// The refused open must not have disturbed the owner's lock: a separate
	// process is still refused while the first handle is open.
	if out, err := runLockProbeChild(path); err == nil || !strings.Contains(out, "locked") {
		t.Fatalf("child process opened the owned file (err=%v):\n%s", err, out)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("close owner: %v", err)
	}
	reopened, err := OpenDisk(path)
	if err != nil {
		t.Fatalf("reopen after owner closed: %v", err)
	}
	_ = reopened.Close()
}

func TestOpenDiskLockProbeChild(t *testing.T) {
	path := os.Getenv("COBALTDB_LOCK_PROBE_PATH")
	if path == "" {
		t.Skip("helper for TestOpenDiskRefusesSecondOwner")
	}
	d, err := OpenDisk(path)
	if err != nil {
		t.Fatalf("child open: %v", err)
	}
	_ = d.Close()
}

func runLockProbeChild(path string) (string, error) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestOpenDiskLockProbeChild$", "-test.v")
	cmd.Env = append(os.Environ(), "COBALTDB_LOCK_PROBE_PATH="+path)
	out, err := cmd.CombinedOutput()
	return string(out), err
}
