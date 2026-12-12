package fdw

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCSVOpenScanRechecksAllowedDirsAfterSymlinkSwap(t *testing.T) {
	root := t.TempDir()
	allowed := filepath.Join(root, "allowed")
	outside := filepath.Join(root, "outside")
	sub := filepath.Join(allowed, "sub")
	if err := os.MkdirAll(sub, 0o750); err != nil {
		t.Fatalf("MkdirAll sub: %v", err)
	}
	if err := os.MkdirAll(outside, 0o750); err != nil {
		t.Fatalf("MkdirAll outside: %v", err)
	}
	csvPath := filepath.Join(sub, "data.csv")
	if err := os.WriteFile(csvPath, []byte("id,name\n1,ok\n"), 0o600); err != nil {
		t.Fatalf("WriteFile allowed csv: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outside, "data.csv"), []byte("id,name\n99,secret\n"), 0o600); err != nil {
		t.Fatalf("WriteFile outside csv: %v", err)
	}

	w := NewRestrictedCSVWrapper([]string{allowed})
	if err := w.Open(map[string]string{"file": csvPath}); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	// Swap allowed/sub with a symlink pointing to outside/ between Open and OpenScan.
	if err := os.RemoveAll(sub); err != nil {
		t.Fatalf("RemoveAll sub: %v", err)
	}
	if err := os.Symlink(outside, sub); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	_, err := w.OpenScan("t", ScanOptions{})
	if !errors.Is(err, ErrCSVPathNotAllowed) {
		t.Fatalf("OpenScan after directory symlink swap = %v, want ErrCSVPathNotAllowed", err)
	}
}
