package fdw

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// CREATE FOREIGN TABLE ... WRAPPER 'csv' OPTIONS (file '...') let any SQL
// client read any file the server process could read (TLS keys, salt files,
// /etc/passwd). The SQL-reachable wrapper is now confined to allowed dirs.
func TestRestrictedCSVWrapperConfinesPaths(t *testing.T) {
	base := t.TempDir()
	allowed := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{allowed, outside} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	inFile := filepath.Join(allowed, "in.csv")
	outFile := filepath.Join(outside, "secret.csv")
	for _, f := range []string{inFile, outFile} {
		if err := os.WriteFile(f, []byte("a\n1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// A directory symlink inside the allowed tree that points outside it.
	escape := filepath.Join(allowed, "escape")
	if err := os.Symlink(outside, escape); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	cases := []struct {
		name    string
		dirs    []string
		file    string
		allowed bool
	}{
		{"inside allowed dir", []string{allowed}, inFile, true},
		{"outside allowed dir", []string{allowed}, outFile, false},
		{"dot-dot escape", []string{allowed}, filepath.Join(allowed, "..", "outside", "secret.csv"), false},
		{"directory symlink escape", []string{allowed}, filepath.Join(escape, "secret.csv"), false},
		{"no allowed dirs", nil, inFile, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := NewRestrictedCSVWrapper(tc.dirs)
			err := w.Open(map[string]string{"file": tc.file})
			_ = w.Close()
			if tc.allowed && err != nil {
				t.Fatalf("open %s: %v", tc.file, err)
			}
			if !tc.allowed && !errors.Is(err, ErrCSVPathNotAllowed) {
				t.Fatalf("open %s: err = %v, want ErrCSVPathNotAllowed", tc.file, err)
			}
		})
	}
}
