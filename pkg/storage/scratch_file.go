package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
)

// ScratchFile is a Backend over a temporary file removed when it closes,
// for scratch data that needs no durability: a large transaction's
// spilled writes (pkg/catalog/catalog_pending_spill.go) live in one, next
// to the database file, so they do not grow the database file. A crash
// leaves the file behind; RemoveScratchFiles deletes such files on open.
type ScratchFile struct {
	f    *os.File
	path string
	size atomic.Int64
}

// CreateScratchFile creates the scratch file path (it must not exist).
func CreateScratchFile(path string) (*ScratchFile, error) {
	// #nosec G304 -- the path is derived from the database file's path.
	f, err := os.OpenFile(filepath.Clean(path), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create scratch file: %w", err)
	}
	return &ScratchFile{f: f, path: path}, nil
}

// ReadAt reads len(buf) bytes at offset; past the end it reads zeros.
func (s *ScratchFile) ReadAt(buf []byte, offset int64) (int, error) {
	n, err := s.f.ReadAt(buf, offset)
	if err != nil && n < len(buf) && offset+int64(n) >= s.size.Load() {
		clear(buf[n:])
		return len(buf), nil
	}
	return n, err
}

// WriteAt writes buf at offset.
func (s *ScratchFile) WriteAt(buf []byte, offset int64) (int, error) {
	n, err := s.f.WriteAt(buf, offset)
	for end := offset + int64(n); ; {
		cur := s.size.Load()
		if end <= cur || s.size.CompareAndSwap(cur, end) {
			break
		}
	}
	return n, err
}

// Sync does nothing: scratch data is not kept across a crash.
func (s *ScratchFile) Sync() error { return nil }

// Size returns the file's size.
func (s *ScratchFile) Size() int64 { return s.size.Load() }

// Truncate resizes the file.
func (s *ScratchFile) Truncate(size int64) error {
	if err := s.f.Truncate(size); err != nil {
		return err
	}
	s.size.Store(size)
	return nil
}

// Close closes and removes the file.
func (s *ScratchFile) Close() error {
	err := s.f.Close()
	if rerr := os.Remove(s.path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && err == nil {
		err = rerr
	}
	return err
}

// RemoveScratchFiles removes the scratch files whose names start with
// prefix (left by a process that crashed).
func RemoveScratchFiles(prefix string) {
	matches, _ := filepath.Glob(prefix + "*")
	for _, m := range matches {
		_ = os.Remove(m)
	}
}
