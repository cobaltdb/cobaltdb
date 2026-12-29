package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
)

// ScratchFile is a Backend over a temporary file removed when it closes,
// for scratch data that needs no durability: a large transaction's
// spilled writes (pkg/catalog/catalog_pending_spill.go) and query spills
// (ORDER BY, GROUP BY, JOIN, UNION) live in one, next to the database file,
// so they do not grow the database file.
//
// All bytes written to disk are transparently encrypted with a per-file
// ephemeral AES-256-CTR key held only in RAM and wiped on Close, preventing
// plaintext leakage of spilled rows (including when encryption-at-rest is
// enabled or after a crash leaves a scratch file behind).
type ScratchFile struct {
	f     *os.File
	path  string
	size  atomic.Int64
	key   [32]byte
	iv    [16]byte
	block cipher.Block
}

// CreateScratchFile creates the scratch file path (it must not exist).
func CreateScratchFile(path string) (*ScratchFile, error) {
	var key [32]byte
	var iv [16]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, fmt.Errorf("create scratch key: %w", err)
	}
	if _, err := rand.Read(iv[:]); err != nil {
		clear(key[:])
		return nil, fmt.Errorf("create scratch iv: %w", err)
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		clear(key[:])
		clear(iv[:])
		return nil, fmt.Errorf("create scratch cipher: %w", err)
	}
	// #nosec G304 -- the path is derived from the database file's path.
	f, err := os.OpenFile(filepath.Clean(path), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		clear(key[:])
		clear(iv[:])
		return nil, fmt.Errorf("create scratch file: %w", err)
	}
	return &ScratchFile{f: f, path: path, key: key, iv: iv, block: block}, nil
}

// xorAt applies the per-file AES-256-CTR keystream at byte offset to src -> dst.
// Safe for concurrent calls (cipher.Block.Encrypt is stateless).
func (s *ScratchFile) xorAt(dst, src []byte, offset int64) {
	if len(src) == 0 {
		return
	}
	uoff := uint64(offset)
	blockIdx := uoff / aes.BlockSize
	blockOff := int(uoff % aes.BlockSize)

	lo := binary.BigEndian.Uint64(s.iv[8:16])
	hi := binary.BigEndian.Uint64(s.iv[0:8])
	newLo := lo + blockIdx
	if newLo < lo {
		hi++
	}
	var ctr [aes.BlockSize]byte
	binary.BigEndian.PutUint64(ctr[0:8], hi)
	binary.BigEndian.PutUint64(ctr[8:16], newLo)

	stream := cipher.NewCTR(s.block, ctr[:]) // #nosec G407 -- the counter is derived from the block offset; the zeroed array below only skips keystream
	if blockOff > 0 {
		var skip [aes.BlockSize]byte
		stream.XORKeyStream(skip[:blockOff], skip[:blockOff])
	}
	stream.XORKeyStream(dst, src)
}

// ReadAt reads len(buf) bytes at offset; past the end it reads zeros.
func (s *ScratchFile) ReadAt(buf []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errors.New("negative scratch read offset")
	}
	n, err := s.f.ReadAt(buf, offset)
	if n > 0 {
		s.xorAt(buf[:n], buf[:n], offset)
	}
	if err != nil && n < len(buf) && offset+int64(n) >= s.size.Load() {
		clear(buf[n:])
		return len(buf), nil
	}
	return n, err
}

// WriteAt writes buf at offset without mutating buf.
func (s *ScratchFile) WriteAt(buf []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errors.New("negative scratch write offset")
	}
	enc := make([]byte, len(buf))
	s.xorAt(enc, buf, offset)
	n, err := s.f.WriteAt(enc, offset)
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

// Close closes and removes the file, wiping the ephemeral key from RAM.
func (s *ScratchFile) Close() error {
	clear(s.key[:])
	clear(s.iv[:])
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
