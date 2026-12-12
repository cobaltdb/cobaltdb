package backup

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	encMagic       = "CBDBENC1"
	encMagicLen    = 8
	encNonceLen    = 12
	encHeaderLen   = encMagicLen + encNonceLen
	encChunkSize   = 64 * 1024
	encFlagData    = byte(0)
	encFlagFinal   = byte(1)
	maxKeyFileSize = 4096
)

// loadBackupKey reads a 256-bit (32-byte) backup encryption key from keyFile.
// Accepted encodings: 32 raw bytes, 64 hex characters, or standard/raw base64
// decoding to 32 bytes (leading/trailing ASCII whitespace is trimmed for text
// encodings).
func loadBackupKey(keyFile string) ([]byte, error) {
	if strings.TrimSpace(keyFile) == "" {
		return nil, fmt.Errorf("backup encryption requires KeyFile")
	}
	cleaned, err := cleanBackupFilePath(keyFile)
	if err != nil {
		return nil, fmt.Errorf("invalid backup key file path: %w", err)
	}
	f, err := openRegularBackupFile(cleaned)
	if err != nil {
		return nil, fmt.Errorf("failed to open backup key file: %w", err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, maxKeyFileSize+1))
	if err != nil {
		return nil, fmt.Errorf("failed to read backup key file: %w", err)
	}
	if len(raw) > maxKeyFileSize {
		return nil, fmt.Errorf("backup key file exceeds maximum size (%d bytes)", maxKeyFileSize)
	}
	if len(raw) == 32 {
		key := make([]byte, 32)
		copy(key, raw)
		return key, nil
	}

	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) == 64 {
		if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == 32 {
			return decoded, nil
		}
	}
	if decoded, err := base64.StdEncoding.DecodeString(trimmed); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(trimmed); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	return nil, fmt.Errorf("invalid backup key in %s: expected 32 raw bytes, 64 hex chars, or base64-encoded 32-byte key", keyFile)
}

func makeChunkNonce(baseNonce [encNonceLen]byte, chunkIndex uint64) [encNonceLen]byte {
	var nonce [encNonceLen]byte
	copy(nonce[:], baseNonce[:])
	var idxBytes [8]byte
	binary.BigEndian.PutUint64(idxBytes[:], chunkIndex)
	for i := 0; i < 8; i++ {
		nonce[4+i] ^= idxBytes[i]
	}
	return nonce
}

func makeChunkAAD(chunkIndex uint64, flag byte) [encMagicLen + 8 + 1]byte {
	var aad [encMagicLen + 8 + 1]byte
	copy(aad[:encMagicLen], encMagic)
	binary.BigEndian.PutUint64(aad[encMagicLen:encMagicLen+8], chunkIndex)
	aad[encMagicLen+8] = flag
	return aad
}

type encryptedBackupWriter struct {
	dst       io.Writer
	aead      cipher.AEAD
	baseNonce [encNonceLen]byte
	chunkIdx  uint64
	buf       []byte
	closed    bool
}

func newEncryptedBackupWriter(dst io.Writer, key []byte) (*encryptedBackupWriter, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize AES cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize AES-GCM: %w", err)
	}
	var baseNonce [encNonceLen]byte
	if _, err := io.ReadFull(rand.Reader, baseNonce[:]); err != nil {
		return nil, fmt.Errorf("failed to generate backup nonce: %w", err)
	}
	var header [encHeaderLen]byte
	copy(header[:encMagicLen], encMagic)
	copy(header[encMagicLen:], baseNonce[:])
	if _, err := writeFull(dst, header[:]); err != nil {
		return nil, fmt.Errorf("failed to write encrypted backup header: %w", err)
	}
	return &encryptedBackupWriter{
		dst:       dst,
		aead:      aead,
		baseNonce: baseNonce,
		buf:       make([]byte, 0, encChunkSize),
	}, nil
}

func (w *encryptedBackupWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("encrypted backup writer is closed")
	}
	total := 0
	for len(p) > 0 {
		space := encChunkSize - len(w.buf)
		n := len(p)
		if n > space {
			n = space
		}
		w.buf = append(w.buf, p[:n]...)
		p = p[n:]
		total += n
		if len(w.buf) == encChunkSize {
			if err := w.flushChunk(encFlagData); err != nil {
				return total, err
			}
		}
	}
	return total, nil
}

func (w *encryptedBackupWriter) flushChunk(flag byte) error {
	nonce := makeChunkNonce(w.baseNonce, w.chunkIdx)
	aad := makeChunkAAD(w.chunkIdx, flag)
	ciphertext := w.aead.Seal(nil, nonce[:], w.buf, aad[:])

	var frameHdr [5]byte
	frameHdr[0] = flag
	binary.BigEndian.PutUint32(frameHdr[1:5], uint32(len(ciphertext)))
	if _, err := writeFull(w.dst, frameHdr[:]); err != nil {
		return fmt.Errorf("failed to write encrypted chunk header: %w", err)
	}
	if _, err := writeFull(w.dst, ciphertext); err != nil {
		return fmt.Errorf("failed to write encrypted chunk payload: %w", err)
	}
	w.buf = w.buf[:0]
	w.chunkIdx++
	return nil
}

func (w *encryptedBackupWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.flushChunk(encFlagFinal)
}

type encryptedBackupReader struct {
	src       io.Reader
	aead      cipher.AEAD
	baseNonce [encNonceLen]byte
	chunkIdx  uint64
	plainBuf  []byte
	plainOff  int
	eof       bool
}

func newEncryptedBackupReader(src io.Reader, key []byte) (*encryptedBackupReader, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize AES cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize AES-GCM: %w", err)
	}
	var header [encHeaderLen]byte
	if _, err := io.ReadFull(src, header[:]); err != nil {
		return nil, fmt.Errorf("failed to read encrypted backup header: %w", err)
	}
	if string(header[:encMagicLen]) != encMagic {
		return nil, fmt.Errorf("invalid encrypted backup header")
	}
	var baseNonce [encNonceLen]byte
	copy(baseNonce[:], header[encMagicLen:])
	return &encryptedBackupReader{
		src:       src,
		aead:      aead,
		baseNonce: baseNonce,
	}, nil
}

func (r *encryptedBackupReader) Read(p []byte) (int, error) {
	for r.plainOff >= len(r.plainBuf) {
		if r.eof {
			return 0, io.EOF
		}
		if err := r.readNextChunk(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.plainBuf[r.plainOff:])
	r.plainOff += n
	return n, nil
}

func (r *encryptedBackupReader) readNextChunk() error {
	var frameHdr [5]byte
	if _, err := io.ReadFull(r.src, frameHdr[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("encrypted backup truncated before final chunk")
		}
		return fmt.Errorf("failed to read encrypted chunk header: %w", err)
	}
	flag := frameHdr[0]
	if flag != encFlagData && flag != encFlagFinal {
		return fmt.Errorf("invalid encrypted chunk flag: %d", flag)
	}
	ctLen := binary.BigEndian.Uint32(frameHdr[1:5])
	maxCT := uint32(encChunkSize + r.aead.Overhead())
	if ctLen < uint32(r.aead.Overhead()) || ctLen > maxCT {
		return fmt.Errorf("invalid encrypted chunk size: %d", ctLen)
	}
	ciphertext := make([]byte, ctLen)
	if _, err := io.ReadFull(r.src, ciphertext); err != nil {
		return fmt.Errorf("failed to read encrypted chunk payload: %w", err)
	}
	nonce := makeChunkNonce(r.baseNonce, r.chunkIdx)
	aad := makeChunkAAD(r.chunkIdx, flag)
	plaintext, err := r.aead.Open(nil, nonce[:], ciphertext, aad[:])
	if err != nil {
		return fmt.Errorf("backup decryption/authentication failed: %w", err)
	}
	r.chunkIdx++
	r.plainBuf = plaintext
	r.plainOff = 0
	if flag == encFlagFinal {
		// Reject trailing bytes after the authenticated final chunk.
		var trailing [1]byte
		n, err := r.src.Read(trailing[:])
		if n > 0 {
			return fmt.Errorf("unexpected trailing data after final encrypted chunk")
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("failed to verify end of encrypted backup: %w", err)
		}
		r.eof = true
	}
	return nil
}

func (r *encryptedBackupReader) Close() error {
	r.plainBuf = nil
	return nil
}

func isCompressedBackupPath(path string) bool {
	trimmed := strings.TrimSuffix(path, ".enc")
	return strings.HasSuffix(trimmed, ".gz")
}

func copyFileEncrypted(src, dst string, key []byte) error {
	src, err := cleanBackupFilePath(src)
	if err != nil {
		return err
	}
	dst, err = cleanBackupFilePath(dst)
	if err != nil {
		return err
	}
	srcFile, err := openRegularBackupFile(src)
	if err != nil {
		return err
	}
	defer srcFile.Close()

	dstFile, tmpPath, err := createSecureTempFile(dst)
	if err != nil {
		return err
	}
	dstClosed := false
	defer func() {
		if !dstClosed {
			_ = dstFile.Close()
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	encWriter, err := newEncryptedBackupWriter(dstFile, key)
	if err != nil {
		return err
	}
	if _, err := io.Copy(encWriter, srcFile); err != nil {
		return err
	}
	if err := encWriter.Close(); err != nil {
		return err
	}
	if err := dstFile.Sync(); err != nil {
		return err
	}
	if err := dstFile.Close(); err != nil {
		return err
	}
	dstClosed = true
	if err := replaceTempFile(tmpPath, dst); err != nil {
		return err
	}
	tmpPath = ""
	return nil
}

func copyFileDecrypted(src, dst string, key []byte) error {
	src, err := cleanBackupFilePath(src)
	if err != nil {
		return err
	}
	dst, err = cleanBackupFilePath(dst)
	if err != nil {
		return err
	}
	srcFile, err := openRegularBackupFile(src)
	if err != nil {
		return err
	}
	defer srcFile.Close()

	encReader, err := newEncryptedBackupReader(srcFile, key)
	if err != nil {
		return err
	}
	defer encReader.Close()

	dstFile, tmpPath, err := createSecureTempFile(dst)
	if err != nil {
		return err
	}
	dstClosed := false
	defer func() {
		if !dstClosed {
			_ = dstFile.Close()
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(dstFile, encReader); err != nil {
		return err
	}
	if err := dstFile.Sync(); err != nil {
		return err
	}
	if err := dstFile.Close(); err != nil {
		return err
	}
	dstClosed = true
	if err := replaceTempFile(tmpPath, dst); err != nil {
		return err
	}
	tmpPath = ""
	return nil
}
