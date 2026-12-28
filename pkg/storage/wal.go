package storage

import (
	"bufio"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	ErrWALCorrupted             = errors.New("WAL is corrupted")
	ErrWALClosed                = errors.New("WAL is closed")
	ErrInvalidWALRecord         = errors.New("invalid WAL record")
	ErrInvalidWALRecoveryTarget = errors.New("invalid WAL recovery target")
	// ErrWALFailed reports that a write or fsync of the log failed earlier.
	// The log refuses every later append, sync and checkpoint (see
	// WAL.failure); the database has to be reopened, which recovers from
	// the data file and the log as they are on disk.
	ErrWALFailed = errors.New("WAL failed; reopen the database")
)

// walBatchBufPool provides 2 KB reusable buffers for WAL AppendBatch fast path.
// This avoids a per-call heap escape from local arrays passed to bufio.Writer.Write.
var walBatchBufPool = sync.Pool{
	New: func() interface{} {
		b := make([]byte, walBatchBufferSize)
		return &b
	},
}

// WALRecordType represents the type of a WAL record
type WALRecordType uint8

const (
	WALInsert       WALRecordType = 0x01
	WALUpdate       WALRecordType = 0x02
	WALDelete       WALRecordType = 0x03
	WALCommit       WALRecordType = 0x04
	WALRollback     WALRecordType = 0x05
	WALCheckpoint   WALRecordType = 0x06
	WALUpdateCommit WALRecordType = 0x07
)

// WAL on-disk format constants.
//
//	[LSN:8][TxnID:8][Type:1][PageID:4][Offset:2][Length:2][Data:N][CRC:4]
//
// Length is a uint16, which capped a row at ~64 KiB (P8). A logical record
// (PageID and Offset zero) with a longer payload sets walLongRecordFlag in
// the Type byte and stores the payload length in the PageID field instead;
// Offset and Length are then zero. Older binaries reject the flagged type as
// unknown rather than misreading the record.
const (
	walHeaderSize = 25 // bytes preceding the variable-length data payload
	// WALMaxRecordDataSize is the largest record payload (encrypted payloads
	// include the nonce and tag).
	WALMaxRecordDataSize = 16 << 20
	walMaxRecordDataSize = WALMaxRecordDataSize
	walShortLengthMax    = 1<<16 - 1
	walLongRecordFlag    = 0x80
	walTimestampFlag     = 0x40
	walBatchBufferSize   = 2048
	// Recovery buffers a transaction's records until its commit is seen.
	// Every buffered record was read from the log and a record holds at
	// most walMaxRecordDataSize bytes, so the buffer cannot outgrow the WAL
	// file: the budget is the file's size (at least this much). A fixed
	// record count (100,000) rejected any committed transaction larger than
	// that as a corrupt log, and the database could not be opened.
	walMaxRecoveryPendingBytes int64 = 256 << 20 // 256 MiB
)

// walTestMaxPendingBytes overrides walMaxRecoveryPendingBytes when > 0 (tests only).
var walTestMaxPendingBytes int64

// WALRecord represents a single write-ahead log record
type WALRecord struct {
	LSN        uint64
	TxnID      uint64
	Type       WALRecordType
	PageID     uint32
	Offset     uint16
	Data       []byte
	CommitTime int64 // optional UTC UnixNano commit timestamp (0 = none; encoded when non-zero)
}

func walRecordPlainLen(r *WALRecord) int {
	if r == nil {
		return 0
	}
	if r.CommitTime != 0 {
		return 8 + len(r.Data)
	}
	return len(r.Data)
}

func walRecordPayload(r *WALRecord) []byte {
	if r.CommitTime == 0 {
		return r.Data
	}
	out := make([]byte, 8+len(r.Data))
	binary.LittleEndian.PutUint64(out[0:8], uint64(r.CommitTime)) // #nosec G115 -- UnixNano bit pattern preserved round-trip.
	copy(out[8:], r.Data)
	return out
}

// WALReplayOp represents a logical operation recovered from WAL that must be
// replayed through the catalog/B-tree layer rather than applied directly to
// raw buffer-pool pages.
type WALReplayOp struct {
	TxnID uint64
	Type  WALRecordType
	Data  []byte
}

type walRecoveryBufferTracker struct {
	records int
	bytes   int64
	// maxBytes is the byte budget (the WAL file's size, at least
	// walMaxRecoveryPendingBytes); 0 means walMaxRecoveryPendingBytes.
	maxBytes int64
}

func (t *walRecoveryBufferTracker) add(record *WALRecord) error {
	if record == nil {
		return ErrInvalidWALRecord
	}
	recordBytes := int64(len(record.Data))
	maxBytes := t.maxBytes
	if maxBytes < walMaxRecoveryPendingBytes {
		maxBytes = walMaxRecoveryPendingBytes
	}
	if walTestMaxPendingBytes > 0 {
		maxBytes = walTestMaxPendingBytes
	}
	if recordBytes > maxBytes-t.bytes {
		return fmt.Errorf("%w: pending WAL recovery data exceeds maximum %d bytes", ErrWALCorrupted, maxBytes)
	}
	t.records++
	t.bytes += recordBytes
	return nil
}

func (t *walRecoveryBufferTracker) remove(records []*WALRecord) {
	for _, record := range records {
		if record == nil {
			continue
		}
		if t.records > 0 {
			t.records--
		}
		t.bytes -= int64(len(record.Data))
		if t.bytes < 0 {
			t.bytes = 0
		}
	}
}

// WAL (Write-Ahead Log) provides durability and crash recovery
type WAL struct {
	file walFile
	// fileMu serializes unlocked file.Sync() calls in flushPendingLocked
	// (RLock) against CheckpointBefore and Close closing/reopening w.file
	// (Lock). Lock order is always fileMu -> mu.
	fileMu     sync.RWMutex
	mu         sync.Mutex
	bufWriter  *bufio.Writer
	lsn        uint64 // Log Sequence Number (monotonic)
	checkpoint uint64 // last checkpoint LSN
	// truncations counts the times the log was cut (Checkpoint,
	// CheckpointBefore), so a WALMark taken before one is not applied.
	truncations uint64
	path        string
	archiveDir  string
	cipher      cipher.AEAD // optional encryption cipher for WAL data

	// Recovered logical operations (PageID/Offset == 0) that the engine must
	// replay through the catalog after catalog initialization.
	replayOps []WALReplayOp

	// Reusable buffer for appendInternal to avoid per-record stack-array
	// escapes caused by bufio.Writer.Write. Protected by mu.
	appendBuf [walHeaderSize + 4]byte

	// Group commit fields
	groupCommitEnabled bool
	groupCommitMu      sync.Mutex
	pendingSyncs       []chan error // each caller receives the flush/sync error (nil on success)
	batchSize          int
	syncInterval       time.Duration
	stopGC             chan struct{}
	// adaptiveSync selects leader-based group commit
	// (EnableAdaptiveGroupCommit); syncLeader is set while a goroutine
	// runs sync rounds for the registered waiters.
	adaptiveSync bool
	syncLeader   bool

	// failure is set, under mu, by the first failed flush or fsync and
	// returned by every later append, sync and checkpoint. After a failed
	// fsync the kernel may have dropped the dirty pages and report the
	// next fsync as successful, so retrying would acknowledge commits
	// whose records are lost ("fsyncgate"); and commits apply their rows
	// before their records are synced (AppendBatchDeferred), so a later
	// commit that read such a row must not become durable without it.
	failure error
}

type walFile interface {
	io.Reader
	io.Writer
	Stat() (os.FileInfo, error)
	Chmod(os.FileMode) error
	Seek(int64, int) (int64, error)
	Sync() error
	Truncate(int64) error
	Close() error
}

var walOpenFile = func(path string, flag int, perm os.FileMode) (walFile, error) {
	return os.OpenFile(path, flag, perm) // #nosec G304 -- OS seam for the WAL file; path is the operator-configured database path, validated (Clean + symlink rejection) by the caller.
}

// failLocked records err as the log's failure (the first one wins) and
// returns the failure. Callers hold w.mu.
func (w *WAL) failLocked(err error) error {
	if w.failure == nil {
		w.failure = fmt.Errorf("%w: %w", ErrWALFailed, err)
	}
	return w.failure
}

// ErrImageCommitted wraps a checkpoint failure that came after the data
// file's image was made durable (the journal epoch ended): what the image
// holds is published, only the log was not cut.
var ErrImageCommitted = errors.New("checkpoint image committed")

// Fail fails the log as a failed flush or sync does: every later append
// and checkpoint returns the failure until the database is reopened.
func (w *WAL) Fail(err error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failLocked(err)
}

// imageFailure is the error of a checkpoint whose journal commit failed:
// a commit whose outcome is unknown fails the log as well, so nothing is
// acknowledged against an image a reopen may not find. Callers hold w.mu.
func (w *WAL) imageFailure(err error) error {
	if errors.Is(err, ErrJournalCommitUnknown) {
		return w.failLocked(err)
	}
	return err
}

// Failure returns the error that failed the log, or nil.
func (w *WAL) Failure() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failure
}

func writeWALFull(writer io.Writer, data []byte) error {
	n, err := writer.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return fmt.Errorf("%w: wrote %d of %d WAL bytes", io.ErrShortWrite, n, len(data))
	}
	return nil
}

// SetEncryptionCipher sets an AEAD cipher for encrypting WAL record data.
// When set, WAL record Data fields are encrypted before writing and decrypted on read.
// The cipher must use the same key as the main storage encryption.
func (w *WAL) SetEncryptionCipher(c cipher.AEAD) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.cipher = c
}

// encryptData encrypts WAL record data with optional header as AAD
func (w *WAL) encryptData(plaintext []byte, headerAAD []byte) ([]byte, error) {
	return encryptDataWithCipher(w.cipher, plaintext, headerAAD)
}

func encryptDataWithCipher(c cipher.AEAD, plaintext []byte, headerAAD []byte) ([]byte, error) {
	if c == nil {
		return plaintext, nil
	}
	nonce := make([]byte, c.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("WAL encrypt: failed to generate nonce: %w", err)
	}
	// Use header as Authenticated Associated Data - protects header integrity
	return c.Seal(nonce, nonce, plaintext, headerAAD), nil
}

// decryptData decrypts WAL record data with optional header as AAD
func (w *WAL) decryptData(ciphertext []byte, headerAAD []byte) ([]byte, error) {
	if w.cipher == nil {
		return ciphertext, nil
	}
	nonceSize := w.cipher.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, fmt.Errorf("WAL decrypt: ciphertext too short")
	}
	nonce := ciphertext[:nonceSize]
	data := ciphertext[nonceSize:]
	return w.cipher.Open(nil, nonce, data, headerAAD)
}

// OpenWAL opens or creates a WAL file
func OpenWAL(path string) (*WAL, error) {
	cleanPath := filepath.Clean(path)
	if err := rejectStoragePathSymlinkComponents(filepath.Dir(cleanPath), "WAL directory"); err != nil {
		return nil, err
	}
	info, statErr := storageFSOps.lstat(cleanPath)
	preexisting := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("failed to stat WAL file: %w", statErr)
	}
	if preexisting {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("WAL file must not be a symlink: %s", cleanPath)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("WAL file must be a regular file: %s", cleanPath)
		}
	}

	flags := os.O_RDWR
	if !preexisting {
		flags |= os.O_CREATE | os.O_EXCL
	}

	// #nosec G304 -- Path is provided by trusted application configuration and validated before use.
	file, err := walOpenFile(cleanPath, flags, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		if !preexisting {
			_ = os.Remove(cleanPath)
		}
		return nil, fmt.Errorf("failed to stat WAL file: %w", err)
	}
	if !openedInfo.Mode().IsRegular() {
		_ = file.Close()
		if !preexisting {
			_ = os.Remove(cleanPath)
		}
		return nil, fmt.Errorf("WAL file must be a regular file: %s", cleanPath)
	}
	if preexisting && !storageFSOps.sameFile(info, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("WAL file changed while opening: %s", cleanPath)
	}
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		if !preexisting {
			_ = os.Remove(cleanPath)
		}
		return nil, fmt.Errorf("failed to set WAL file permissions: %w", err)
	}
	if !preexisting {
		if err := syncDir(filepath.Dir(cleanPath)); err != nil {
			_ = file.Close()
			_ = os.Remove(cleanPath)
			return nil, fmt.Errorf("failed to sync WAL directory: %w", err)
		}
	}

	// 1 MiB write buffer cuts write() syscalls by ~256x vs the default 4 KiB,
	// since each small WAL record (~60-130 B) would otherwise trigger a flush.
	wal := &WAL{
		file:      file,
		bufWriter: bufio.NewWriterSize(file, 1024*1024),
		path:      cleanPath,
	}

	// Read existing records to find current LSN
	if err := wal.readLSN(); err != nil {
		_ = file.Close()
		return nil, err
	}

	return wal, nil
}

// WALHasUncheckpointedRecords inspects path strictly read-only (os.O_RDONLY)
// and reports whether the WAL contains records after its latest checkpoint
// marker (or a torn/corrupted tail that requires read-write recovery).
// Absent, empty, or cleanly checkpointed WAL files return (false, nil).
func WALHasUncheckpointedRecords(path string, c cipher.AEAD) (bool, error) {
	cleanPath := filepath.Clean(path)
	if err := rejectStoragePathSymlinkComponents(filepath.Dir(cleanPath), "WAL directory"); err != nil {
		return false, err
	}
	info, statErr := storageFSOps.lstat(cleanPath)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return false, nil
		}
		return false, fmt.Errorf("failed to stat WAL file: %w", statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("WAL file must not be a symlink: %s", cleanPath)
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("WAL file must be a regular file: %s", cleanPath)
	}
	if info.Size() == 0 {
		return false, nil
	}

	// #nosec G304 -- Path is validated above.
	file, err := walOpenFile(cleanPath, os.O_RDONLY, 0)
	if err != nil {
		return false, fmt.Errorf("failed to open WAL read-only: %w", err)
	}
	defer file.Close()

	w := &WAL{
		file:   file,
		path:   cleanPath,
		cipher: c,
	}
	reader := bufio.NewReader(file)
	var headerBuf [walHeaderSize]byte
	var lastLSN, lastCheckpoint uint64
	for {
		record, _, err := w.readRecord(reader, headerBuf[:])
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			// Torn tail or corrupted record requires read-write recovery.
			return true, nil
		}
		lastLSN = record.LSN
		if record.Type == WALCheckpoint {
			lastCheckpoint = record.LSN
		}
	}
	return lastLSN > lastCheckpoint, nil
}

// readLSN scans the WAL file to find the last LSN
func (w *WAL) readLSN() error {
	if w.file == nil {
		return errors.New("WAL not open")
	}
	stat, err := w.file.Stat()
	if err != nil {
		return err
	}

	if stat.Size() == 0 {
		w.lsn = 0
		w.checkpoint = 0
		return nil
	}

	// Seek to beginning and read all records
	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}

	reader := bufio.NewReader(w.file)
	var lastLSN uint64
	var offset int64
	var headerBuf [walHeaderSize]byte // reusable header buffer across readRecord calls

	for {
		record, recordSize, err := w.readRecord(reader, headerBuf[:])
		if err != nil {
			if errors.Is(err, ErrWALCorrupted) {
				torn, tornErr := w.isTornWALTail(offset, stat.Size(), lastLSN)
				if tornErr != nil {
					return fmt.Errorf("WAL recovery failed at LSN %d: %w", lastLSN, tornErr)
				}
				if !torn {
					return fmt.Errorf("WAL recovery failed at LSN %d: %w", lastLSN, ErrWALCorrupted)
				}
				// A record torn by a crash mid-append was never acknowledged
				// (its fsync did not complete); drop it like a short tail.
				if err := w.file.Truncate(offset); err != nil {
					return fmt.Errorf("failed to truncate torn WAL tail: %w", err)
				}
				if err := w.file.Sync(); err != nil {
					return fmt.Errorf("failed to sync truncated WAL tail: %w", err)
				}
				break
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				if stat.Size() > offset {
					if err := w.file.Truncate(offset); err != nil {
						return fmt.Errorf("failed to truncate partial WAL tail: %w", err)
					}
					if err := w.file.Sync(); err != nil {
						return fmt.Errorf("failed to sync truncated WAL tail: %w", err)
					}
				}
				break
			}
			return fmt.Errorf("WAL recovery failed at offset %d: %w", offset, err)
		}
		offset += recordSize
		if !isKnownWALRecordType(record.Type) {
			return fmt.Errorf("%w: unknown WAL record type 0x%02x at offset %d", ErrInvalidWALRecord, uint8(record.Type), offset-recordSize)
		}
		if record.LSN == 0 {
			return fmt.Errorf("%w: zero WAL LSN at offset %d", ErrWALCorrupted, offset-recordSize)
		}
		if lastLSN != 0 && record.LSN != lastLSN+1 {
			return fmt.Errorf("%w: non-monotonic WAL LSN %d after %d at offset %d", ErrWALCorrupted, record.LSN, lastLSN, offset-recordSize)
		}
		lastLSN = record.LSN
		if record.Type == WALCheckpoint {
			w.checkpoint = record.LSN
		}
	}

	w.lsn = lastLSN

	// Seek to end for appending
	if _, err := w.file.Seek(0, 2); err != nil {
		return err
	}

	return nil
}

// maxTornWALTailBytes bounds how much of the WAL's end may be discarded as a
// torn tail. A crash can only tear the final, not-yet-fsynced append batch
// (the write buffer is 1 MiB, plus at most one record of up to
// walMaxRecordDataSize written around it), so corruption farther from the
// end is media damage to acknowledged records and must fail recovery instead.
const maxTornWALTailBytes = 4<<20 + walMaxRecordDataSize

// isTornWALTail reports whether a checksum failure at offset is a torn final
// append rather than corruption of acknowledged records: it must lie within
// maxTornWALTailBytes of the end, and no intact record may follow it. A valid
// record after the damage means records beyond it were written, so the
// damaged bytes cannot simply be dropped.
func (w *WAL) isTornWALTail(offset, size int64, lastLSN uint64) (bool, error) {
	remaining := size - offset
	if remaining <= 0 || remaining > maxTornWALTailBytes {
		return false, nil
	}
	tail := make([]byte, remaining)
	if _, err := w.file.Seek(offset, io.SeekStart); err != nil {
		return false, fmt.Errorf("failed to seek WAL tail: %w", err)
	}
	if _, err := io.ReadFull(w.file, tail); err != nil {
		return false, fmt.Errorf("failed to read WAL tail: %w", err)
	}
	// Every record is at least walHeaderSize+4 bytes, so a record following
	// the damage cannot carry an LSN beyond this bound.
	maxLSN := lastLSN + uint64(remaining/(walHeaderSize+4)) + 1
	for i := 1; i+walHeaderSize+4 <= len(tail); i++ {
		lsn := binary.LittleEndian.Uint64(tail[i : i+8])
		if lsn <= lastLSN || lsn > maxLSN {
			continue
		}
		dataLen, ok := walRecordDataLen(tail[i : i+walHeaderSize])
		if !ok {
			continue
		}
		end := i + walHeaderSize + dataLen
		if end+4 > len(tail) {
			continue
		}
		if crc32.ChecksumIEEE(tail[i:end]) == binary.LittleEndian.Uint32(tail[end:end+4]) {
			return false, nil
		}
	}
	return true, nil
}

// readRecord reads a single WAL record from the reader.
// header must be a walHeaderSize slice that is reused across calls to avoid per-record allocation.
func (w *WAL) readRecord(reader *bufio.Reader, header []byte) (*WALRecord, int64, error) {
	// Read header: [LSN:8][TxnID:8][Type:1][PageID:4][Offset:2][Length:2]
	if _, err := io.ReadFull(reader, header[:walHeaderSize]); err != nil {
		return nil, 0, err
	}

	record := &WALRecord{
		LSN:    binary.LittleEndian.Uint64(header[0:8]),
		TxnID:  binary.LittleEndian.Uint64(header[8:16]),
		Type:   WALRecordType(header[16]),
		PageID: binary.LittleEndian.Uint32(header[17:21]),
		Offset: binary.LittleEndian.Uint16(header[21:23]),
	}

	dataLen, ok := walRecordDataLen(header)
	if ok && header[16]&walLongRecordFlag != 0 {
		record.Type &^= walLongRecordFlag
		record.PageID = 0
	} else if !ok {
		// Not a long record: read it with the short length so the CRC
		// decides between a torn record and an unknown type.
		dataLen = int(binary.LittleEndian.Uint16(header[23:25]))
	}
	hasTimestamp := false
	if record.Type&walTimestampFlag != 0 && isKnownWALRecordType(record.Type&^walTimestampFlag) {
		hasTimestamp = true
		record.Type &^= walTimestampFlag
	}
	if dataLen > 0 {
		record.Data = make([]byte, dataLen)
		if _, err := io.ReadFull(reader, record.Data); err != nil {
			return nil, 0, err
		}
	}
	recordSize := int64(walHeaderSize + dataLen + 4)

	// Read and verify CRC (direct read avoids binary.Read reflection)
	var crcBuf [4]byte
	if _, err := io.ReadFull(reader, crcBuf[:]); err != nil {
		return nil, 0, err
	}
	storedCRC := binary.LittleEndian.Uint32(crcBuf[:])

	// Calculate CRC from header bytes + data directly (avoids re-encode allocation)
	crcHash := crc32.NewIEEE()
	_, _ = crcHash.Write(header[:walHeaderSize])
	if len(record.Data) > 0 {
		_, _ = crcHash.Write(record.Data)
	}
	calculatedCRC := crcHash.Sum32()

	if storedCRC != calculatedCRC {
		return nil, 0, ErrWALCorrupted
	}

	// Decrypt every record when encryption is configured. Empty control records
	// still carry a nonce and authentication tag so their header (including
	// transaction ID and record type) cannot be rewritten with only a new CRC.
	if w.cipher != nil {
		// Use header bytes as AAD, with the LSN zeroed to match the encrypt side
		// (the on-disk LSN is patched after encryption in the group-commit path).
		var aad [walHeaderSize]byte
		copy(aad[:], header[:walHeaderSize])
		zeroWALHeaderLSN(aad[:])
		decrypted, err := w.decryptData(record.Data, aad[:])
		if err != nil {
			return nil, 0, fmt.Errorf("%w: WAL record decryption failed at LSN %d: %v", ErrWALCorrupted, record.LSN, err)
		}
		record.Data = decrypted
	}
	if hasTimestamp {
		if len(record.Data) < 8 {
			return nil, 0, fmt.Errorf("%w: truncated timestamp payload at LSN %d", ErrInvalidWALRecord, record.LSN)
		}
		record.CommitTime = int64(binary.LittleEndian.Uint64(record.Data[:8])) // #nosec G115 -- UnixNano bit pattern preserved round-trip.
		if len(record.Data) == 8 {
			record.Data = nil
		} else {
			record.Data = record.Data[8:]
		}
	}

	return record, recordSize, nil
}

// Append adds a record to the WAL.
// When group commit is enabled, the record is written without an immediate sync
// and the caller blocks until the next batch sync.
func (w *WAL) Append(record *WALRecord) error {
	if err := validateRecordSize(record); err != nil {
		return err
	}
	w.groupCommitMu.Lock()
	groupCommitEnabled := w.groupCommitEnabled
	w.groupCommitMu.Unlock()
	if groupCommitEnabled {
		return w.groupCommitAppend(record)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.appendInternal(record, true)
}

// AppendWithoutSync adds a record without syncing (for group commit)
func (w *WAL) AppendWithoutSync(record *WALRecord) error {
	if err := validateRecordSize(record); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.appendInternal(record, false)
}

// AppendBatchWithoutSync appends multiple records under a single lock
// acquisition without syncing. This dramatically reduces mutex contention
// when a transaction produces many WAL records.
func (w *WAL) AppendBatchWithoutSync(records []*WALRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, r := range records {
		if err := validateEncryptedRecordSize(r, w.cipher); err != nil {
			return err
		}
	}
	for _, r := range records {
		if err := w.appendInternal(r, false); err != nil {
			return err
		}
	}
	return nil
}

// AppendBatch appends multiple records.  It pre-formats the batch into a
// single byte slice outside the lock so the critical section is reduced to
// one bufio.Writer.Write call plus an LSN bump.  This cuts lock hold time
// by ~2-3x for the common two-record transaction compared with calling
// appendInternal repeatedly inside the lock.
func (w *WAL) AppendBatch(records []*WALRecord) error {
	wait, err := w.AppendBatchDeferred(records)
	if err != nil {
		return err
	}
	return wait()
}

// AppendBatchDeferred writes records like AppendBatch but returns before
// they are durable: wait blocks until they are (what AppendBatch would
// have waited for) and must be called before the commit is acknowledged.
// A commit appends under its locks and waits after releasing them, so
// commits touching the same rows do not queue behind each other's fsync.
// The log keeps records in append order and a failed sync fails it for
// good (failure), so a commit that saw another's rows is durable only if
// that one is.
func (w *WAL) AppendBatchDeferred(records []*WALRecord) (wait func() error, err error) {
	for _, r := range records {
		if err := validateRecordSize(r); err != nil {
			return nil, err
		}
	}
	w.mu.Lock()
	cipherSnapshot := w.cipher
	w.mu.Unlock()

	// Fast path: ≤2 records, no encryption, total size fits in pooled buffer.
	// Uses a sync.Pool buffer to avoid per-call heap escape from local arrays
	// passed to bufio.Writer.Write (which would allocate 2 KB on every call).
	if cipherSnapshot == nil && len(records) <= 2 && batchRecordsFitPooledBuffer(records) {
		bp := walBatchBufPool.Get().(*[]byte)
		batchBuf := *bp
		var lsnOffs [2]int
		var dataLens [2]int
		totalSize := 0
		for i, r := range records {
			dataLen := walRecordPlainLen(r)
			lsnOffs[i] = totalSize
			dataLens[i] = dataLen
			_ = writeRecordHeader(batchBuf[totalSize:], &WALRecord{
				TxnID: r.TxnID, Type: r.Type, PageID: r.PageID, Offset: r.Offset, CommitTime: r.CommitTime,
			}, dataLen)
			payloadOff := totalSize + walHeaderSize
			if r.CommitTime != 0 {
				binary.LittleEndian.PutUint64(batchBuf[payloadOff:payloadOff+8], uint64(r.CommitTime)) // #nosec G115 -- UnixNano bit pattern preserved round-trip.
				copy(batchBuf[payloadOff+8:], r.Data)
			} else {
				copy(batchBuf[payloadOff:], r.Data)
			}
			// CRC is computed once under the lock, after the LSN is patched;
			// computing it here (with LSN=0) would just be discarded work.
			totalSize += walHeaderSize + dataLen + 4
		}
		// batchRecordsFitPooledBuffer already proved totalSize fits batchBuf.
		w.mu.Lock()
		if w.file == nil || w.failure != nil {
			err := w.failure
			if w.file == nil {
				err = ErrWALClosed
			}
			w.mu.Unlock()
			walBatchBufPool.Put(bp)
			return nil, err
		}
		lsn := w.lsn
		for i := range records {
			lsn++
			binary.LittleEndian.PutUint64(batchBuf[lsnOffs[i]:], lsn)
			crcOff := lsnOffs[i] + walHeaderSize + dataLens[i]
			crcHash := crc32.ChecksumIEEE(batchBuf[lsnOffs[i] : lsnOffs[i]+walHeaderSize])
			if dataLens[i] > 0 {
				crcHash = crc32.Update(crcHash, crc32.IEEETable, batchBuf[lsnOffs[i]+walHeaderSize:crcOff])
			}
			binary.LittleEndian.PutUint32(batchBuf[crcOff:], crcHash)
		}
		if err := writeWALFull(w.bufWriter, batchBuf[:totalSize]); err != nil {
			err = w.failLocked(err)
			w.mu.Unlock()
			walBatchBufPool.Put(bp)
			return nil, err
		}
		w.lsn = lsn
		w.mu.Unlock()
		walBatchBufPool.Put(bp)
		return w.batchDurability(), nil
	}

	formatted, lsnOffsets, err := w.formatBatch(records, cipherSnapshot)
	if err != nil {
		return nil, err
	}

	w.mu.Lock()
	if w.file == nil || w.failure != nil {
		err := w.failure
		if w.file == nil {
			err = ErrWALClosed
		}
		w.mu.Unlock()
		return nil, err
	}
	lsn := w.lsn
	for _, off := range lsnOffsets {
		lsn++
		binary.LittleEndian.PutUint64(formatted[off:], lsn)
	}
	for off := 0; off < len(formatted); {
		dataLen, _ := walRecordDataLen(formatted[off : off+walHeaderSize]) // written by formatBatch
		crcOff := off + walHeaderSize + dataLen
		crcHash := crc32.ChecksumIEEE(formatted[off : off+walHeaderSize])
		if dataLen > 0 {
			crcHash = crc32.Update(crcHash, crc32.IEEETable, formatted[off+walHeaderSize:crcOff])
		}
		binary.LittleEndian.PutUint32(formatted[crcOff:], crcHash)
		off = crcOff + 4
	}
	if err := writeWALFull(w.bufWriter, formatted); err != nil {
		err = w.failLocked(err)
		w.mu.Unlock()
		return nil, err
	}
	w.lsn = lsn
	w.mu.Unlock()
	return w.batchDurability(), nil
}

// walStreamChunk is how many formatted bytes AppendStreamDeferred holds
// before writing them.
const walStreamChunk = 1 << 20

// AppendStreamDeferred appends the records produce emits, in order, as one
// contiguous batch like AppendBatchDeferred, but formats and writes them a
// chunk at a time under the WAL lock: a large transaction's records were
// all built as WALRecords and then formatted into one buffer (700 MB for a
// 1M row commit). emit copies the record before it returns, so produce may
// reuse its data buffer. produce runs under the WAL lock and must not call
// the WAL. An emitted record that fails validation before anything was
// written fails the call alone; a failure after a chunk was written fails
// the WAL (the batch is half written).
func (w *WAL) AppendStreamDeferred(produce func(emit func(*WALRecord) error) error) (wait func() error, err error) {
	w.mu.Lock()
	if w.file == nil || w.failure != nil {
		err := w.failure
		if w.file == nil {
			err = ErrWALClosed
		}
		w.mu.Unlock()
		return nil, err
	}
	c := w.cipher
	lsn := w.lsn
	written := false
	buf := make([]byte, 0, walStreamChunk+64*1024)
	var offs []int
	flush := func() error {
		for _, off := range offs {
			lsn++
			binary.LittleEndian.PutUint64(buf[off:], lsn)
			dataLen, _ := walRecordDataLen(buf[off : off+walHeaderSize])
			crcOff := off + walHeaderSize + dataLen
			crcHash := crc32.ChecksumIEEE(buf[off : off+walHeaderSize])
			if dataLen > 0 {
				crcHash = crc32.Update(crcHash, crc32.IEEETable, buf[off+walHeaderSize:crcOff])
			}
			binary.LittleEndian.PutUint32(buf[crcOff:], crcHash)
		}
		if len(buf) > 0 {
			written = true
			if err := writeWALFull(w.bufWriter, buf); err != nil {
				return err
			}
		}
		buf, offs = buf[:0], offs[:0]
		return nil
	}
	emit := func(r *WALRecord) error {
		if err := validateRecordSize(r); err != nil {
			return err
		}
		data := walRecordPayload(r)
		if c != nil {
			// As formatBatch: the AAD is the on-disk header with LSN 0.
			var headerAAD [walHeaderSize]byte
			cipherLen, err := encryptedRecordDataLen(len(data), c)
			if err != nil {
				return err
			}
			_ = writeRecordHeader(headerAAD[:], r, cipherLen)
			zeroWALHeaderLSN(headerAAD[:])
			enc, err := encryptDataWithCipher(c, data, headerAAD[:])
			if err != nil {
				return err
			}
			data = enc
		}
		off := len(buf)
		size := walHeaderSize + len(data) + 4
		buf = append(buf, make([]byte, size)...)
		_ = writeRecordHeader(buf[off:], &WALRecord{
			LSN: 0, TxnID: r.TxnID, Type: r.Type, PageID: r.PageID, Offset: r.Offset, CommitTime: r.CommitTime,
		}, len(data))
		copy(buf[off+walHeaderSize:], data)
		offs = append(offs, off)
		if len(buf) >= walStreamChunk {
			return flush()
		}
		return nil
	}
	err = produce(emit)
	if err == nil {
		err = flush()
	}
	if err != nil {
		if written {
			err = w.failLocked(err)
		}
		w.mu.Unlock()
		return nil, err
	}
	w.lsn = lsn
	w.mu.Unlock()
	return w.batchDurability(), nil
}

// batchDurability returns the wait for AppendBatch's post-write durability.
// It mirrors groupCommitAppend so the batch commit path (used by the txn
// manager for WALCommit/WALUpdateCommit) is as durable as the single-record
// path: without group commit the wait fsyncs; with group commit it registers
// for the batch fsync now (a leader sync may start at once) and the wait
// blocks until that fsync completes. SyncOff (no interval, no batch size)
// waits for nothing. Must be called AFTER w.mu is released and the records
// are already in w.bufWriter.
func (w *WAL) batchDurability() func() error {
	w.groupCommitMu.Lock()
	if !w.groupCommitEnabled {
		w.groupCommitMu.Unlock()
		return w.Sync
	}
	if w.syncInterval <= 0 && w.batchSize <= 0 && !w.adaptiveSync {
		w.groupCommitMu.Unlock()
		return noDurabilityWait // SyncOff: do not wait for a background sync
	}

	done := make(chan error, 1)
	w.pendingSyncs = append(w.pendingSyncs, done)
	w.startSyncLeaderLocked()
	if w.batchSize > 0 && len(w.pendingSyncs) >= w.batchSize {
		w.groupCommitMu.Unlock()
		_ = w.flushPendingLocked()
	} else {
		w.groupCommitMu.Unlock()
	}

	return func() error {
		if err := <-done; err != nil {
			return fmt.Errorf("group commit failed: %w", err)
		}
		return nil
	}
}

func noDurabilityWait() error { return nil }

// formatBatch serialises records into a contiguous byte slice.  LSN and CRC
// fields are left as zeroes; the caller must patch the LSNs and then compute
// the CRCs before writing.  The second return value contains the offsets of
// each LSN field so they can be patched efficiently.
func (w *WAL) formatBatch(records []*WALRecord, c cipher.AEAD) ([]byte, []int, error) {
	totalSize := 0
	encrypted := make([][]byte, len(records))
	for i, r := range records {
		data := walRecordPayload(r)
		if c != nil {
			// The AAD header must match the header stored on disk and used as the
			// AAD on read: use the on-disk (ciphertext) data length, and zero the
			// LSN — in the group-commit path the on-disk LSN is written as 0 and
			// patched under lock *after* encryption, so the LSN cannot be part of
			// the authenticated header. CRC still covers the LSN's integrity.
			var headerAAD [walHeaderSize]byte
			cipherLen, err := encryptedRecordDataLen(len(data), c)
			if err != nil {
				return nil, nil, err
			}
			_ = writeRecordHeader(headerAAD[:], r, cipherLen)
			zeroWALHeaderLSN(headerAAD[:])
			enc, err := encryptDataWithCipher(c, data, headerAAD[:])
			if err != nil {
				return nil, nil, err
			}
			data = enc
			encrypted[i] = data
		} else if r.CommitTime != 0 {
			encrypted[i] = data
		}
		totalSize += walHeaderSize + len(data) + 4
	}

	buf := make([]byte, totalSize)
	offset := 0
	lsnOffsets := make([]int, 0, len(records))

	for i, r := range records {
		data := r.Data
		if encrypted[i] != nil {
			data = encrypted[i]
		}

		lsnOffsets = append(lsnOffsets, offset)
		// Header with LSN=0 – patched under lock.
		_ = writeRecordHeader(buf[offset:], &WALRecord{
			LSN: 0, TxnID: r.TxnID, Type: r.Type, PageID: r.PageID, Offset: r.Offset, CommitTime: r.CommitTime,
		}, len(data))
		copy(buf[offset+walHeaderSize:], data)

		// CRC bytes are left zero here; the caller computes them under the
		// lock after patching the LSNs (they would otherwise be computed
		// twice, once with LSN=0 and again after the patch).
		offset += walHeaderSize + len(data) + 4
	}

	return buf, lsnOffsets, nil
}

func validateRecordSize(record *WALRecord) error {
	if record == nil {
		return ErrInvalidWALRecord
	}
	if !isKnownWALRecordType(record.Type) {
		return fmt.Errorf("%w: unknown WAL record type 0x%02x", ErrInvalidWALRecord, uint8(record.Type))
	}
	if walRecordPlainLen(record) > walMaxRecordDataSize {
		return fmt.Errorf("WAL record data size (%d bytes) exceeds maximum (%d bytes)",
			walRecordPlainLen(record), walMaxRecordDataSize)
	}
	return nil
}

func encryptedRecordDataLen(dataLen int, c cipher.AEAD) (int, error) {
	if dataLen < 0 {
		return 0, fmt.Errorf("WAL record data size (%d bytes) is invalid", dataLen)
	}
	if dataLen > walMaxRecordDataSize {
		return 0, fmt.Errorf("WAL record data size (%d bytes) exceeds maximum (%d bytes)",
			dataLen, walMaxRecordDataSize)
	}
	if c == nil {
		return dataLen, nil
	}
	overhead := c.NonceSize() + c.Overhead()
	if dataLen > walMaxRecordDataSize-overhead {
		return 0, fmt.Errorf("encrypted WAL record data size (%d bytes) exceeds maximum (%d bytes)",
			dataLen+overhead, walMaxRecordDataSize)
	}
	return dataLen + overhead, nil
}

func validateEncryptedRecordSize(record *WALRecord, c cipher.AEAD) error {
	if err := validateRecordSize(record); err != nil {
		return err
	}
	_, err := encryptedRecordDataLen(walRecordPlainLen(record), c)
	return err
}

func isKnownWALRecordType(recordType WALRecordType) bool {
	switch recordType {
	case WALInsert, WALUpdate, WALDelete, WALCommit, WALRollback, WALCheckpoint, WALUpdateCommit:
		return true
	default:
		return false
	}
}

func batchRecordsFitPooledBuffer(records []*WALRecord) bool {
	totalSize := 0
	for _, r := range records {
		totalSize += walHeaderSize + walRecordPlainLen(r) + 4
	}
	return totalSize <= walBatchBufferSize
}

// appendInternal is the internal append implementation
func (w *WAL) appendInternal(record *WALRecord, sync bool) error {
	if w.file == nil {
		return ErrWALClosed
	}
	if w.failure != nil {
		return w.failure
	}
	if err := validateEncryptedRecordSize(record, w.cipher); err != nil {
		return err
	}

	originalLSN := record.LSN
	originalData := record.Data
	assignedLSN := false
	defer func() {
		record.Data = originalData
		if !assignedLSN {
			record.LSN = originalLSN
		}
	}()

	newLSN := w.lsn + 1
	record.LSN = newLSN
	if record.CommitTime != 0 {
		record.Data = walRecordPayload(record)
	}

	// Encrypt every record when a cipher is configured, including zero-length
	// commit/rollback/checkpoint records whose headers control recovery.
	if w.cipher != nil {
		// Match the read-side AAD: on-disk (ciphertext) data length and a zeroed
		// LSN (see formatBatch and decode for why the LSN is excluded).
		var headerAAD [walHeaderSize]byte
		cipherLen, _ := encryptedRecordDataLen(len(record.Data), w.cipher)
		_ = writeRecordHeader(headerAAD[:], record, cipherLen)
		zeroWALHeaderLSN(headerAAD[:])

		encrypted, err := w.encryptData(record.Data, headerAAD[:])
		if err != nil {
			return err
		}
		record.Data = encrypted
	}

	// Write record header and data directly to bufWriter, avoiding the
	// intermediate allocation from encodeRecord. CRC is computed incrementally.
	// Use the reusable appendBuf so the arrays don't escape to heap.
	dataLen := len(record.Data)
	buf := w.appendBuf[:]
	_ = writeRecordHeader(buf[:walHeaderSize], record, dataLen)
	crcHash := crc32.ChecksumIEEE(buf[:walHeaderSize])
	if err := writeWALFull(w.bufWriter, buf[:walHeaderSize]); err != nil {
		return err
	}

	if dataLen > 0 {
		crcHash = crc32.Update(crcHash, crc32.IEEETable, record.Data)
		if err := writeWALFull(w.bufWriter, record.Data); err != nil {
			return err
		}
	}

	// Write CRC (direct encoding avoids binary.Write reflection)
	binary.LittleEndian.PutUint32(buf[walHeaderSize:walHeaderSize+4], crcHash)
	if err := writeWALFull(w.bufWriter, buf[walHeaderSize:walHeaderSize+4]); err != nil {
		return err
	}

	// Only update LSN after successful write
	w.lsn = newLSN
	assignedLSN = true

	// Sync if requested (for commit records or explicit sync)
	if sync {
		if err := w.bufWriter.Flush(); err != nil {
			return w.failLocked(err)
		}
		if err := w.file.Sync(); err != nil {
			return w.failLocked(err)
		}
	}

	return nil
}

// Sync flushes the buffer and syncs to disk
func (w *WAL) Sync() error {
	pending := w.popPendingSyncs()

	w.mu.Lock()
	var syncErr error
	if w.file == nil {
		syncErr = ErrWALClosed
	} else if w.failure != nil {
		syncErr = w.failure
	} else if err := w.bufWriter.Flush(); err != nil {
		syncErr = w.failLocked(err)
	} else if err := w.file.Sync(); err != nil {
		syncErr = w.failLocked(err)
	}
	w.mu.Unlock()

	signalPendingSyncs(pending, syncErr)
	return syncErr
}

// EnableGroupCommit turns on group commit batching. Append calls block until
// the next periodic or batch-size-triggered sync. AppendWithoutSync is
// unaffected. Sync() forces an immediate sync of pending records.
//
// interval is the maximum time a caller waits before being synced.
// If interval <= 0, callers never wait for a background sync; they rely on
// explicit Sync() or Close().
//
// batchSize is the number of pending Append calls that trigger an immediate
// sync. If batchSize <= 0, only the ticker (or explicit Sync/close) triggers
// a sync.
func (w *WAL) EnableGroupCommit(batchSize int, interval time.Duration) {
	w.enableGroupCommit(batchSize, interval, false)
}

func (w *WAL) enableGroupCommit(batchSize int, interval time.Duration, adaptive bool) {
	w.groupCommitMu.Lock()
	defer w.groupCommitMu.Unlock()
	if w.stopGC != nil {
		close(w.stopGC)
		w.stopGC = nil
	}
	w.adaptiveSync = adaptive
	w.groupCommitEnabled = true
	w.batchSize = batchSize
	w.syncInterval = interval
	// Appends that registered as pending syncs under the previous
	// configuration are waiting on the flush mechanisms this reconfiguration
	// is about to dismantle or replace (groupCommitLoop returns without
	// flushing on <-stop, and a SyncOff configuration has no flush trigger at
	// all). Flush them across the boundary so no registered waiter is
	// abandoned — the same obligation DisableGroupCommit already honors.
	if len(w.pendingSyncs) > 0 {
		// flushPendingLocked acquires groupCommitMu itself, so release first.
		w.groupCommitMu.Unlock()
		_ = w.flushPendingLocked()
		w.groupCommitMu.Lock()
	}
	if interval > 0 {
		stop := make(chan struct{})
		w.stopGC = stop
		go w.groupCommitLoop(interval, stop)
	}
}

// DisableGroupCommit turns off group commit and flushes any pending records.
func (w *WAL) DisableGroupCommit() {
	w.groupCommitMu.Lock()
	defer w.groupCommitMu.Unlock()
	if !w.groupCommitEnabled {
		return
	}
	w.groupCommitEnabled = false
	w.adaptiveSync = false
	// flushPendingLocked acquires groupCommitMu itself, so release first.
	w.groupCommitMu.Unlock()
	_ = w.flushPendingLocked()
	w.groupCommitMu.Lock()
	if w.stopGC != nil {
		close(w.stopGC)
		w.stopGC = nil
	}
}

// groupCommitAppend writes the record without sync and blocks until the next
// batch sync. Must NOT be called while holding w.mu.
func (w *WAL) groupCommitAppend(record *WALRecord) error {
	w.groupCommitMu.Lock()
	if !w.groupCommitEnabled {
		w.groupCommitMu.Unlock()
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.appendInternal(record, true)
	}

	// Write record without syncing
	w.mu.Lock()
	err := w.appendInternal(record, false)
	w.mu.Unlock()
	if err != nil {
		w.groupCommitMu.Unlock()
		return err
	}

	// SyncOff mode: don't wait for background sync
	if w.syncInterval <= 0 && w.batchSize <= 0 && !w.adaptiveSync {
		w.groupCommitMu.Unlock()
		return nil
	}

	done := make(chan error, 1)
	w.pendingSyncs = append(w.pendingSyncs, done)
	w.startSyncLeaderLocked()

	// Trigger immediate sync if batch is full
	if w.batchSize > 0 && len(w.pendingSyncs) >= w.batchSize {
		w.groupCommitMu.Unlock()
		_ = w.flushPendingLocked()
		if err := <-done; err != nil {
			return fmt.Errorf("group commit failed: %w", err)
		}
		return nil
	}

	w.groupCommitMu.Unlock()

	// Wait for sync result
	if err := <-done; err != nil {
		return fmt.Errorf("group commit failed: %w", err)
	}
	return nil
}

// flushPendingLocked syncs the WAL and signals all pending callers.
// It acquires w.groupCommitMu internally so callers need not hold it
// across the long fsync critical section.
func (w *WAL) flushPendingLocked() error {
	pending := w.popPendingSyncs()

	w.fileMu.RLock()
	var flushErr error
	var file walFile
	w.mu.Lock()
	switch {
	case w.file == nil:
		flushErr = ErrWALClosed
	case w.failure != nil:
		flushErr = w.failure
	default:
		if err := w.bufWriter.Flush(); err != nil {
			flushErr = w.failLocked(fmt.Errorf("WAL flush: %w", err))
		} else {
			file = w.file
		}
	}
	w.mu.Unlock()

	if file != nil && flushErr == nil {
		if err := file.Sync(); err != nil {
			w.mu.Lock()
			if w.file == nil {
				flushErr = ErrWALClosed
			} else if w.file == file {
				flushErr = w.failLocked(fmt.Errorf("WAL sync: %w", err))
			}
			w.mu.Unlock()
		}
	}
	w.fileMu.RUnlock()

	signalPendingSyncs(pending, flushErr)
	return flushErr
}

func (w *WAL) popPendingSyncs() []chan error {
	w.groupCommitMu.Lock()
	pending := append([]chan error(nil), w.pendingSyncs...)
	clear(w.pendingSyncs)
	w.pendingSyncs = w.pendingSyncs[:0]
	w.groupCommitMu.Unlock()
	return pending
}

func signalPendingSyncs(pending []chan error, syncErr error) {
	for _, done := range pending {
		done <- syncErr
	}
}

// EnableAdaptiveGroupCommit turns on leader-based group commit: an Append
// that finds no sync running starts one at once, and Appends arriving while
// it runs wait for the next sync, which covers all of them. Every Append
// still returns only after its record is fsynced, but a lone writer does
// not wait for a timer (the ticker mode, EnableGroupCommit with an
// interval, made every autocommit write wait for it: 5 ms each), and
// concurrent writers share fsyncs.
func (w *WAL) EnableAdaptiveGroupCommit() {
	w.enableGroupCommit(0, 0, true)
}

// AdaptiveGroupCommit reports whether leader-based group commit is on.
func (w *WAL) AdaptiveGroupCommit() bool {
	w.groupCommitMu.Lock()
	defer w.groupCommitMu.Unlock()
	return w.adaptiveSync
}

// startSyncLeaderLocked starts a sync goroutine unless one is running.
// Called with groupCommitMu held after registering a waiter.
func (w *WAL) startSyncLeaderLocked() {
	if !w.adaptiveSync || w.syncLeader {
		return
	}
	w.syncLeader = true
	go w.syncRounds()
}

// syncRounds syncs the WAL until no waiter is left: each round covers the
// records of every waiter registered before it started.
func (w *WAL) syncRounds() {
	for {
		_ = w.flushPendingLocked()
		w.groupCommitMu.Lock()
		if len(w.pendingSyncs) == 0 {
			w.syncLeader = false
			w.groupCommitMu.Unlock()
			return
		}
		w.groupCommitMu.Unlock()
	}
}

// groupCommitLoop runs a ticker that periodically syncs pending records.
func (w *WAL) groupCommitLoop(interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			_ = w.flushPendingLocked()
		}
	}
}

// writeRecordHeader serializes the fixed-size WAL record header into dst[:walHeaderSize].
// dataLen carries the length of the (possibly encrypted) payload that will follow the header.
// zeroWALHeaderLSN clears the 8-byte LSN field at the start of a WAL record
// header so it can be used as encryption AAD consistently on both the write and
// read sides (the LSN is patched on disk after encryption in the group-commit
// path, so it must not be authenticated by GCM; CRC still covers it).
func zeroWALHeaderLSN(header []byte) {
	if len(header) >= 8 {
		binary.LittleEndian.PutUint64(header[0:8], 0)
	}
}

func writeRecordHeader(dst []byte, record *WALRecord, dataLen int) error {
	typeByte := byte(record.Type)
	if record.CommitTime != 0 {
		typeByte |= walTimestampFlag
	}
	if dataLen > walShortLengthMax {
		if record.PageID != 0 || record.Offset != 0 {
			return fmt.Errorf("WAL page record data length %d exceeds %d bytes", dataLen, walShortLengthMax)
		}
		if dataLen > walMaxRecordDataSize {
			return fmt.Errorf("WAL record data length %d exceeds maximum (%d bytes)", dataLen, walMaxRecordDataSize)
		}
		binary.LittleEndian.PutUint64(dst[0:8], record.LSN)
		binary.LittleEndian.PutUint64(dst[8:16], record.TxnID)
		dst[16] = typeByte | walLongRecordFlag
		binary.LittleEndian.PutUint32(dst[17:21], uint32(dataLen)) // #nosec G115 -- bounded by walMaxRecordDataSize
		binary.LittleEndian.PutUint16(dst[21:23], 0)
		binary.LittleEndian.PutUint16(dst[23:25], 0)
		return nil
	}
	dataLen16, err := checkedUint16(dataLen, "WAL record data length")
	if err != nil {
		return err
	}
	binary.LittleEndian.PutUint64(dst[0:8], record.LSN)
	binary.LittleEndian.PutUint64(dst[8:16], record.TxnID)
	dst[16] = typeByte
	binary.LittleEndian.PutUint32(dst[17:21], record.PageID)
	binary.LittleEndian.PutUint16(dst[21:23], record.Offset)
	binary.LittleEndian.PutUint16(dst[23:25], dataLen16)
	return nil
}

// walRecordDataLen returns the payload length a record header declares, in
// either length encoding, and false for a header no writer produces.
func walRecordDataLen(header []byte) (int, bool) {
	if header[16]&walLongRecordFlag == 0 {
		return int(binary.LittleEndian.Uint16(header[23:25])), true
	}
	n := binary.LittleEndian.Uint32(header[17:21])
	if n <= walShortLengthMax || n > walMaxRecordDataSize ||
		binary.LittleEndian.Uint16(header[21:23]) != 0 || binary.LittleEndian.Uint16(header[23:25]) != 0 {
		return 0, false
	}
	return int(n), true
}

// Checkpoint flushes dirty pages to main DB file and truncates WAL
func (w *WAL) Checkpoint(bp *BufferPool) error {
	if bp == nil {
		return ErrInvalidWALRecoveryTarget
	}
	if err := w.flushPendingLocked(); err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	// The initial flush releases mu while syncing. A concurrent append or close
	// may have changed the writer or file before this final critical section.
	if w.file == nil {
		return ErrWALClosed
	}

	// 1. Flush + fsync the old bufWriter at its CURRENT position, making every
	// appended record durable BEFORE anything is truncated. Truncating first
	// (the previous order) destroyed the head of any buffered transaction whose
	// records straddled the bufio buffer: bufio may already have auto-flushed
	// the head to the file, so truncate(0) erased it while the buffered tail
	// was then rewritten at position 0 — a torn, self-inconsistent record
	// stream. New appends are blocked by w.mu for the whole checkpoint.
	// Flush again under the final lock to include appends made during the
	// initial sync, and keep the buffer stable through truncation.
	if w.failure != nil {
		return w.failure
	}
	if err := w.bufWriter.Flush(); err != nil {
		return w.failLocked(fmt.Errorf("WAL pre-checkpoint flush: %w", err))
	}
	if err := w.file.Sync(); err != nil {
		return w.failLocked(fmt.Errorf("WAL pre-checkpoint sync: %w", err))
	}

	// 2. Flush dirty pages from buffer pool (incremental — skips clean pages
	// and does not hold bp.mu during I/O, reducing contention). After this,
	// the page effects of every record made durable in step 1 are persisted in
	// the main DB file, so those WAL records are no longer needed for recovery.
	if err := flushConsistentImage(bp); err != nil {
		return w.imageFailure(err)
	}
	// The image is durable from here: a failure below is ErrImageCommitted.
	committed := func(err error) error { return fmt.Errorf("%w: %w", ErrImageCommitted, err) }

	// 3. Archive the retiring WAL segment (when WAL archiving is configured)
	// before truncating. If archiving fails, refuse to truncate so committed
	// WAL history is preserved.
	if w.archiveDir != "" {
		end, err := w.file.Seek(0, io.SeekEnd)
		if err != nil {
			return committed(err)
		}
		if err := w.archiveSegmentLocked(end); err != nil {
			return committed(err)
		}
	}

	// 4. Truncate the WAL file and start clean with a fresh bufWriter at
	// position 0. New writes after this point are blocked by w.mu and will go
	// into the new bufWriter.
	if err := checkpointTestStep(w.path, "wal-truncate"); err != nil {
		return committed(err)
	}
	if err := w.file.Truncate(0); err != nil {
		return committed(err)
	}
	if _, err := w.file.Seek(0, 0); err != nil {
		// Truncate does not move the cursor. Restore EOF so a later append
		// cannot leave a hole at the old log position after this seek fails.
		if _, restoreErr := w.file.Seek(0, io.SeekEnd); restoreErr != nil {
			return committed(errors.Join(err, fmt.Errorf("failed to restore WAL append position: %w", restoreErr)))
		}
		return committed(err)
	}
	w.bufWriter = bufio.NewWriterSize(w.file, 1024*1024)

	// 4. Write the checkpoint through the normal append path so encrypted
	// control records receive the same AEAD authentication as data records.
	checkpointRecord := &WALRecord{Type: WALCheckpoint}
	if err := w.appendInternal(checkpointRecord, true); err != nil {
		return committed(err)
	}
	w.checkpoint = checkpointRecord.LSN
	w.truncations++

	return nil
}

// WALMark is a position in the log: the records written before it end at
// Offset.
type WALMark struct {
	Offset      int64
	truncations uint64
}

// Mark returns the log's current end. Callers make sure no write is half
// logged (the engine holds its flush lock exclusively).
func (w *WAL) Mark() (WALMark, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return WALMark{}, ErrWALClosed
	}
	if w.failure != nil {
		return WALMark{}, w.failure
	}
	if err := w.bufWriter.Flush(); err != nil {
		return WALMark{}, w.failLocked(fmt.Errorf("WAL flush: %w", err))
	}
	off, err := w.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return WALMark{}, err
	}
	return WALMark{Offset: off, truncations: w.truncations}, nil
}

// CheckpointBefore is a checkpoint that keeps the records written after
// mark. The caller flushed every tree after taking mark while commits went
// on, so the data file holds every record before mark and possibly some
// after it; replay is idempotent, so the records after mark stay in the
// log. Checkpoint, which drops the whole log, needs commits held back for
// the whole flush (4 to 9 s per 2 million rows, every few minutes).
//
// It flushes and syncs the log, writes the dirty pages, ends the rollback
// journal's epoch, and only then replaces the log with its tail (written
// to a temporary file, synced and renamed over the log), so a crash at any
// point leaves a data file and a log that recover every commit. If the log
// was cut since mark it only makes the data file durable.
func (w *WAL) CheckpointBefore(bp *BufferPool, mark WALMark) error {
	if bp == nil {
		return ErrInvalidWALRecoveryTarget
	}
	if err := w.flushPendingLocked(); err != nil {
		return err
	}
	w.fileMu.Lock()
	defer w.fileMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return ErrWALClosed
	}
	if w.failure != nil {
		return w.failure
	}
	if err := w.bufWriter.Flush(); err != nil {
		return w.failLocked(fmt.Errorf("WAL pre-checkpoint flush: %w", err))
	}
	if err := w.file.Sync(); err != nil {
		return w.failLocked(fmt.Errorf("WAL pre-checkpoint sync: %w", err))
	}
	if err := flushConsistentImage(bp); err != nil {
		return w.imageFailure(err)
	}
	if mark.truncations != w.truncations || mark.Offset <= 0 {
		return nil
	}
	end, err := w.file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if mark.Offset > end {
		return fmt.Errorf("WAL mark %d past the log's end %d", mark.Offset, end)
	}
	if w.archiveDir != "" {
		if err := w.archiveSegmentLocked(mark.Offset); err != nil {
			return fmt.Errorf("archive WAL segment before checkpoint: %w", err)
		}
	}

	tmpPath := w.path + ".tail"
	// #nosec G304 -- derived from the validated WAL path.
	tmp, err := walOpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("create WAL tail: %w", err)
	}
	fail := func(err error) error {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := w.file.Seek(mark.Offset, io.SeekStart); err != nil {
		return fail(err)
	}
	if _, err := io.CopyN(tmp, w.file, end-mark.Offset); err != nil {
		_, _ = w.file.Seek(0, io.SeekEnd)
		return fail(fmt.Errorf("copy WAL tail: %w", err))
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return fail(err)
	}
	if err := tmp.Sync(); err != nil {
		return fail(fmt.Errorf("sync WAL tail: %w", err))
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close WAL tail: %w", err)
	}
	// Both files are closed for the rename (Windows refuses to replace an
	// open file), and the log is reopened afterwards: the tail if the rename
	// happened, else the untouched log.
	_ = w.file.Close()
	w.file = nil
	renameErr := os.Rename(tmpPath, w.path)
	if renameErr == nil {
		w.truncations++
		renameErr = syncDir(filepath.Dir(w.path))
	} else {
		_ = os.Remove(tmpPath)
	}
	// #nosec G304 -- the validated WAL path.
	f, err := walOpenFile(w.path, os.O_RDWR, 0600)
	if err != nil {
		return errors.Join(renameErr, w.failLocked(fmt.Errorf("reopen WAL: %w", err)))
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return errors.Join(renameErr, w.failLocked(fmt.Errorf("reopen WAL: %w", err)))
	}
	w.file = f
	w.bufWriter = bufio.NewWriterSize(f, 1024*1024)
	if renameErr != nil {
		return fmt.Errorf("replace WAL with its tail: %w", renameErr)
	}
	return nil
}

// Recover replays WAL records after a crash.  Physical records (PageID > 0)
// Recover replays all committed transactions from the WAL into bp.
// Physical records (PageID != 0) are applied directly to the buffer pool;
// logical records (PageID == 0) are buffered in w.replayOps for catalog-level
// replay after catalog init.
func (w *WAL) Recover(bp *BufferPool) error {
	return w.RecoverWithBounds(bp, 0, time.Time{})
}

// RecoverUpTo replays committed transactions from the WAL whose commit LSN is
// at most maxLSN (when maxLSN == 0, all committed transactions are replayed).
// This enables LSN-targeted point-in-time recovery (PITR).
func (w *WAL) RecoverUpTo(bp *BufferPool, maxLSN uint64) error {
	return w.RecoverWithBounds(bp, maxLSN, time.Time{})
}

// RecoverUntilTime replays committed transactions from the WAL whose recorded
// commit timestamp is at or before maxTime (wall-clock PITR).
func (w *WAL) RecoverUntilTime(bp *BufferPool, maxTime time.Time) error {
	return w.RecoverWithBounds(bp, 0, maxTime)
}

// RecoverWithBounds replays committed transactions from the WAL bounded by
// optional maxLSN (> 0) and/or maxTime (!IsZero). The first boundary reached
// halts recovery so later commits remain unapplied.
func (w *WAL) RecoverWithBounds(bp *BufferPool, maxLSN uint64, maxTime time.Time) (recoveryErr error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return ErrWALClosed
	}
	if bp == nil {
		return ErrInvalidWALRecoveryTarget
	}

	// Seek to beginning
	if _, err := w.file.Seek(0, 0); err != nil {
		return err
	}
	// Recovery borrows the append cursor; even an early read or apply error
	// must leave subsequent writes at EOF rather than inside the existing log.
	defer func() {
		if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("failed to restore WAL append position: %w", err))
		}
	}()
	w.replayOps = nil

	var fileSize int64
	if info, err := w.file.Stat(); err == nil && info != nil {
		fileSize = info.Size()
	}
	if _, _, err := w.recoverFromReader(bp, bufio.NewReader(w.file), fileSize, maxLSN, maxTime); err != nil {
		return err
	}

	// Flush recovered pages
	return bp.FlushAll()
}

// recoverFromReader replays WAL records from reader into bp, returning whether
// a PITR bound (maxLSN or maxTime) halted replay and the highest LSN processed.
// Caller holds w.mu (or owns an unshared temporary WAL).
func (w *WAL) recoverFromReader(bp *BufferPool, reader *bufio.Reader, fileSize int64, maxLSN uint64, maxTime time.Time) (hitBound bool, lastLSN uint64, err error) {
	pendingTxns := make(map[uint64][]*WALRecord)
	pendingTracker := walRecoveryBufferTracker{maxBytes: fileSize}
	return w.recoverFromReaderWithState(bp, reader, pendingTxns, &pendingTracker, maxLSN, maxTime)
}

func (w *WAL) recoverFromReaderWithState(bp *BufferPool, reader *bufio.Reader, pendingTxns map[uint64][]*WALRecord, pendingTracker *walRecoveryBufferTracker, maxLSN uint64, maxTime time.Time) (hitBound bool, lastLSN uint64, err error) {
	var headerBuf [walHeaderSize]byte // reusable header buffer across readRecord calls
	var maxTimeNano int64
	if !maxTime.IsZero() {
		maxTimeNano = maxTime.UTC().UnixNano()
	}

	// Read all records up to maxLSN / maxTime (if set)
	var lastCheckpointLSN uint64
	for {
		record, _, readErr := w.readRecord(reader, headerBuf[:])
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				break
			}
			if errors.Is(readErr, ErrWALCorrupted) {
				return false, lastLSN, ErrWALCorrupted
			}
			return false, lastLSN, fmt.Errorf("failed to read WAL record: %w", readErr)
		}

		// Stop at the requested PITR LSN or commit-time ceiling; transactions
		// committed after either bound remain unapplied in pendingTxns.
		if maxLSN > 0 && record.LSN > maxLSN {
			hitBound = true
			break
		}
		if maxTimeNano > 0 && (record.Type == WALCommit || record.Type == WALUpdateCommit) && record.CommitTime > 0 && record.CommitTime > maxTimeNano {
			hitBound = true
			break
		}
		if record.LSN > lastLSN {
			lastLSN = record.LSN
		}

		// Track the latest checkpoint
		if record.Type == WALCheckpoint {
			lastCheckpointLSN = record.LSN
			continue
		}

		// Skip records before or at the last checkpoint — already applied
		if lastCheckpointLSN > 0 && record.LSN <= lastCheckpointLSN {
			continue
		}

		switch record.Type {
		case WALCommit:
			// Apply pending records for this transaction
			if records, ok := pendingTxns[record.TxnID]; ok {
				for _, r := range records {
					if err := w.recoverRecord(bp, r); err != nil {
						return false, lastLSN, err
					}
				}
				pendingTracker.remove(records)
				delete(pendingTxns, record.TxnID)
			}

		case WALRollback:
			pendingTracker.remove(pendingTxns[record.TxnID])
			delete(pendingTxns, record.TxnID)

		case WALInsert, WALUpdate, WALDelete:
			// A previous commit with this ID does not commit later writes:
			// transaction IDs may be reused after reopening the database.
			if err := pendingTracker.add(record); err != nil {
				return false, lastLSN, err
			}
			pendingTxns[record.TxnID] = append(pendingTxns[record.TxnID], record)

		case WALUpdateCommit:
			// Apply pending records for this transaction
			if records, ok := pendingTxns[record.TxnID]; ok {
				for _, r := range records {
					if err := w.recoverRecord(bp, r); err != nil {
						return false, lastLSN, err
					}
				}
				pendingTracker.remove(records)
				delete(pendingTxns, record.TxnID)
			}
			// Apply the combined update+commit record immediately
			if err := w.recoverRecord(bp, record); err != nil {
				return false, lastLSN, err
			}
		default:
			return false, lastLSN, fmt.Errorf("%w: unknown WAL record type 0x%02x at LSN %d", ErrInvalidWALRecord, uint8(record.Type), record.LSN)
		}
	}

	return hitBound, lastLSN, nil
}

// recoverRecord dispatches a WAL record to either page-level apply or logical
// replay buffering.
func (w *WAL) recoverRecord(bp *BufferPool, record *WALRecord) error {
	if record.PageID == 0 && record.Offset == 0 {
		// Logical record — buffer for catalog-level replay.
		w.replayOps = append(w.replayOps, WALReplayOp{
			TxnID: record.TxnID,
			Type:  record.Type,
			Data:  append([]byte(nil), record.Data...),
		})
		return nil
	}
	return w.applyRecord(bp, record)
}

// GetReplayOps returns logical WAL operations recovered since the last
// checkpoint.  The engine/catalog must replay these after catalog init.
func (w *WAL) GetReplayOps() []WALReplayOp {
	w.mu.Lock()
	defer w.mu.Unlock()
	ops := make([]WALReplayOp, len(w.replayOps))
	for i, op := range w.replayOps {
		ops[i] = WALReplayOp{
			TxnID: op.TxnID,
			Type:  op.Type,
			Data:  append([]byte(nil), op.Data...),
		}
	}
	return ops
}

// applyRecord applies a physical WAL record to buffer-pool pages.
func (w *WAL) applyRecord(bp *BufferPool, record *WALRecord) error {
	if bp == nil {
		return ErrInvalidWALRecoveryTarget
	}
	if record == nil {
		return ErrInvalidWALRecord
	}
	if record.PageID == 0 && record.Offset == 0 {
		// Logical record — should have been handled by recoverRecord.
		return nil
	}
	page, err := bp.GetPage(record.PageID)
	if err != nil {
		return err
	}
	defer bp.Unpin(page)

	// Apply the change
	if len(record.Data) > 0 {
		offset := int(record.Offset)
		end := offset + len(record.Data)
		if offset < 0 || end > len(page.data) {
			return ErrWALCorrupted
		}
		copy(page.data[offset:end], record.Data)
	}

	page.SetDirty(true)
	return nil
}

// Close closes the WAL file
func (w *WAL) Close() error {
	// Stop group commit and flush pending records first
	w.DisableGroupCommit()

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return nil
	}

	var errs []error
	if w.failure != nil {
		errs = append(errs, w.failure)
	} else if err := w.bufWriter.Flush(); err != nil {
		errs = append(errs, w.failLocked(err))
	} else if err := w.file.Sync(); err != nil {
		errs = append(errs, w.failLocked(err))
	}

	if err := w.file.Close(); err != nil {
		errs = append(errs, err)
	}
	w.file = nil
	return errors.Join(errs...)
}

// LSN returns the current log sequence number
func (w *WAL) LSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lsn
}

// CheckpointLSN returns the last checkpoint LSN
func (w *WAL) CheckpointLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.checkpoint
}

// flushConsistentImage writes every dirty page and ends the rollback-journal
// epoch with multi-page updates held back (PausePageWrites), so the data
// file holds a consistent image. It runs before the WAL is truncated, so a
// crash in between rolls back to nothing older than what the WAL covers.
func flushConsistentImage(bp *BufferPool) error {
	defer bp.PausePageWrites()()
	if err := bp.persistFreeList(); err != nil {
		return fmt.Errorf("failed to write the free list: %w", err)
	}
	if err := bp.FlushDirty(); err != nil {
		return fmt.Errorf("failed to flush dirty pages: %w", err)
	}
	if err := CommitJournal(bp.backend); err != nil {
		return fmt.Errorf("failed to commit rollback journal: %w", err)
	}
	return nil
}

// FlushConsistentImage is flushConsistentImage for databases without a WAL.
func FlushConsistentImage(bp *BufferPool) error { return flushConsistentImage(bp) }
