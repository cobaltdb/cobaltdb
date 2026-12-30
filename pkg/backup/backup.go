// Package backup provides hot backup capabilities for CobaltDB
package backup

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Type defines the backup type
type Type int

const (
	// TypeFull creates a complete backup
	TypeFull Type = iota
	// TypeIncremental only backs up changes since last backup
	TypeIncremental
	// TypeDifferential backs up changes since last full backup
	TypeDifferential
)

// Config holds backup configuration
type Config struct {
	// Backup directory
	BackupDir string
	// Compression level (1-9, 0 = no compression)
	CompressionLevel int
	// Max backups to keep (0 = unlimited)
	MaxBackups int
	// Backup retention period
	RetentionPeriod time.Duration
	// Include WAL files
	IncludeWAL bool
	// Verify backup after creation
	Verify bool
	// Encrypt backups
	Encrypt bool
	// Encryption key file
	KeyFile string
}

const (
	metadataFileName       = "metadata.json"
	backupDirPerm          = 0750
	backupFilePerm         = 0600
	maxBackupMetadataBytes = 4 << 20
	maxBackupMetadataItems = 100000
	maxBackupMetadataField = 4096
	maxBackupMetadataWALs  = 4096
)

const (
	deltaMagic            = "CBDBDELTA1\n"
	deltaChunkSize        = 64 * 1024
	maxDeltaHeaderLineLen = 4 << 10
)

type deltaHeader struct {
	ChunkSize  int   `json:"chunk_size"`
	TargetSize int64 `json:"target_size"`
}

type payloadWriter struct {
	writer  io.Writer
	crc     hash.Hash32
	written int64
}

func (w *payloadWriter) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	if n > 0 {
		_, _ = w.crc.Write(p[:n])
		w.written += int64(n)
	}
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

type payloadReader struct {
	reader io.Reader
	crc    hash.Hash32
	read   int64
}

func (r *payloadReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		_, _ = r.crc.Write(p[:n])
		r.read += int64(n)
	}
	return n, err
}

type offsetWriter interface {
	WriteAt([]byte, int64) (int, error)
}

func writeFull(writer io.Writer, data []byte) (int, error) {
	n, err := writer.Write(data)
	if err != nil {
		return n, err
	}
	if n != len(data) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func writeFullAt(writer offsetWriter, data []byte, offset int64) (int, error) {
	n, err := writer.WriteAt(data, offset)
	if err != nil {
		return n, err
	}
	if n != len(data) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

// DefaultConfig returns default backup configuration
func DefaultConfig() *Config {
	return &Config{
		BackupDir:        "./backups",
		CompressionLevel: 6,
		MaxBackups:       10,
		RetentionPeriod:  7 * 24 * time.Hour,
		IncludeWAL:       true,
		Verify:           true,
		Encrypt:          false,
	}
}

// Backup represents a database backup
type Backup struct {
	ID          string
	Type        Type
	StartedAt   time.Time
	CompletedAt time.Time
	Size        int64
	Checksum    uint32
	Source      string
	Destination string
	Incremental bool
	ParentID    string // For incremental/differential backups
	WALFiles    []string
	// WALPathIsFile is true when the source database exposes WAL as a single
	// file instead of a directory of segment files.
	WALPathIsFile bool
	// EncryptionSalt is the key-derivation salt of an encrypted source
	// database (its "<db>.salt" sidecar), nil for unencrypted databases.
	// Without it a restored encrypted database cannot be opened with the
	// original key. The salt is not secret; the key is never stored.
	EncryptionSalt []byte `json:",omitempty"`
	// Encrypted is true when the backup artifact and its copied WAL files are
	// encrypted with AES-256-GCM using Config.KeyFile.
	Encrypted bool `json:",omitempty"`
	// StartLSN and EndLSN capture the database WAL LSN at the start and end of
	// the hot-backup snapshot window (foundation for point-in-time recovery).
	StartLSN uint64 `json:",omitempty"`
	EndLSN   uint64 `json:",omitempty"`
}

// Metadata stores backup metadata
type Metadata struct {
	Backups []*Backup
	mu      sync.RWMutex
}

// Manager handles backup operations
type Manager struct {
	config   *Config
	metadata *Metadata
	loadErr  error
	// lastCleanupErr stores non-fatal retention cleanup failures after a
	// successful backup, so callers can alert without treating the backup as lost.
	lastCleanupErr error
	// Callbacks
	OnProgress func(percent int)
	OnComplete func(backup *Backup, err error)
	OnVerify   func(backup *Backup, valid bool)
	// State
	activeBackup bool
	mu           sync.Mutex
	// Database interface
	db Database
}

// Database interface for backup operations
type Database interface {
	// GetDatabasePath returns the database file path
	GetDatabasePath() string
	// GetWALPath returns the WAL directory path
	GetWALPath() string
	// Checkpoint performs a database checkpoint
	Checkpoint() error
	// BeginHotBackup starts a hot backup (prevents checkpointing)
	BeginHotBackup() error
	// EndHotBackup ends a hot backup
	EndHotBackup() error
	// GetCurrentLSN returns the current log sequence number
	GetCurrentLSN() uint64
}

// NewManager creates a new backup manager
func NewManager(config *Config, db Database) *Manager {
	if config == nil {
		config = DefaultConfig()
	} else {
		config = cloneConfig(config)
	}

	m := &Manager{
		config:   config,
		metadata: &Metadata{Backups: make([]*Backup, 0)},
		db:       db,
	}
	m.loadErr = m.loadMetadata()
	return m
}

func cloneConfig(config *Config) *Config {
	if config == nil {
		return nil
	}
	cloned := *config
	return &cloned
}

// MetadataError returns any metadata load error encountered during manager creation.
func (m *Manager) MetadataError() error {
	return m.loadErr
}

// LastCleanupError returns the most recent non-fatal retention cleanup error.
func (m *Manager) LastCleanupError() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.lastCleanupErr
}

func (m *Manager) setLastCleanupError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lastCleanupErr = err
}

func (m *Manager) ensureMetadataLoaded() error {
	if m.loadErr != nil {
		return fmt.Errorf("backup metadata unavailable: %w", m.loadErr)
	}
	return nil
}

func (m *Manager) callOnProgress(percent int) {
	if m.OnProgress == nil {
		return
	}
	defer func() { _ = recover() }()
	m.OnProgress(percent)
}

func (m *Manager) callOnComplete(backup *Backup, err error) {
	if m.OnComplete == nil {
		return
	}
	defer func() { _ = recover() }()
	m.OnComplete(backup, err)
}

func (m *Manager) callOnVerify(backup *Backup, valid bool) {
	if m.OnVerify == nil {
		return
	}
	defer func() { _ = recover() }()
	m.OnVerify(backup, valid)
}

// CreateBackup creates a new backup
func (m *Manager) CreateBackup(ctx context.Context, backupType Type) (backup *Backup, err error) {
	var callbackBackup *Backup
	defer func() {
		if callbackBackup != nil || err != nil {
			m.callOnComplete(callbackBackup, err)
		}
	}()

	if err := m.ensureMetadataLoaded(); err != nil {
		return nil, err
	}
	switch backupType {
	case TypeFull, TypeIncremental, TypeDifferential:
	default:
		return nil, fmt.Errorf("invalid backup type: %v", backupType)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var encKey []byte
	if m.config.Encrypt {
		encKey, err = loadBackupKey(m.config.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("backup encryption setup failed: %w", err)
		}
		defer clear(encKey)
	}

	m.mu.Lock()
	if m.activeBackup {
		m.mu.Unlock()
		return nil, fmt.Errorf("backup already in progress")
	}
	m.activeBackup = true
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.activeBackup = false
		m.mu.Unlock()
	}()

	if err := prepareBackupDir(m.config.BackupDir, true); err != nil {
		return nil, fmt.Errorf("failed to create backup directory: %w", err)
	}

	// Generate backup ID
	backupID := generateBackupID()

	backup = &Backup{
		ID:          backupID,
		Type:        backupType,
		StartedAt:   time.Now(),
		Source:      m.db.GetDatabasePath(),
		Incremental: backupType != TypeFull,
		Encrypted:   m.config.Encrypt,
	}
	callbackBackup = backup
	if backup.Incremental {
		backup.ParentID = m.findParentBackupID(backupType)
	}

	// For incremental/differential backups, materialize the parent backup chain
	// to a temporary file BEFORE calling BeginHotBackup so we do not hold the
	// hot-backup lock or pause buffer-pool dirty flushing during parent replay.
	var materializedParentPath string
	if backup.Incremental && backup.ParentID != "" {
		parent := m.GetBackup(backup.ParentID)
		if parent == nil {
			return nil, fmt.Errorf("parent backup not found: %s", backup.ParentID)
		}
		tmpParent, terr := os.CreateTemp(m.config.BackupDir, "parent-*.db")
		if terr != nil {
			return nil, fmt.Errorf("failed to create parent restore file: %w", terr)
		}
		materializedParentPath = tmpParent.Name()
		if cerr := tmpParent.Close(); cerr != nil {
			_ = os.Remove(materializedParentPath)
			return nil, fmt.Errorf("failed to close parent restore file: %w", cerr)
		}
		defer os.Remove(materializedParentPath)
		if merr := m.materializeBackup(ctx, parent, materializedParentPath); merr != nil {
			return nil, fmt.Errorf("failed to materialize parent backup: %w", merr)
		}
	}

	// Perform a checkpoint BEFORE starting the hot backup to minimize WAL.
	// It must run first: BeginHotBackup holds the database's backup mutex
	// for the whole copy, which makes Checkpoint a deliberate no-op — a
	// checkpoint attempted after BeginHotBackup would silently do nothing.
	if err := m.db.Checkpoint(); err != nil {
		return nil, fmt.Errorf("failed to checkpoint: %w", err)
	}

	// Start hot backup. BeginHotBackup performs a final catalog save +
	// flush/checkpoint of its own and then freezes the database file, so the
	// copy below is point-in-time consistent.
	if err := m.db.BeginHotBackup(); err != nil {
		return nil, fmt.Errorf("failed to begin hot backup: %w", err)
	}
	backup.StartLSN = m.db.GetCurrentLSN()
	hotBackupEnded := false
	endHotBackup := func() error {
		if hotBackupEnded {
			return nil
		}
		hotBackupEnded = true
		return m.db.EndHotBackup()
	}
	defer func() {
		if endErr := endHotBackup(); endErr != nil && err == nil {
			err = fmt.Errorf("failed to end hot backup: %w", endErr)
		}
	}()

	// Create backup file
	backupFile := filepath.Join(m.config.BackupDir, fmt.Sprintf("%s.db", backupID))
	if m.config.CompressionLevel > 0 {
		backupFile += ".gz"
	}
	if m.config.Encrypt {
		backupFile += ".enc"
	}
	backup.Destination = backupFile

	// Copy database file
	if err := m.copyDatabaseWithParent(ctx, backup, materializedParentPath, encKey); err != nil {
		return nil, fmt.Errorf("failed to copy database: %w", err)
	}

	// Copy WAL files if needed
	if m.config.IncludeWAL {
		if err := m.copyWALFilesWithKey(ctx, backup, encKey); err != nil {
			return nil, fmt.Errorf("failed to copy WAL files: %w", err)
		}
	}

	// Record the encryption salt so the backup is restorable on its own.
	salt, err := storage.LoadSalt(m.db.GetDatabasePath())
	if err != nil {
		return nil, fmt.Errorf("failed to read encryption salt: %w", err)
	}
	backup.EncryptionSalt = salt
	backup.EndLSN = m.db.GetCurrentLSN()

	// Release the hot-backup freeze before verification, metadata persistence,
	// and old-backup cleanup so normal buffer-pool flushing resumes ASAP.
	if err := endHotBackup(); err != nil {
		return nil, fmt.Errorf("failed to end hot backup: %w", err)
	}

	backup.CompletedAt = time.Now()

	// Verify backup
	if m.config.Verify {
		if err := m.verifyBackup(backup); err != nil {
			return nil, fmt.Errorf("backup verification failed: %w", err)
		}
	}

	// Save metadata
	m.metadata.mu.Lock()
	m.metadata.Backups = append(m.metadata.Backups, cloneBackup(backup))
	if err := m.saveMetadataLocked(); err != nil {
		last := len(m.metadata.Backups) - 1
		m.metadata.Backups[last] = nil
		m.metadata.Backups = m.metadata.Backups[:last]
		m.metadata.mu.Unlock()
		return nil, fmt.Errorf("failed to save backup metadata: %w", err)
	}
	m.metadata.mu.Unlock()

	// Cleanup old backups
	if err := m.cleanupOldBackups(); err != nil {
		m.setLastCleanupError(err)
	} else {
		m.setLastCleanupError(nil)
	}

	return backup, nil
}

// copyDatabaseWithParent copies the database file to the backup location
// (a delta against the materialized parent for incremental backups).
func (m *Manager) copyDatabaseWithParent(ctx context.Context, backup *Backup, materializedParentPath string, encKey []byte) error {
	if backup.Incremental && backup.ParentID != "" {
		return m.copyDatabaseDeltaWithParent(ctx, backup, materializedParentPath, encKey)
	}

	srcPath := m.db.GetDatabasePath()
	dstPath := backup.Destination

	srcPath, err := cleanBackupFilePath(srcPath)
	if err != nil {
		return fmt.Errorf("invalid source database path: %w", err)
	}
	srcFile, err := openRegularBackupFile(srcPath)
	if err != nil {
		return fmt.Errorf("failed to open source database: %w", err)
	}
	defer srcFile.Close()

	// Get file info
	srcInfo, err := srcFile.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat source file: %w", err)
	}

	// Create destination file
	dstFile, tmpPath, err := createSecureTempFile(dstPath)
	if err != nil {
		return fmt.Errorf("failed to create backup file: %w", err)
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

	var writer io.Writer = dstFile
	var encWriter *encryptedBackupWriter
	var compressor *gzip.Writer

	// Compress-then-encrypt pipeline: plaintext -> [gzip] -> [AES-256-GCM] -> dstFile.
	if len(encKey) > 0 {
		encWriter, err = newEncryptedBackupWriter(writer, encKey)
		if err != nil {
			return fmt.Errorf("failed to create backup encryptor: %w", err)
		}
		writer = encWriter
	}
	if m.config.CompressionLevel > 0 {
		compressor, err = gzip.NewWriterLevel(writer, m.config.CompressionLevel)
		if err != nil {
			return fmt.Errorf("failed to create compressor: %w", err)
		}
		writer = compressor
	}

	// Copy with progress tracking
	bufSize := 64 * 1024 // 64KB buffer
	buf := make([]byte, bufSize)
	written := int64(0)
	crc := crc32.NewIEEE()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		n, err := srcFile.Read(buf)
		if n > 0 {
			if _, werr := writeFull(writer, buf[:n]); werr != nil {
				return fmt.Errorf("failed to write backup data: %w", werr)
			}
			_, _ = crc.Write(buf[:n])
			written += int64(n)

			// Report progress
			if srcInfo.Size() > 0 {
				percent := int((written * 100) / srcInfo.Size())
				m.callOnProgress(percent)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to read source file: %w", err)
		}
	}

	// Close compressor before finalizing authenticated encryption chunk.
	if compressor != nil {
		if err := compressor.Close(); err != nil {
			return fmt.Errorf("failed to finalize compression: %w", err)
		}
	}
	if encWriter != nil {
		if err := encWriter.Close(); err != nil {
			return fmt.Errorf("failed to finalize backup encryption: %w", err)
		}
	}
	if err := dstFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync backup file: %w", err)
	}
	if err := dstFile.Close(); err != nil {
		return fmt.Errorf("failed to close backup file: %w", err)
	}
	dstClosed = true
	if err := replaceTempFile(tmpPath, dstPath); err != nil {
		return fmt.Errorf("failed to replace backup file: %w", err)
	}
	tmpPath = ""

	backup.Size = written
	backup.Checksum = crc.Sum32()

	return nil
}

func (m *Manager) copyDatabaseDeltaWithParent(ctx context.Context, backup *Backup, parentPath string, encKey []byte) error {
	if parentPath == "" {
		parent := m.GetBackup(backup.ParentID)
		if parent == nil {
			return fmt.Errorf("parent backup not found: %s", backup.ParentID)
		}

		tmpParent, err := os.CreateTemp(m.config.BackupDir, "parent-*.db")
		if err != nil {
			return fmt.Errorf("failed to create parent restore file: %w", err)
		}
		parentPath = tmpParent.Name()
		if err := tmpParent.Close(); err != nil {
			_ = os.Remove(parentPath)
			return fmt.Errorf("failed to close parent restore file: %w", err)
		}
		defer os.Remove(parentPath)

		if err := m.materializeBackup(ctx, parent, parentPath); err != nil {
			return fmt.Errorf("failed to materialize parent backup: %w", err)
		}
	}

	srcPath, err := cleanBackupFilePath(m.db.GetDatabasePath())
	if err != nil {
		return fmt.Errorf("invalid source database path: %w", err)
	}
	srcFile, err := openRegularBackupFile(srcPath)
	if err != nil {
		return fmt.Errorf("failed to open source database: %w", err)
	}
	defer srcFile.Close()

	srcInfo, err := srcFile.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat source file: %w", err)
	}

	parentPath, err = cleanBackupFilePath(parentPath)
	if err != nil {
		return fmt.Errorf("invalid parent database path: %w", err)
	}
	parentFile, err := openRegularBackupFile(parentPath)
	if err != nil {
		return fmt.Errorf("failed to open parent database: %w", err)
	}
	defer parentFile.Close()

	dstFile, tmpPath, err := createSecureTempFile(backup.Destination)
	if err != nil {
		return fmt.Errorf("failed to create backup file: %w", err)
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

	var writer io.Writer = dstFile
	var encWriter *encryptedBackupWriter
	var compressor *gzip.Writer
	if len(encKey) > 0 {
		encWriter, err = newEncryptedBackupWriter(writer, encKey)
		if err != nil {
			return fmt.Errorf("failed to create backup encryptor: %w", err)
		}
		writer = encWriter
	}
	if m.config.CompressionLevel > 0 {
		compressor, err = gzip.NewWriterLevel(writer, m.config.CompressionLevel)
		if err != nil {
			return fmt.Errorf("failed to create compressor: %w", err)
		}
		writer = compressor
	}

	crc := crc32.NewIEEE()
	payload := &payloadWriter{writer: writer, crc: crc}
	if _, err := payload.Write([]byte(deltaMagic)); err != nil {
		return fmt.Errorf("failed to write delta header: %w", err)
	}
	header := deltaHeader{ChunkSize: deltaChunkSize, TargetSize: srcInfo.Size()}
	headerBytes, err := json.Marshal(header)
	if err != nil {
		return fmt.Errorf("failed to encode delta header: %w", err)
	}
	if _, err := payload.Write(append(headerBytes, '\n')); err != nil {
		return fmt.Errorf("failed to write delta header: %w", err)
	}

	srcBuf := make([]byte, deltaChunkSize)
	parentBuf := make([]byte, deltaChunkSize)
	var offset int64
	var copied int64

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		n, readErr := srcFile.Read(srcBuf)
		if n > 0 {
			parentN, parentErr := parentFile.ReadAt(parentBuf[:n], offset)
			if parentErr != nil && parentErr != io.EOF {
				return fmt.Errorf("failed to read parent database: %w", parentErr)
			}
			if parentN != n || !bytes.Equal(srcBuf[:n], parentBuf[:n]) {
				if err := writeDeltaRecord(payload, uint64(offset), srcBuf[:n]); err != nil {
					return err
				}
			}

			offset += int64(n)
			copied += int64(n)
			if srcInfo.Size() > 0 {
				percent := int((copied * 100) / srcInfo.Size())
				m.callOnProgress(percent)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("failed to read source file: %w", readErr)
		}
	}

	if compressor != nil {
		if err := compressor.Close(); err != nil {
			return fmt.Errorf("failed to finalize compression: %w", err)
		}
	}
	if encWriter != nil {
		if err := encWriter.Close(); err != nil {
			return fmt.Errorf("failed to finalize backup encryption: %w", err)
		}
	}
	if err := dstFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync backup file: %w", err)
	}
	if err := dstFile.Close(); err != nil {
		return fmt.Errorf("failed to close backup file: %w", err)
	}
	dstClosed = true
	if err := replaceTempFile(tmpPath, backup.Destination); err != nil {
		return fmt.Errorf("failed to replace backup file: %w", err)
	}
	tmpPath = ""

	backup.Size = payload.written
	backup.Checksum = crc.Sum32()

	return nil
}

func writeDeltaRecord(writer io.Writer, offset uint64, data []byte) error {
	if err := binary.Write(writer, binary.LittleEndian, offset); err != nil {
		return fmt.Errorf("failed to write delta offset: %w", err)
	}
	if len(data) > 1<<32-1 {
		return fmt.Errorf("delta record too large: %d bytes", len(data))
	}
	length := uint32(len(data)) // #nosec G115 - range checked above.
	if err := binary.Write(writer, binary.LittleEndian, length); err != nil {
		return fmt.Errorf("failed to write delta length: %w", err)
	}
	if _, err := writeFull(writer, data); err != nil {
		return fmt.Errorf("failed to write delta data: %w", err)
	}
	return nil
}

// copyWALFilesWithKey copies WAL files to the backup, encrypted with encKey
// when it is set.
func (m *Manager) copyWALFilesWithKey(ctx context.Context, backup *Backup, encKey []byte) error {
	walPath := m.db.GetWALPath()
	if walPath == "" {
		return nil
	}

	walInfo, err := os.Lstat(walPath)
	if err != nil {
		return fmt.Errorf("failed to stat WAL path: %w", err)
	}
	if walInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("WAL path must not be a symlink: %s", walPath)
	}

	walBackupDir, err := m.backupWALDir(backup.ID)
	if err != nil {
		return err
	}
	if err := prepareBackupDir(walBackupDir, true); err != nil {
		return fmt.Errorf("failed to create WAL backup directory: %w", err)
	}

	copyWAL := func(src, dst string) error {
		if len(encKey) > 0 {
			return copyFileEncrypted(src, dst, encKey)
		}
		return copyFile(src, dst)
	}

	if !walInfo.IsDir() {
		const walFileName = "wal"
		if err := copyWAL(walPath, filepath.Join(walBackupDir, walFileName)); err != nil {
			return fmt.Errorf("failed to copy WAL file: %w", err)
		}
		backup.WALFiles = append(backup.WALFiles, walFileName)
		backup.WALPathIsFile = true
		return nil
	}

	entries, err := os.ReadDir(walPath)
	if err != nil {
		return fmt.Errorf("failed to read WAL directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		srcPath := filepath.Join(walPath, entry.Name())
		dstPath := filepath.Join(walBackupDir, entry.Name())

		if err := copyWAL(srcPath, dstPath); err != nil {
			return fmt.Errorf("failed to copy WAL file %s: %w", entry.Name(), err)
		}

		backup.WALFiles = append(backup.WALFiles, entry.Name())
	}

	return nil
}

// verifyBackup verifies the integrity of a backup
func (m *Manager) verifyBackup(backup *Backup) error {
	reader, err := m.openBackupReader(backup)
	if err != nil {
		return err
	}
	defer reader.Close()

	// Calculate checksum
	if backup.Size < 0 || backup.Size == math.MaxInt64 {
		return fmt.Errorf("invalid backup size: %d", backup.Size)
	}
	crc := crc32.NewIEEE()
	limitedReader := &io.LimitedReader{R: reader, N: backup.Size + 1}
	readSize, err := io.Copy(crc, limitedReader)
	if err != nil {
		return fmt.Errorf("failed to read backup file: %w", err)
	}

	calculatedChecksum := crc.Sum32()
	valid := readSize == backup.Size && calculatedChecksum == backup.Checksum

	m.callOnVerify(backup, valid)

	if readSize != backup.Size {
		return fmt.Errorf("backup size mismatch: expected %d, got %d", backup.Size, readSize)
	}
	if !valid {
		return fmt.Errorf("checksum mismatch: expected %d, got %d", backup.Checksum, calculatedChecksum)
	}

	return nil
}

// VerifyBackup performs an on-demand end-to-end integrity check of backupID
// and any parent backups in its restore chain without modifying the live
// database. It verifies file presence, AES-256-GCM authentication tags (when
// encrypted), gzip decompression (when compressed), payload size, CRC32
// checksums, and associated WAL files.
func (m *Manager) VerifyBackup(ctx context.Context, backupID string) error {
	if err := m.ensureMetadataLoaded(); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	target := m.GetBackup(backupID)
	if target == nil {
		return fmt.Errorf("backup not found: %s", backupID)
	}
	chain, err := m.buildRestoreChain(target)
	if err != nil {
		return err
	}

	for _, b := range chain {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.verifyBackup(b); err != nil {
			return fmt.Errorf("backup %s verification failed: %w", b.ID, err)
		}
		if len(b.WALFiles) > 0 {
			walDir, err := m.backupWALDir(b.ID)
			if err != nil {
				return fmt.Errorf("backup %s WAL dir invalid: %w", b.ID, err)
			}
			for _, walName := range b.WALFiles {
				if err := ctx.Err(); err != nil {
					return err
				}
				walCandidate := walName
				if !filepath.IsAbs(walCandidate) {
					walCandidate = filepath.Join(walDir, walCandidate)
				}
				managedWAL, err := m.managedBackupFilePath(walCandidate)
				if err != nil {
					return fmt.Errorf("backup %s WAL path invalid: %w", b.ID, err)
				}
				f, err := os.Open(managedWAL) // #nosec G304 -- validated under BackupDir via managedBackupFilePath
				if err != nil {
					return fmt.Errorf("backup %s missing WAL file %s: %w", b.ID, filepath.Base(managedWAL), err)
				}
				if b.Encrypted {
					key, kerr := loadBackupKey(m.config.KeyFile)
					if kerr != nil {
						_ = f.Close()
						return fmt.Errorf("backup %s WAL decryption key: %w", b.ID, kerr)
					}
					dec, derr := newEncryptedBackupReader(f, key)
					if derr != nil {
						_ = f.Close()
						return fmt.Errorf("backup %s WAL decrypt header %s: %w", b.ID, filepath.Base(managedWAL), derr)
					}
					if _, cerr := io.Copy(io.Discard, dec); cerr != nil {
						_ = f.Close()
						return fmt.Errorf("backup %s WAL decrypt %s: %w", b.ID, filepath.Base(managedWAL), cerr)
					}
				}
				_ = f.Close()
			}
		}
	}
	return nil
}

// Restore restores database from a backup
func (m *Manager) Restore(ctx context.Context, backupID string, targetPath string) error {
	if err := m.ensureMetadataLoaded(); err != nil {
		return err
	}
	targetPath, err := cleanBackupFilePath(targetPath)
	if err != nil {
		return fmt.Errorf("invalid restore target path: %w", err)
	}

	// Find backup
	m.metadata.mu.RLock()
	var backup *Backup
	for _, b := range m.metadata.Backups {
		if b.ID == backupID {
			backup = b
			break
		}
	}
	m.metadata.mu.RUnlock()

	if backup == nil {
		return fmt.Errorf("backup not found: %s", backupID)
	}

	chain, err := m.buildRestoreChain(backup)
	if err != nil {
		return err
	}

	targetDir := filepath.Dir(targetPath)
	if err := prepareRestoreDir(targetDir, true); err != nil {
		return fmt.Errorf("failed to create target directory: %w", err)
	}
	if err := validateRestoreTargetPath(targetPath); err != nil {
		return fmt.Errorf("invalid restore target path: %w", err)
	}

	tmpTarget, err := os.CreateTemp(targetDir, ".restore-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temporary restore file: %w", err)
	}
	tmpTargetPath := tmpTarget.Name()
	if err := tmpTarget.Close(); err != nil {
		_ = os.Remove(tmpTargetPath)
		return fmt.Errorf("failed to close temporary restore file: %w", err)
	}
	defer func() {
		if tmpTargetPath != "" {
			_ = os.Remove(tmpTargetPath)
		}
	}()

	for _, chainBackup := range chain {
		if err := m.restoreBackupPayload(ctx, chainBackup, tmpTargetPath); err != nil {
			return err
		}
	}

	stagedWAL, err := m.stageRestoreWAL(backup, targetPath)
	if err != nil {
		return err
	}
	defer stagedWAL.cleanup()

	// Install the encryption salt before the data file appears, so an
	// encrypted restore is never visible without the salt that decrypts it.
	if len(backup.EncryptionSalt) > 0 {
		if err := storage.PersistSalt(targetPath, backup.EncryptionSalt); err != nil {
			return fmt.Errorf("failed to restore encryption salt: %w", err)
		}
	}

	// A rollback journal left by the database being replaced describes that
	// file; applied to the restored one on the next open, it would corrupt it.
	if err := os.Remove(storage.JournalPath(targetPath)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove the replaced database's journal: %w", err)
	}
	if err := os.Rename(tmpTargetPath, targetPath); err != nil {
		return fmt.Errorf("failed to replace restored database: %w", err)
	}
	tmpTargetPath = ""
	if err := syncParentDir(targetPath); err != nil {
		return fmt.Errorf("failed to sync restore directory: %w", err)
	}

	if err := stagedWAL.commit(); err != nil {
		return err
	}

	return nil
}

// RestoreWithWAL restores backupID to targetPath and installs walOverridePath
// as the restored database's WAL file (<targetPath>.wal). Opening the restored
// database with engine.CoreStorage.RecoverMaxLSN set replays only committed
// WAL records up to the desired LSN (point-in-time recovery).
func (m *Manager) RestoreWithWAL(ctx context.Context, backupID, targetPath, walOverridePath string) error {
	if err := m.Restore(ctx, backupID, targetPath); err != nil {
		return err
	}
	if strings.TrimSpace(walOverridePath) == "" {
		return nil
	}
	cleanTarget, err := cleanBackupFilePath(targetPath)
	if err != nil {
		return fmt.Errorf("invalid restore target path: %w", err)
	}
	cleanWAL, err := cleanBackupFilePath(walOverridePath)
	if err != nil {
		return fmt.Errorf("invalid WAL override path: %w", err)
	}
	targetWAL := cleanTarget + ".wal"
	if err := validateRestoreWALFileTarget(targetWAL); err != nil {
		return err
	}
	if err := copyFile(cleanWAL, targetWAL); err != nil {
		return fmt.Errorf("failed to install override WAL file: %w", err)
	}
	return nil
}

func validateRestoreTargetPath(path string) error {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("restore target must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("restore target must be a regular file: %s", path)
	}
	return nil
}

type stagedRestoreWAL struct {
	path       string
	targetPath string
	isDir      bool
}

func (s *stagedRestoreWAL) cleanup() {
	if s == nil || s.path == "" {
		return
	}
	if s.isDir {
		_ = os.RemoveAll(s.path)
		return
	}
	_ = os.Remove(s.path)
}

func (s *stagedRestoreWAL) commit() error {
	if s == nil {
		return nil
	}
	if s.isDir {
		if err := os.RemoveAll(s.targetPath); err != nil {
			return fmt.Errorf("failed to remove existing WAL directory: %w", err)
		}
		if err := os.Rename(s.path, s.targetPath); err != nil {
			return fmt.Errorf("failed to replace restored WAL directory: %w", err)
		}
		s.path = ""
		if err := syncParentDir(s.targetPath); err != nil {
			return fmt.Errorf("failed to sync restored WAL directory parent: %w", err)
		}
		return nil
	}
	if err := os.Rename(s.path, s.targetPath); err != nil {
		return fmt.Errorf("failed to replace restored WAL file: %w", err)
	}
	s.path = ""
	if err := syncParentDir(s.targetPath); err != nil {
		return fmt.Errorf("failed to sync restored WAL file parent: %w", err)
	}
	return nil
}

func (m *Manager) stageRestoreWAL(backup *Backup, targetPath string) (*stagedRestoreWAL, error) {
	if len(backup.WALFiles) == 0 {
		return nil, nil
	}

	walBackupDir, err := m.backupWALDir(backup.ID)
	if err != nil {
		return nil, err
	}
	targetWALPath := targetPath + ".wal"

	var encKey []byte
	if backup.Encrypted {
		encKey, err = loadBackupKey(m.config.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load backup key for WAL restore: %w", err)
		}
		defer clear(encKey)
	}
	restoreWALFile := func(src, dst string) error {
		if len(encKey) > 0 {
			return copyFileDecrypted(src, dst, encKey)
		}
		return copyFile(src, dst)
	}

	if backup.WALPathIsFile {
		if err := validateRestoreWALFileTarget(targetWALPath); err != nil {
			return nil, err
		}
		if len(backup.WALFiles) != 1 {
			return nil, fmt.Errorf("single-file WAL backup %s must contain exactly one WAL file, got %d", backup.ID, len(backup.WALFiles))
		}
		tmpWALFile, err := os.CreateTemp(filepath.Dir(targetWALPath), ".restore-wal-*.tmp")
		if err != nil {
			return nil, fmt.Errorf("failed to create temporary WAL restore file: %w", err)
		}
		tmpWALPath := tmpWALFile.Name()
		if err := tmpWALFile.Close(); err != nil {
			_ = os.Remove(tmpWALPath)
			return nil, fmt.Errorf("failed to close temporary WAL restore file: %w", err)
		}
		staged := &stagedRestoreWAL{path: tmpWALPath, targetPath: targetWALPath}
		srcPath, err := safeChildPath(walBackupDir, backup.WALFiles[0])
		if err != nil {
			staged.cleanup()
			return nil, fmt.Errorf("invalid WAL file name: %w", err)
		}
		if err := restoreWALFile(srcPath, tmpWALPath); err != nil {
			staged.cleanup()
			return nil, fmt.Errorf("failed to restore WAL file: %w", err)
		}
		return staged, nil
	}

	// Directory WALs are restored at <db-path>.wal for compatibility with
	// segmented WAL implementations and existing backup tests.
	tmpWALPath, err := os.MkdirTemp(filepath.Dir(targetWALPath), ".restore-wal-*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temporary WAL restore directory: %w", err)
	}
	staged := &stagedRestoreWAL{path: tmpWALPath, targetPath: targetWALPath, isDir: true}

	for _, walFile := range backup.WALFiles {
		srcPath, err := safeChildPath(walBackupDir, walFile)
		if err != nil {
			staged.cleanup()
			return nil, fmt.Errorf("invalid WAL file name %s: %w", walFile, err)
		}
		dstPath := filepath.Join(tmpWALPath, walFile)

		if err := restoreWALFile(srcPath, dstPath); err != nil {
			staged.cleanup()
			return nil, fmt.Errorf("failed to restore WAL file %s: %w", walFile, err)
		}
	}
	if err := syncParentDir(filepath.Join(tmpWALPath, "wal")); err != nil {
		staged.cleanup()
		return nil, fmt.Errorf("failed to sync temporary WAL restore directory: %w", err)
	}
	return staged, nil
}

func validateRestoreWALFileTarget(path string) error {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("restore WAL target must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("restore WAL target must be a regular file: %s", path)
	}
	return nil
}

func (m *Manager) materializeBackup(ctx context.Context, backup *Backup, targetPath string) error {
	chain, err := m.buildRestoreChain(backup)
	if err != nil {
		return err
	}

	for _, chainBackup := range chain {
		if err := m.restoreBackupPayload(ctx, chainBackup, targetPath); err != nil {
			return err
		}
	}

	return nil
}

func (m *Manager) restoreBackupPayload(ctx context.Context, backup *Backup, targetPath string) (err error) {
	if _, err := m.managedBackupFilePath(backup.Destination); err != nil {
		return fmt.Errorf("invalid backup file: %w", err)
	}
	if _, err := os.Stat(backup.Destination); err != nil {
		return fmt.Errorf("backup file not found: %w", err)
	}

	reader, err := m.openBackupReader(backup)
	if err != nil {
		return err
	}
	defer reader.Close()
	payload := &payloadReader{reader: reader, crc: crc32.NewIEEE()}

	prefix := make([]byte, len(deltaMagic))
	n, err := io.ReadFull(payload, prefix)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return fmt.Errorf("failed to read backup file: %w", err)
	}
	if backup.Incremental && backup.ParentID != "" && string(prefix[:n]) == deltaMagic {
		if err := m.applyDeltaPayload(ctx, payload, targetPath); err != nil {
			return err
		}
		return verifyRestoredPayload(backup, payload)
	}

	targetFile, err := createSecureFile(targetPath)
	if err != nil {
		return fmt.Errorf("failed to create target file: %w", err)
	}
	defer func() {
		if closeErr := targetFile.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("failed to close restored file: %w", closeErr)
		}
	}()

	if n > 0 {
		if _, err := writeFull(targetFile, prefix[:n]); err != nil {
			return fmt.Errorf("failed to write target file: %w", err)
		}
	}

	buf := make([]byte, 64*1024)
	written := int64(n)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		n, err := payload.Read(buf)
		if n > 0 {
			if _, werr := writeFull(targetFile, buf[:n]); werr != nil {
				return fmt.Errorf("failed to write target file: %w", werr)
			}
			written += int64(n)

			if backup.Size > 0 {
				percent := int((written * 100) / backup.Size)
				m.callOnProgress(percent)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to read backup file: %w", err)
		}
	}

	if err := verifyRestoredPayload(backup, payload); err != nil {
		return err
	}
	if err := targetFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync restored file: %w", err)
	}
	return nil
}

func verifyRestoredPayload(backup *Backup, payload *payloadReader) error {
	if backup.Size < 0 {
		return fmt.Errorf("invalid restored backup size: %d", backup.Size)
	}
	if payload.read != backup.Size {
		return fmt.Errorf("restored backup size mismatch: expected %d, got %d", backup.Size, payload.read)
	}
	if checksum := payload.crc.Sum32(); checksum != backup.Checksum {
		return fmt.Errorf("restored backup checksum mismatch: expected %d, got %d", backup.Checksum, checksum)
	}
	return nil
}

func (m *Manager) openBackupReader(backup *Backup) (io.ReadCloser, error) {
	path, err := m.managedBackupFilePath(backup.Destination)
	if err != nil {
		return nil, fmt.Errorf("invalid backup file: %w", err)
	}
	file, err := openRegularBackupFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open backup file: %w", err)
	}

	var reader io.Reader = file
	closers := []io.Closer{file}

	if backup.Encrypted || filepath.Ext(path) == ".enc" {
		encKey, err := loadBackupKey(m.config.KeyFile)
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("failed to load backup key: %w", err)
		}
		encReader, err := newEncryptedBackupReader(reader, encKey)
		clear(encKey)
		if err != nil {
			_ = file.Close()
			return nil, err
		}
		reader = encReader
		closers = append([]io.Closer{encReader}, closers...)
	}

	if isCompressedBackupPath(path) {
		gzReader, err := gzip.NewReader(reader)
		if err != nil {
			_ = (&compoundReadCloser{closers: closers}).Close()
			return nil, fmt.Errorf("failed to create gzip reader: %w", err)
		}
		reader = gzReader
		closers = append([]io.Closer{gzReader}, closers...)
	}

	if len(closers) == 1 {
		return file, nil
	}
	return &compoundReadCloser{Reader: reader, closers: closers}, nil
}

type compoundReadCloser struct {
	io.Reader
	closers []io.Closer
}

func (r *compoundReadCloser) Close() error {
	var closeErrs []error
	for _, closer := range r.closers {
		if err := closer.Close(); err != nil {
			closeErrs = append(closeErrs, err)
		}
	}
	return errors.Join(closeErrs...)
}

func (m *Manager) applyDeltaPayload(ctx context.Context, reader io.Reader, targetPath string) (err error) {
	buffered := bufio.NewReaderSize(reader, maxDeltaHeaderLineLen+1)
	headerLine, err := readDeltaHeaderLine(buffered)
	if err != nil {
		return fmt.Errorf("failed to read delta header: %w", err)
	}

	var header deltaHeader
	if err := json.Unmarshal(bytes.TrimSpace(headerLine), &header); err != nil {
		return fmt.Errorf("failed to decode delta header: %w", err)
	}
	if header.ChunkSize <= 0 || header.ChunkSize > deltaChunkSize || header.TargetSize < 0 {
		return fmt.Errorf("invalid delta header")
	}

	targetPath, err = cleanBackupFilePath(targetPath)
	if err != nil {
		return fmt.Errorf("invalid target file path: %w", err)
	}
	targetFile, err := openRestoreTargetForDelta(targetPath)
	if err != nil {
		return fmt.Errorf("failed to open target file for delta restore: %w", err)
	}
	defer func() {
		if closeErr := targetFile.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("failed to close restored file: %w", closeErr)
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var offset uint64
		err := binary.Read(buffered, binary.LittleEndian, &offset)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to read delta offset: %w", err)
		}

		var length uint32
		if err := binary.Read(buffered, binary.LittleEndian, &length); err != nil {
			return fmt.Errorf("failed to read delta length: %w", err)
		}
		if int(length) > header.ChunkSize {
			return fmt.Errorf("delta record length %d exceeds chunk size %d", length, header.ChunkSize)
		}
		if uint64(header.TargetSize) < offset || uint64(header.TargetSize)-offset < uint64(length) {
			return fmt.Errorf("delta record at offset %d with length %d exceeds target size %d", offset, length, header.TargetSize)
		}

		data := make([]byte, length)
		if _, err := io.ReadFull(buffered, data); err != nil {
			return fmt.Errorf("failed to read delta data: %w", err)
		}
		if _, err := writeFullAt(targetFile, data, int64(offset)); err != nil {
			return fmt.Errorf("failed to apply delta data: %w", err)
		}
	}

	if err := targetFile.Truncate(header.TargetSize); err != nil {
		return fmt.Errorf("failed to truncate restored file: %w", err)
	}
	if err := targetFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync restored file: %w", err)
	}

	return nil
}

func readDeltaHeaderLine(buffered *bufio.Reader) ([]byte, error) {
	headerLine, err := buffered.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) || len(headerLine) > maxDeltaHeaderLineLen {
		return nil, fmt.Errorf("delta header too large")
	}
	if err != nil {
		return nil, err
	}
	return headerLine, nil
}

func openRestoreTargetForDelta(path string) (*os.File, error) {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("restore target must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("restore target must be a regular file: %s", path)
	}

	file, err := os.OpenFile(path, os.O_RDWR, backupFilePerm) // #nosec G304 - restore target path is an explicit API argument and is validated before use.
	if err != nil {
		return nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("restore target must be a regular file: %s", path)
	}
	if !os.SameFile(info, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("restore target changed while opening: %s", path)
	}
	if err := file.Chmod(backupFilePerm); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func (m *Manager) findParentBackupID(backupType Type) string {
	m.metadata.mu.RLock()
	defer m.metadata.mu.RUnlock()

	var parent *Backup
	for _, backup := range m.metadata.Backups {
		if backup.CompletedAt.IsZero() {
			continue
		}
		if backupType == TypeDifferential && backup.Type != TypeFull {
			continue
		}
		// An incremental's parent must be a Full or Incremental (see
		// buildRestoreChain); never a Differential, or the backup would be
		// created successfully but be unrestorable. Keep parent selection in
		// lock-step with the restore-chain validation.
		if backupType == TypeIncremental && backup.Type == TypeDifferential {
			continue
		}
		if parent == nil || backup.CompletedAt.After(parent.CompletedAt) {
			parent = backup
		}
	}

	if parent == nil {
		return ""
	}
	return parent.ID
}

func (m *Manager) buildRestoreChain(backup *Backup) ([]*Backup, error) {
	if backup == nil {
		return nil, fmt.Errorf("backup not found")
	}
	if backup.ParentID == "" {
		return []*Backup{backup}, nil
	}

	m.metadata.mu.RLock()
	backupsByID := make(map[string]*Backup, len(m.metadata.Backups))
	for _, candidate := range m.metadata.Backups {
		backupsByID[candidate.ID] = candidate
	}
	m.metadata.mu.RUnlock()

	seen := map[string]bool{backup.ID: true}
	current := backup
	chain := []*Backup{backup}
	for current.ParentID != "" {
		parent, ok := backupsByID[current.ParentID]
		if !ok {
			return nil, fmt.Errorf("backup %s parent not found: %s", current.ID, current.ParentID)
		}
		if seen[parent.ID] {
			return nil, fmt.Errorf("backup chain contains a cycle at %s", parent.ID)
		}
		parentDestination, err := m.managedBackupFilePath(parent.Destination)
		if err != nil {
			return nil, fmt.Errorf("backup %s parent has invalid destination: %w", current.ID, err)
		}
		if _, err := os.Stat(parentDestination); err != nil {
			return nil, fmt.Errorf("backup %s parent file not found: %w", current.ID, err)
		}

		switch current.Type {
		case TypeIncremental:
			if parent.Type != TypeFull && parent.Type != TypeIncremental {
				return nil, fmt.Errorf("incremental backup %s has invalid parent type %v", current.ID, parent.Type)
			}
		case TypeDifferential:
			if parent.Type != TypeFull {
				return nil, fmt.Errorf("differential backup %s requires full parent, got %v", current.ID, parent.Type)
			}
		case TypeFull:
			return nil, fmt.Errorf("full backup %s cannot have a parent backup", current.ID)
		default:
			return nil, fmt.Errorf("unknown backup type %v for backup %s", current.Type, current.ID)
		}

		seen[parent.ID] = true
		chain = append(chain, parent)
		current = parent
	}

	for left, right := 0, len(chain)-1; left < right; left, right = left+1, right-1 {
		chain[left], chain[right] = chain[right], chain[left]
	}

	return chain, nil
}

func (m *Manager) metadataPath() string {
	return filepath.Join(m.config.BackupDir, metadataFileName)
}

func (m *Manager) managedBackupFilePath(path string) (string, error) {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return "", err
	}
	if err := rejectSymlinkPathComponents(filepath.Dir(path)); err != nil {
		return "", err
	}
	backupDir, err := filepath.Abs(filepath.Clean(m.config.BackupDir))
	if err != nil {
		return "", err
	}
	backupPath, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(backupDir, backupPath)
	if err != nil {
		return "", err
	}
	if rel == "." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || rel == ".." || filepath.IsAbs(rel) {
		return "", fmt.Errorf("backup file must be inside backup directory: %s", path)
	}

	info, err := os.Lstat(backupPath)
	if err != nil {
		if os.IsNotExist(err) {
			return backupPath, nil
		}
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("backup file must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("backup file must be a regular file: %s", path)
	}
	return backupPath, nil
}

func (m *Manager) backupWALDir(backupID string) (string, error) {
	if strings.TrimSpace(backupID) == "" {
		return "", fmt.Errorf("backup ID cannot be empty")
	}
	return safeChildPath(m.config.BackupDir, fmt.Sprintf("%s_wal", backupID))
}

func safeChildPath(parent, name string) (string, error) {
	parent, err := cleanBackupFilePath(parent)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("path name cannot be empty")
	}
	cleanName := filepath.Clean(name)
	if filepath.IsAbs(name) || cleanName == "." || cleanName == ".." || cleanName != name || cleanName != filepath.Base(name) {
		return "", fmt.Errorf("path name must not be absolute, dot, or contain directory components: %s", name)
	}
	return filepath.Join(parent, name), nil
}

func (m *Manager) loadMetadata() error {
	if err := prepareBackupDir(m.config.BackupDir, false); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("invalid backup directory: %w", err)
	}
	file, err := openBackupMetadataFile(m.metadataPath())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to open backup metadata: %w", err)
	}
	defer file.Close()

	var metadata Metadata
	if err := decodeBackupMetadata(file, &metadata); err != nil {
		return fmt.Errorf("failed to decode backup metadata: %w", err)
	}
	if metadata.Backups == nil {
		metadata.Backups = make([]*Backup, 0)
	}
	if err := m.validateLoadedMetadata(&metadata); err != nil {
		return fmt.Errorf("invalid backup metadata: %w", err)
	}

	m.metadata.mu.Lock()
	m.metadata.Backups = metadata.Backups
	m.metadata.mu.Unlock()

	return nil
}

func decodeBackupMetadata(reader io.Reader, metadata *Metadata) error {
	decoder := json.NewDecoder(io.LimitReader(reader, maxBackupMetadataBytes+1))
	if err := decoder.Decode(metadata); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return fmt.Errorf("backup metadata contains trailing JSON value")
		}
		return fmt.Errorf("backup metadata contains trailing data: %w", err)
	}
	return nil
}

func (m *Manager) validateLoadedMetadata(metadata *Metadata) error {
	if metadata == nil {
		return fmt.Errorf("metadata cannot be nil")
	}
	if len(metadata.Backups) > maxBackupMetadataItems {
		return fmt.Errorf("too many backup metadata entries: %d (max %d)", len(metadata.Backups), maxBackupMetadataItems)
	}

	seen := make(map[string]struct{}, len(metadata.Backups))
	for i, backup := range metadata.Backups {
		if backup == nil {
			return fmt.Errorf("backup entry %d cannot be nil", i)
		}
		if err := validateBackupMetadataField(backup.ID, "ID", false); err != nil {
			return fmt.Errorf("backup entry %d has invalid ID: %w", i, err)
		}
		if strings.TrimSpace(backup.ID) == "" {
			return fmt.Errorf("backup entry %d has empty ID", i)
		}
		if _, ok := seen[backup.ID]; ok {
			return fmt.Errorf("duplicate backup ID %q", backup.ID)
		}
		seen[backup.ID] = struct{}{}
		if err := validateBackupMetadataField(backup.ParentID, "parent ID", true); err != nil {
			return fmt.Errorf("backup %s has invalid parent ID: %w", backup.ID, err)
		}
		if err := validateBackupMetadataField(backup.Source, "source", true); err != nil {
			return fmt.Errorf("backup %s has invalid source: %w", backup.ID, err)
		}
		if err := validateBackupMetadataField(backup.Destination, "destination", true); err != nil {
			return fmt.Errorf("backup %s has invalid destination: %w", backup.ID, err)
		}

		switch backup.Type {
		case TypeFull, TypeIncremental, TypeDifferential:
		default:
			return fmt.Errorf("backup %s has invalid type %v", backup.ID, backup.Type)
		}
		if backup.Size < 0 {
			return fmt.Errorf("backup %s has invalid size %d", backup.ID, backup.Size)
		}
		if !backup.StartedAt.IsZero() && !backup.CompletedAt.IsZero() && backup.CompletedAt.Before(backup.StartedAt) {
			return fmt.Errorf("backup %s completed before it started", backup.ID)
		}
		if backup.Destination == "" {
			return fmt.Errorf("backup %s has empty destination", backup.ID)
		}
		if _, err := m.managedBackupFilePath(backup.Destination); err != nil {
			return fmt.Errorf("backup %s has invalid destination: %w", backup.ID, err)
		}
		if len(backup.WALFiles) > maxBackupMetadataWALs {
			return fmt.Errorf("backup %s has too many WAL files: %d (max %d)", backup.ID, len(backup.WALFiles), maxBackupMetadataWALs)
		}
		if backup.WALPathIsFile && len(backup.WALFiles) != 1 {
			return fmt.Errorf("backup %s single-file WAL metadata must contain exactly one WAL file, got %d", backup.ID, len(backup.WALFiles))
		}
		for _, walFile := range backup.WALFiles {
			if err := validateBackupMetadataField(walFile, "WAL file name", false); err != nil {
				return fmt.Errorf("backup %s has invalid WAL file name %q: %w", backup.ID, walFile, err)
			}
			if _, err := safeChildPath("wal", walFile); err != nil {
				return fmt.Errorf("backup %s has invalid WAL file name %q: %w", backup.ID, walFile, err)
			}
		}
	}
	return nil
}

func validateBackupMetadataField(value string, name string, allowEmpty bool) error {
	if !allowEmpty && strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s cannot be empty", name)
	}
	if len(value) > maxBackupMetadataField {
		return fmt.Errorf("%s is too large: %d bytes (max %d)", name, len(value), maxBackupMetadataField)
	}
	return nil
}

func openBackupMetadataFile(path string) (*os.File, error) {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("backup metadata must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("backup metadata must be a regular file: %s", path)
	}
	if info.Size() > maxBackupMetadataBytes {
		return nil, fmt.Errorf("backup metadata is too large: %d bytes (max %d)", info.Size(), maxBackupMetadataBytes)
	}

	file, err := os.Open(path) // #nosec G304 - metadata path is derived from explicit backup configuration and validated before use.
	if err != nil {
		return nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("backup metadata must be a regular file: %s", path)
	}
	if openedInfo.Size() > maxBackupMetadataBytes {
		_ = file.Close()
		return nil, fmt.Errorf("backup metadata is too large: %d bytes (max %d)", openedInfo.Size(), maxBackupMetadataBytes)
	}
	if !os.SameFile(info, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("backup metadata changed while opening: %s", path)
	}
	if err := file.Chmod(backupFilePerm); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func (m *Manager) saveMetadataLocked() error {
	if err := prepareBackupDir(m.config.BackupDir, false); err != nil {
		if os.IsNotExist(err) && len(m.metadata.Backups) == 0 {
			return nil
		}
		return fmt.Errorf("failed to validate backup directory: %w", err)
	}

	path := m.metadataPath()
	file, tmpPath, err := createSecureTempFile(path)
	if err != nil {
		return fmt.Errorf("failed to create backup metadata file: %w", err)
	}

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(m.metadata); err != nil {
		_ = file.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to encode backup metadata: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to sync backup metadata: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to close backup metadata: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to replace backup metadata: %w", err)
	}
	if err := syncParentDir(path); err != nil {
		return fmt.Errorf("failed to sync backup metadata directory: %w", err)
	}

	return nil
}

// ListBackups returns all backups
func (m *Manager) ListBackups() []*Backup {
	m.metadata.mu.RLock()
	defer m.metadata.mu.RUnlock()

	result := make([]*Backup, len(m.metadata.Backups))
	for i, backup := range m.metadata.Backups {
		result[i] = cloneBackup(backup)
	}
	return result
}

// GetBackup returns a specific backup by ID
func (m *Manager) GetBackup(backupID string) *Backup {
	m.metadata.mu.RLock()
	defer m.metadata.mu.RUnlock()

	for _, b := range m.metadata.Backups {
		if b.ID == backupID {
			return cloneBackup(b)
		}
	}
	return nil
}

func cloneBackup(backup *Backup) *Backup {
	if backup == nil {
		return nil
	}
	cloned := *backup
	if backup.WALFiles != nil {
		cloned.WALFiles = make([]string, len(backup.WALFiles))
		copy(cloned.WALFiles, backup.WALFiles)
	}
	if backup.EncryptionSalt != nil {
		cloned.EncryptionSalt = append([]byte(nil), backup.EncryptionSalt...)
	}
	return &cloned
}

// DeleteBackup deletes a backup
func (m *Manager) DeleteBackup(backupID string) error {
	if err := m.ensureMetadataLoaded(); err != nil {
		return err
	}

	m.metadata.mu.Lock()
	defer m.metadata.mu.Unlock()

	for i, b := range m.metadata.Backups {
		if b.ID == backupID {
			if dependent := findDependentBackupLocked(m.metadata.Backups, backupID); dependent != "" {
				return fmt.Errorf("cannot delete backup %s: required by backup %s", backupID, dependent)
			}

			destination, err := m.managedBackupFilePath(b.Destination)
			if err != nil {
				return fmt.Errorf("invalid backup file: %w", err)
			}
			var walDir string
			if len(b.WALFiles) > 0 {
				walDir, err = m.backupWALDir(backupID)
				if err != nil {
					return err
				}
			}

			// Remove backup file
			if err := os.Remove(destination); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("failed to remove backup file: %w", err)
			}

			// Remove WAL files
			if walDir != "" {
				if err := os.RemoveAll(walDir); err != nil {
					return fmt.Errorf("failed to remove backup WAL directory: %w", err)
				}
			}

			// Remove from metadata
			m.metadata.Backups = append(m.metadata.Backups[:i], m.metadata.Backups[i+1:]...)
			if err := m.saveMetadataLocked(); err != nil {
				return fmt.Errorf("failed to save backup metadata: %w", err)
			}
			return nil
		}
	}

	return fmt.Errorf("backup not found: %s", backupID)
}

// cleanupOldBackups removes old backups based on retention policy
func (m *Manager) cleanupOldBackups() error {
	if err := m.ensureMetadataLoaded(); err != nil {
		return err
	}

	if m.config.MaxBackups == 0 && m.config.RetentionPeriod == 0 {
		return nil
	}

	m.metadata.mu.Lock()
	defer m.metadata.mu.Unlock()

	if len(m.metadata.Backups) == 0 {
		return nil
	}

	// Sort backups by time (newest first)
	sorted := make([]*Backup, len(m.metadata.Backups))
	copy(sorted, m.metadata.Backups)
	for i := 0; i < len(sorted)-1; i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[i].CompletedAt.Before(sorted[j].CompletedAt) {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}

	now := time.Now()
	var toDelete []*Backup

	// Check max backups
	if m.config.MaxBackups > 0 && len(sorted) > m.config.MaxBackups {
		toDelete = append(toDelete, sorted[m.config.MaxBackups:]...)
	}

	// Check retention period
	if m.config.RetentionPeriod > 0 {
		for _, b := range sorted {
			if now.Sub(b.CompletedAt) > m.config.RetentionPeriod {
				// Check if already marked for deletion
				alreadyMarked := false
				for _, d := range toDelete {
					if d.ID == b.ID {
						alreadyMarked = true
						break
					}
				}
				if !alreadyMarked {
					toDelete = append(toDelete, b)
				}
			}
		}
	}
	toDelete = filterRequiredBackupDeletes(m.metadata.Backups, toDelete)

	// Delete marked backups
	type cleanupTarget struct {
		backup      *Backup
		destination string
		walDir      string
	}
	targets := make([]cleanupTarget, 0, len(toDelete))
	for _, b := range toDelete {
		target := cleanupTarget{backup: b}
		if b.Destination != "" {
			destination, err := m.managedBackupFilePath(b.Destination)
			if err != nil {
				return fmt.Errorf("invalid old backup file %s: %w", b.Destination, err)
			}
			target.destination = destination
		}
		if len(b.WALFiles) > 0 {
			walDir, err := m.backupWALDir(b.ID)
			if err != nil {
				return err
			}
			target.walDir = walDir
		}
		targets = append(targets, target)
	}

	changed := false
	for _, target := range targets {
		b := target.backup
		if target.destination != "" {
			if err := os.Remove(target.destination); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("failed to remove old backup file %s: %w", target.destination, err)
			}
		}
		if target.walDir != "" {
			if err := os.RemoveAll(target.walDir); err != nil {
				return fmt.Errorf("failed to remove old backup WAL directory %s: %w", target.walDir, err)
			}
		}

		// Remove from metadata
		for i, meta := range m.metadata.Backups {
			if meta.ID == b.ID {
				m.metadata.Backups = append(m.metadata.Backups[:i], m.metadata.Backups[i+1:]...)
				changed = true
				break
			}
		}
	}

	if changed {
		if err := m.saveMetadataLocked(); err != nil {
			return fmt.Errorf("failed to save backup metadata: %w", err)
		}
	}

	return nil
}

func findDependentBackupLocked(backups []*Backup, backupID string) string {
	for _, backup := range backups {
		if backup != nil && backup.ParentID == backupID {
			return backup.ID
		}
	}
	return ""
}

func filterRequiredBackupDeletes(backups []*Backup, toDelete []*Backup) []*Backup {
	if len(toDelete) == 0 {
		return toDelete
	}

	deleteIDs := make(map[string]struct{}, len(toDelete))
	backupsByID := make(map[string]*Backup, len(backups))
	for _, backup := range backups {
		if backup == nil {
			continue
		}
		backupsByID[backup.ID] = backup
	}
	for _, backup := range toDelete {
		if backup == nil {
			continue
		}
		deleteIDs[backup.ID] = struct{}{}
	}

	required := make(map[string]struct{})
	for _, backup := range backups {
		if backup == nil {
			continue
		}
		if _, deleting := deleteIDs[backup.ID]; deleting {
			continue
		}
		for parentID := backup.ParentID; parentID != ""; {
			if _, requiredAlready := required[parentID]; requiredAlready {
				break
			}
			parent, ok := backupsByID[parentID]
			if !ok {
				break
			}
			required[parentID] = struct{}{}
			parentID = parent.ParentID
		}
	}

	filtered := toDelete[:0]
	for _, backup := range toDelete {
		if backup == nil {
			continue
		}
		if _, needed := required[backup.ID]; needed {
			continue
		}
		filtered = append(filtered, backup)
	}
	return filtered
}

// IsBackupInProgress returns true if a backup is currently running
func (m *Manager) IsBackupInProgress() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeBackup
}

// Helper functions

func generateBackupID() string {
	return fmt.Sprintf("backup_%d", time.Now().UnixNano())
}

func copyFile(srcPath, dstPath string) error {
	srcPath, err := cleanBackupFilePath(srcPath)
	if err != nil {
		return err
	}
	srcFile, err := openRegularBackupFile(srcPath)
	if err != nil {
		return err
	}
	defer srcFile.Close()

	dstFile, tmpPath, err := createSecureTempFile(dstPath)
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

	if _, err = io.Copy(dstFile, srcFile); err != nil {
		return err
	}
	if err := dstFile.Sync(); err != nil {
		return err
	}
	if err := dstFile.Close(); err != nil {
		return err
	}
	dstClosed = true
	if err := replaceTempFile(tmpPath, dstPath); err != nil {
		return err
	}
	tmpPath = ""
	return nil
}

func openRegularBackupFile(path string) (*os.File, error) {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("backup source must not be a symlink: %s", path)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("backup source must be a regular file: %s", path)
	}

	file, err := os.Open(path) // #nosec G304 - path is cleaned and validated as a regular file before use.
	if err != nil {
		return nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("backup source must be a regular file: %s", path)
	}
	if !os.SameFile(info, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("backup source changed while opening: %s", path)
	}
	return file, nil
}

func prepareBackupDir(path string, create bool) error {
	return prepareSecureDir(path, create, "backup directory")
}

func prepareRestoreDir(path string, create bool) error {
	return prepareSecureDir(path, create, "restore directory")
}

func prepareSecureDir(path string, create bool, label string) error {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return err
	}
	if err := rejectSymlinkPathComponents(path); err != nil {
		return err
	}

	info, statErr := os.Lstat(path)
	preexisting := statErr == nil
	if statErr != nil {
		if os.IsNotExist(statErr) && !create {
			return statErr
		}
		if !os.IsNotExist(statErr) {
			return fmt.Errorf("failed to stat %s: %w", label, statErr)
		}
	}
	if preexisting {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s must not be a symlink: %s", label, path)
		}
		if !info.IsDir() {
			return fmt.Errorf("%s must be a directory: %s", label, path)
		}
	}

	if create {
		if err := os.MkdirAll(path, backupDirPerm); err != nil {
			return err
		}
		if err := os.Chmod(path, backupDirPerm); err != nil { // #nosec G302 -- a directory needs its execute bit
			return err
		}
	}

	openedInfo, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !openedInfo.IsDir() {
		return fmt.Errorf("%s must be a directory: %s", label, path)
	}
	if preexisting && !os.SameFile(info, openedInfo) {
		return fmt.Errorf("%s changed while opening: %s", label, path)
	}
	return nil
}

func rejectSymlinkPathComponents(path string) error {
	path = filepath.Clean(path)
	if path == "." || path == string(os.PathSeparator) {
		return nil
	}

	var current string
	if filepath.IsAbs(path) {
		current = string(os.PathSeparator)
		path = strings.TrimPrefix(path, string(os.PathSeparator))
	} else {
		current = "."
	}

	for _, part := range strings.Split(path, string(os.PathSeparator)) {
		if part == "" || part == "." {
			continue
		}
		if current == string(os.PathSeparator) {
			current = filepath.Join(current, part)
		} else {
			current = filepath.Join(current, part)
		}
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("failed to stat backup directory component: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("backup directory component must not be a symlink: %s", current)
		}
	}
	return nil
}

func createSecureTempFile(path string) (*os.File, string, error) {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return nil, "", err
	}
	dir := filepath.Dir(path)
	if err := rejectSymlinkPathComponents(dir); err != nil {
		return nil, "", err
	}
	base := filepath.Base(path)
	file, err := os.CreateTemp(dir, "."+base+".tmp-*") // #nosec G304 - path is cleaned and temp file stays in the destination directory.
	if err != nil {
		return nil, "", err
	}
	if err := file.Chmod(backupFilePerm); err != nil {
		_ = file.Close()
		_ = os.Remove(file.Name())
		return nil, "", err
	}
	return file, file.Name(), nil
}

func replaceTempFile(tmpPath, dstPath string) error {
	dstPath, err := cleanBackupFilePath(dstPath)
	if err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		return err
	}
	return syncParentDir(dstPath)
}

func createSecureFile(path string) (*os.File, error) {
	path, err := cleanBackupFilePath(path)
	if err != nil {
		return nil, err
	}
	if err := rejectSymlinkPathComponents(filepath.Dir(path)); err != nil {
		return nil, err
	}

	info, statErr := os.Lstat(path)
	preexisting := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, statErr
	}
	if preexisting {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("target file must not be a symlink: %s", path)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("target file must be a regular file: %s", path)
		}
	}

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, backupFilePerm) // #nosec G304 - path is cleaned and created with restrictive permissions.
	if err != nil {
		return nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("target file must be a regular file: %s", path)
	}
	if preexisting && !os.SameFile(info, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("target file changed while opening: %s", path)
	}
	if err := file.Chmod(backupFilePerm); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func cleanBackupFilePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("path cannot be empty")
	}
	return filepath.Clean(path), nil
}

func syncParentDir(path string) error {
	dir := filepath.Dir(path)
	// #nosec G304 -- caller path is already validated by the backup path helpers.
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}
