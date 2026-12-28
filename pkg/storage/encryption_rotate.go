package storage

import (
	"fmt"
	"os"
	"path/filepath"
)

// RotateEncryptedDatabase re-encrypts a closed encrypted database file from
// oldCfg to newCfg using a temporary file and atomic rename. It refuses to
// run if an uncheckpointed (non-empty) WAL file exists beside dbPath, because
// WAL records are encrypted with the old key and must be checkpointed first.
//
// Callers must ensure no other process or handle has dbPath open, and should
// retain a verified backup until rotation completes.
func RotateEncryptedDatabase(dbPath string, oldCfg, newCfg *EncryptionConfig) error {
	if dbPath == "" {
		return fmt.Errorf("database path is required")
	}
	if oldCfg == nil || !oldCfg.Enabled {
		return fmt.Errorf("old encryption config must be enabled")
	}
	if newCfg == nil || !newCfg.Enabled {
		return fmt.Errorf("new encryption config must be enabled")
	}
	if err := validateEncryptionConfig(oldCfg); err != nil {
		return fmt.Errorf("old encryption config: %w", err)
	}
	if err := validateEncryptionConfig(newCfg); err != nil {
		return fmt.Errorf("new encryption config: %w", err)
	}

	oldCopy := cloneEncryptionConfig(oldCfg)
	if len(oldCopy.Salt) == 0 {
		salt, err := LoadSaltReadOnly(dbPath)
		if err != nil {
			return fmt.Errorf("load existing salt: %w", err)
		}
		oldCopy.Salt = salt
	}
	newCopy := cloneEncryptionConfig(newCfg)

	srcDisk, err := OpenDiskReadOnly(dbPath)
	if err != nil {
		return fmt.Errorf("open source database: %w", err)
	}
	srcEnc, err := NewEncryptedBackend(srcDisk, oldCopy)
	if err != nil {
		_ = srcDisk.Close()
		return fmt.Errorf("initialize old cipher: %w", err)
	}
	defer func() { _ = srcEnc.Close() }()

	walPath := dbPath + ".wal"
	if hasUncheckpointed, err := WALHasUncheckpointedRecords(walPath, srcEnc.cipher); err != nil {
		return fmt.Errorf("check WAL: %w", err)
	} else if hasUncheckpointed {
		return fmt.Errorf("cannot rotate key while uncheckpointed WAL exists (%s); open read-write and checkpoint first", walPath)
	}

	rawSize := srcDisk.Size()
	encPageSize := int64(PageSize + srcEnc.cipher.NonceSize() + srcEnc.cipher.Overhead())
	if rawSize%encPageSize != 0 {
		return fmt.Errorf("source encrypted file size %d is not a multiple of encrypted page size %d", rawSize, encPageSize)
	}
	numPages := rawSize / encPageSize

	dir := filepath.Dir(dbPath)
	if err := prepareAtomicFileDir(dir); err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, ".cobaltdb-rekey-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp file placeholder: %w", err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	dstDisk, err := OpenDisk(tmpPath)
	if err != nil {
		return fmt.Errorf("open temp database: %w", err)
	}
	dstEnc, err := NewEncryptedBackend(dstDisk, newCopy)
	if err != nil {
		_ = dstDisk.Close()
		return fmt.Errorf("initialize new cipher: %w", err)
	}

	buf := make([]byte, PageSize)
	for p := int64(0); p < numPages; p++ {
		off := p * int64(PageSize)
		if _, err := srcEnc.ReadAt(buf, off); err != nil {
			_ = dstEnc.Close()
			return fmt.Errorf("decrypt page %d: %w", p, err)
		}
		if _, err := dstEnc.WriteAt(buf, off); err != nil {
			_ = dstEnc.Close()
			return fmt.Errorf("encrypt page %d: %w", p, err)
		}
	}

	if err := dstEnc.Sync(); err != nil {
		_ = dstEnc.Close()
		return fmt.Errorf("sync rotated database: %w", err)
	}
	if err := dstEnc.Close(); err != nil {
		return fmt.Errorf("close rotated database: %w", err)
	}
	if err := srcEnc.Close(); err != nil {
		return fmt.Errorf("close source database: %w", err)
	}

	if err := PersistSalt(dbPath, dstEnc.config.Salt); err != nil {
		return fmt.Errorf("persist new salt: %w", err)
	}
	if err := os.Rename(tmpPath, dbPath); err != nil {
		// Restore previous salt on rename failure so the existing DB stays readable.
		_ = PersistSalt(dbPath, oldCopy.Salt)
		return fmt.Errorf("replace database file: %w", err)
	}
	cleanupTmp = false
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("sync directory: %w", err)
	}
	return nil
}
