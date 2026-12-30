package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// DiskBackend implements the Backend interface using file I/O
type DiskBackend struct {
	file     diskFile
	filePath string
	fileSize int64
	mu       sync.RWMutex
	// journal keeps the rollback journal (see journal.go); nil for test fakes.
	journal *rollbackJournal
	// failure, once set, refuses every later write: the journal's state
	// on disk is unknown (failWritesLocked, journal.go).
	failure  error
	readOnly bool
}

// ErrReadOnlyBackend is returned when WriteAt or Truncate is called on a
// backend opened with OpenDiskReadOnly.
var ErrReadOnlyBackend = errors.New("storage backend is read-only")

type diskFile interface {
	diskAtWriter
	ReadAt([]byte, int64) (int, error)
	Stat() (os.FileInfo, error)
	Chmod(os.FileMode) error
	Sync() error
	Truncate(int64) error
	Close() error
}

// errFileLocked reports that another open handle (normally another process)
// already owns the database file.
var errFileLocked = errors.New("database file is locked by another process")

var diskOpenFile = func(path string, flag int, perm os.FileMode) (diskFile, error) {
	return os.OpenFile(path, flag, perm) // #nosec G304 -- OS seam for the data file; OpenDisk cleans the operator-configured path and rejects symlink components before calling this.
}

// OpenDisk opens or creates a disk-based storage backend
func OpenDisk(path string) (*DiskBackend, error) {
	cleanPath := filepath.Clean(path)
	if err := rejectStoragePathSymlinkComponents(filepath.Dir(cleanPath), "database directory"); err != nil {
		return nil, err
	}
	info, statErr := storageFSOps.lstat(cleanPath)
	preexisting := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, fmt.Errorf("failed to stat file: %w", statErr)
	}
	if preexisting {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("database file must not be a symlink: %s", cleanPath)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("database file must be a regular file: %s", cleanPath)
		}
	}

	flags := os.O_RDWR
	if !preexisting {
		flags |= os.O_CREATE | os.O_EXCL
	}

	// #nosec G304 -- Path is provided by trusted application configuration and validated before use.
	file, err := diskOpenFile(cleanPath, flags, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}

	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to stat file: %w", err)
	}
	if !stat.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("database file must be a regular file: %s", cleanPath)
	}
	if preexisting && !storageFSOps.sameFile(info, stat) {
		_ = file.Close()
		return nil, fmt.Errorf("database file changed while opening: %s", cleanPath)
	}
	// Exclusive ownership for the life of this handle. Two processes that
	// both open the file keep independent caches, catalogs and WALs and
	// silently overwrite each other's acknowledged writes, so a second opener
	// must be refused before it reads or writes anything. Test fakes without
	// a file descriptor skip the lock.
	if fdFile, ok := file.(interface{ Fd() uintptr }); ok {
		if err := lockFileExclusive(fdFile.Fd()); err != nil {
			_ = file.Close()
			if errors.Is(err, errFileLocked) {
				return nil, fmt.Errorf("%w: %s", errFileLocked, cleanPath)
			}
			return nil, fmt.Errorf("failed to lock database file: %w", err)
		}
	}
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to set database file permissions: %w", err)
	}
	journalPath := JournalPath(cleanPath)
	if !preexisting {
		// A journal left by a deleted database must not be applied to this one.
		if err := os.Remove(journalPath); err != nil && !os.IsNotExist(err) {
			_ = file.Close()
			return nil, fmt.Errorf("failed to remove stale journal: %w", err)
		}
		if err := syncDiskParentDir(cleanPath); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("failed to sync database directory: %w", err)
		}
	} else if err := recoverJournal(file, journalPath); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to roll back interrupted writes: %w", err)
	}
	if stat, err = file.Stat(); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to stat file: %w", err)
	}

	return &DiskBackend{
		file:     file,
		filePath: cleanPath,
		fileSize: stat.Size(),
		journal: &rollbackJournal{
			path:      journalPath,
			epochSize: stat.Size(),
			covered:   make(map[int64]int),
		},
	}, nil
}

// OpenDiskReadOnly opens an existing database file with os.O_RDONLY and a
// shared advisory lock so multiple read-only readers can access chmod 0444
// files or read-only mounts concurrently without mutating disk state.
func OpenDiskReadOnly(path string) (*DiskBackend, error) {
	cleanPath := filepath.Clean(path)
	if err := rejectStoragePathSymlinkComponents(filepath.Dir(cleanPath), "database directory"); err != nil {
		return nil, err
	}
	info, statErr := storageFSOps.lstat(cleanPath)
	if statErr != nil {
		return nil, fmt.Errorf("failed to stat file: %w", statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("database file must not be a symlink: %s", cleanPath)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("database file must be a regular file: %s", cleanPath)
	}

	// #nosec G304 -- Path is validated above.
	file, err := diskOpenFile(cleanPath, os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to open file read-only: %w", err)
	}

	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to stat file: %w", err)
	}
	if !stat.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("database file must be a regular file: %s", cleanPath)
	}
	if !storageFSOps.sameFile(info, stat) {
		_ = file.Close()
		return nil, fmt.Errorf("database file changed while opening: %s", cleanPath)
	}
	if fdFile, ok := file.(interface{ Fd() uintptr }); ok {
		if err := lockFileShared(fdFile.Fd()); err != nil {
			_ = file.Close()
			if errors.Is(err, errFileLocked) {
				return nil, fmt.Errorf("%w: %s", errFileLocked, cleanPath)
			}
			return nil, fmt.Errorf("failed to lock database file: %w", err)
		}
	}
	// Refuse opening read-only if an unrecovered rollback journal exists:
	// rolling back interrupted writes requires read-write recovery first.
	if jInfo, jErr := os.Stat(JournalPath(cleanPath)); jErr == nil && jInfo.Size() > 0 {
		_ = file.Close()
		return nil, fmt.Errorf("cannot open read-only: database %s has an unrecovered rollback journal; open read-write first to recover", cleanPath)
	}

	return &DiskBackend{
		file:     file,
		filePath: cleanPath,
		fileSize: stat.Size(),
		readOnly: true,
	}, nil
}

func syncDiskParentDir(path string) error {
	// filepath.Dir of a cleaned path never returns "" for a non-empty input.
	dir := filepath.Dir(path)
	if err := rejectStoragePathSymlinkComponents(dir, "database directory"); err != nil {
		return err
	}
	// rejectStoragePathSymlinkComponents above verified that dir is a real
	// directory with no symlink components; reopen and sync for durability.
	file, err := storageFSOps.open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	// Stat one more time under the opened fd to catch TOCTOU directory swaps.
	openedInfo, err := file.Stat()
	if err != nil {
		return err
	}
	if !openedInfo.IsDir() {
		return fmt.Errorf("database directory must be a directory: %s", dir)
	}
	return file.Sync()
}

// ReadAt reads data from the file at the specified offset
func (d *DiskBackend) ReadAt(buf []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, ErrInvalidOffset
	}

	d.mu.RLock()
	if d.journal != nil && d.journal.overlapsPending(offset, len(buf)) {
		// A held-back write covers this range: write it out first.
		d.mu.RUnlock()
		d.mu.Lock()
		err := ErrBackendClosed
		if d.file != nil {
			err = d.flushPendingLocked()
		}
		d.mu.Unlock()
		if err != nil {
			return 0, err
		}
		d.mu.RLock()
	}
	defer d.mu.RUnlock()

	if d.file == nil {
		return 0, ErrBackendClosed
	}

	return d.file.ReadAt(buf, offset)
}

// WriteAt writes data to the file at the specified offset
func (d *DiskBackend) WriteAt(buf []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, ErrInvalidOffset
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.file == nil {
		return 0, ErrBackendClosed
	}
	if d.readOnly {
		return 0, ErrReadOnlyBackend
	}
	if d.failure != nil {
		return 0, d.failure
	}

	if len(buf) == 0 {
		return 0, nil
	}

	if j := d.journal; j != nil {
		if err := d.journalRange(offset, len(buf)); err != nil {
			return 0, err
		}
		if j.unsynced || len(j.pending) > 0 {
			// The original bytes are not durable in the journal yet, or an
			// earlier write is held back: hold this one back too, in order.
			j.pending = append(j.pending, pendingWrite{offset: offset, data: append([]byte(nil), buf...)})
			j.pendBytes += len(buf)
			if end := offset + int64(len(buf)); end > d.fileSize {
				d.fileSize = end
			}
			if j.pendBytes >= pendingFlushBytes {
				if err := d.flushPendingLocked(); err != nil {
					return 0, err
				}
			}
			return len(buf), nil
		}
	}

	n, err := writeDiskFullAt(d.file, buf, offset)
	if err == nil && DataWriteTestHook != nil {
		DataWriteTestHook(d.filePath)
	}

	// Update file size if we wrote past the end
	endOffset := offset + int64(n)
	if n > 0 && endOffset > d.fileSize {
		d.fileSize = endOffset
	}

	return n, err
}

type diskAtWriter interface {
	WriteAt([]byte, int64) (int, error)
}

func writeDiskFullAt(writer diskAtWriter, buf []byte, offset int64) (int, error) {
	n, err := writer.WriteAt(buf, offset)
	if err != nil {
		return n, err
	}
	if n != len(buf) {
		return n, fmt.Errorf("%w: wrote %d of %d bytes at offset %d", io.ErrShortWrite, n, len(buf), offset)
	}
	return n, nil
}

// Sync ensures all data is written to disk
func (d *DiskBackend) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.file == nil {
		return ErrBackendClosed
	}
	if d.readOnly {
		return nil
	}
	if d.failure != nil {
		return d.failure
	}
	if err := d.flushPendingLocked(); err != nil {
		return err
	}

	return d.file.Sync()
}

// Size returns the current file size
func (d *DiskBackend) Size() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.fileSize
}

// Truncate resizes the file
func (d *DiskBackend) Truncate(size int64) error {
	if size < 0 {
		return ErrInvalidSize
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if d.file == nil {
		return ErrBackendClosed
	}
	if d.readOnly {
		return ErrReadOnlyBackend
	}
	if d.failure != nil {
		return d.failure
	}
	if j := d.journal; j != nil && size < j.epochSize {
		if err := d.journalRange(size, int(j.epochSize-size)); err != nil {
			return err
		}
	}
	if err := d.flushPendingLocked(); err != nil {
		return err
	}

	if err := d.file.Truncate(size); err != nil {
		return err
	}

	d.fileSize = size
	return nil
}

// Close closes the file
func (d *DiskBackend) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.file == nil {
		return nil
	}

	if d.readOnly {
		closeErr := d.file.Close()
		d.file = nil
		return closeErr
	}

	pendErr := d.flushPendingLocked()
	syncErr := d.file.Sync()
	closeErr := d.file.Close()
	d.file = nil
	var journalErr error
	if d.journal != nil {
		journalErr = d.journal.close()
	}
	return errors.Join(pendErr, syncErr, closeErr, journalErr)
}
