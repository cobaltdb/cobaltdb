package storage

import (
	"bufio"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	walArchivePrefix = "wal_"
	walArchiveSuffix = ".wal"
)

// WALArchiveReplayResult describes the outcome of replaying archived WAL
// segments from a WAL archive directory.
type WALArchiveReplayResult struct {
	SegmentsReplayed int
	ReplayOps        []WALReplayOp
	LastLSN          uint64
	HitBound         bool
}

// SetArchiveDir configures continuous WAL archiving for this WAL. Before
// Checkpoint or CheckpointBefore truncates or rotates the active log, the
// retired WAL prefix is copied atomically into dir as
// wal_<firstLSN>_<lastLSN>.wal. Passing an empty string disables archiving.
func (w *WAL) SetArchiveDir(dir string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	dir = strings.TrimSpace(dir)
	if dir == "" {
		w.archiveDir = ""
		return nil
	}
	cleanDir := filepath.Clean(dir)
	if info, err := os.Lstat(cleanDir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("WAL archive directory must not be a symlink: %s", cleanDir)
		}
		if !info.IsDir() {
			return fmt.Errorf("WAL archive path is not a directory: %s", cleanDir)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat WAL archive directory: %w", err)
	} else {
		if err := os.MkdirAll(cleanDir, 0700); err != nil {
			return fmt.Errorf("create WAL archive directory: %w", err)
		}
	}
	w.archiveDir = cleanDir
	return nil
}

// ArchiveDir returns the configured WAL archive directory, or "" if disabled.
func (w *WAL) ArchiveDir() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.archiveDir
}

// inspectSegmentRange scans record headers in [0, byteLen) without decrypting
// payloads to determine the first and last LSN and whether the segment holds
// any non-checkpoint records worth archiving. Caller holds w.mu.
func (w *WAL) inspectSegmentRange(byteLen int64) (firstLSN, lastLSN uint64, hasData bool, err error) {
	if byteLen < walHeaderSize+4 {
		return 0, 0, false, nil
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return 0, 0, false, fmt.Errorf("seek WAL for archive scan: %w", err)
	}
	r := bufio.NewReader(io.LimitReader(w.file, byteLen))
	var hdr [walHeaderSize]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return 0, 0, false, fmt.Errorf("read WAL header for archive scan: %w", err)
		}
		lsn := binary.LittleEndian.Uint64(hdr[0:8])
		rawType := hdr[16]
		var dataLen int64
		if rawType&walLongRecordFlag != 0 {
			dataLen = int64(binary.LittleEndian.Uint32(hdr[17:21]))
		} else {
			dataLen = int64(binary.LittleEndian.Uint16(hdr[23:25]))
		}
		if dataLen > walMaxRecordDataSize {
			return 0, 0, false, fmt.Errorf("%w: archive scan record length %d exceeds limit", ErrWALCorrupted, dataLen)
		}
		skip := dataLen + 4
		if n, err := io.CopyN(io.Discard, r, skip); err != nil || n != skip {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return 0, 0, false, fmt.Errorf("skip WAL payload for archive scan: %w", err)
		}
		if firstLSN == 0 {
			firstLSN = lsn
		}
		lastLSN = lsn
		recType := WALRecordType(rawType &^ (walLongRecordFlag | walTimestampFlag))
		if recType != WALCheckpoint {
			hasData = true
		}
	}
	return firstLSN, lastLSN, hasData, nil
}

// archiveSegmentLocked atomically copies [0, byteLen) of the active WAL into
// w.archiveDir before truncation or rotation. Caller holds w.mu.
func (w *WAL) archiveSegmentLocked(byteLen int64) (archiveErr error) {
	if w.archiveDir == "" || byteLen <= 0 {
		return nil
	}
	defer func() {
		if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
			archiveErr = errors.Join(archiveErr, fmt.Errorf("restore WAL append position after archive: %w", err))
		}
	}()

	firstLSN, lastLSN, hasData, err := w.inspectSegmentRange(byteLen)
	if err != nil {
		return err
	}
	if !hasData || firstLSN == 0 {
		return nil
	}

	if err := os.MkdirAll(w.archiveDir, 0700); err != nil {
		return fmt.Errorf("ensure WAL archive directory: %w", err)
	}

	finalName := fmt.Sprintf("%s%020d_%020d%s", walArchivePrefix, firstLSN, lastLSN, walArchiveSuffix)
	finalPath := filepath.Join(w.archiveDir, finalName)
	tmpPath := filepath.Join(w.archiveDir, fmt.Sprintf(".%s.tmp.%d", finalName, time.Now().UnixNano()))

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek WAL for archive copy: %w", err)
	}
	// #nosec G304 -- path derived from validated archiveDir and fixed numeric LSN format.
	tmp, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create WAL archive temp file: %w", err)
	}
	cleanup := func(cause error) error {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return cause
	}
	if _, err := io.CopyN(tmp, w.file, byteLen); err != nil {
		return cleanup(fmt.Errorf("copy WAL segment to archive: %w", err))
	}
	if err := tmp.Sync(); err != nil {
		return cleanup(fmt.Errorf("sync WAL archive segment: %w", err))
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close WAL archive segment: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("publish WAL archive segment: %w", err)
	}
	if err := syncDir(w.archiveDir); err != nil {
		return fmt.Errorf("sync WAL archive directory: %w", err)
	}
	return nil
}

// ListWALArchiveSegments returns sorted absolute paths of archived WAL segments
// (wal_*.wal) in archiveDir. Temporary files are ignored.
func ListWALArchiveSegments(archiveDir string) ([]string, error) {
	cleanDir := filepath.Clean(strings.TrimSpace(archiveDir))
	if cleanDir == "" || cleanDir == "." {
		return nil, fmt.Errorf("WAL archive directory is empty")
	}
	entries, err := os.ReadDir(cleanDir)
	if err != nil {
		return nil, fmt.Errorf("read WAL archive directory: %w", err)
	}
	var names []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, walArchivePrefix) && strings.HasSuffix(name, walArchiveSuffix) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = filepath.Join(cleanDir, name)
	}
	return paths, nil
}

// ReplayWALArchive replays archived WAL segments from archiveDir in
// chronological LSN order into bp, honoring optional maxLSN (> 0) and/or
// maxTime (!IsZero) PITR bounds. Archived segment files are opened strictly
// read-only and are never modified.
func ReplayWALArchive(archiveDir string, bp *BufferPool, c cipher.AEAD, maxLSN uint64, maxTime time.Time) (*WALArchiveReplayResult, error) {
	if bp == nil {
		return nil, ErrInvalidWALRecoveryTarget
	}
	segments, err := ListWALArchiveSegments(archiveDir)
	if err != nil {
		return nil, err
	}

	result := &WALArchiveReplayResult{}
	if len(segments) == 0 {
		return result, nil
	}

	var totalArchiveBytes int64
	for _, segPath := range segments {
		if info, statErr := os.Stat(segPath); statErr == nil && info != nil {
			totalArchiveBytes += info.Size()
		}
	}

	replayer := &WAL{cipher: c}
	pendingTxns := make(map[uint64][]*WALRecord)
	pendingTracker := walRecoveryBufferTracker{maxBytes: totalArchiveBytes}
	for _, segPath := range segments {
		// #nosec G304 -- segPath comes from ListWALArchiveSegments(archiveDir).
		f, err := os.Open(segPath)
		if err != nil {
			return nil, fmt.Errorf("open WAL archive segment %s: %w", filepath.Base(segPath), err)
		}
		replayer.replayOps = nil
		hitBound, lastLSN, recErr := replayer.recoverFromReaderWithState(bp, bufio.NewReader(f), pendingTxns, &pendingTracker, maxLSN, maxTime)
		closeErr := f.Close()
		if recErr != nil {
			return nil, fmt.Errorf("replay WAL archive segment %s: %w", filepath.Base(segPath), recErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("close WAL archive segment %s: %w", filepath.Base(segPath), closeErr)
		}

		result.SegmentsReplayed++
		if lastLSN > result.LastLSN {
			result.LastLSN = lastLSN
		}
		if len(replayer.replayOps) > 0 {
			result.ReplayOps = append(result.ReplayOps, replayer.replayOps...)
		}
		if hitBound {
			result.HitBound = true
			break
		}
	}

	if err := bp.FlushAll(); err != nil {
		return nil, err
	}
	return result, nil
}
