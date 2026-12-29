package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

// Rollback journal (P2).
//
// Pages are rewritten in place, and a crash part-way through writing them
// (a checkpoint, the background flusher or an eviction) left a data file
// whose trees mixed old and new pages. Recovery is logical: the catalog has
// to load before the WAL is replayed, so such a file could not be opened.
//
// The journal makes every set of page writes between two consistent points
// ("epochs") undoable. Before the first write of an epoch touches a byte
// range that existed when the epoch began, the original bytes are appended
// to <db>-journal, and the journal is fsynced before any data write reaches
// the file. CommitJournal ends an epoch: it syncs the data file, then
// empties the journal. Callers invoke it only when the data file holds a
// consistent image (after a checkpoint flushed every tree), and before the
// WAL is truncated, so the WAL always covers everything after the image the
// journal restores. On open, a non-empty journal is rolled back: original
// bytes are restored newest-first, the file is cut back to its epoch-start
// size, and the WAL replay then reapplies the committed writes.
//
// Format: header [magic u32][epochSize u64][crc u32], then records
// [offset u64][length u32][bytes][crc u32]. A record that fails its CRC is a
// torn tail: it was never fsynced, so its data write never happened.

const (
	journalMagic      = 0x4342524A // "CBRJ"
	journalHeaderSize = 16
	journalRecHeader  = 12
	// pendingFlushBytes bounds the data writes held back until the journal is
	// next fsynced; past it they are written out.
	pendingFlushBytes = 8 << 20
	// journalChunk is the largest record written; maxJournalRecord bounds a
	// record's length when reading a journal back.
	journalChunk     = 1 << 20
	maxJournalRecord = journalChunk
)

var journalCRC = crc32.MakeTable(crc32.Castagnoli)

// DataWriteTestHook, when non-nil, runs after every write that reaches the
// data file, with the backend lock held. Crash tests use it to copy the
// files as a crash at that instant would leave them. Never set in production.
var DataWriteTestHook func(dataPath string)

// CheckpointTestHook, when non-nil, runs at the steps that end a journal
// epoch and checkpoint the WAL: "data-sync" (before the data file is
// synced), "journal-truncate" (before the journal is emptied),
// "journal-sync" (after it was emptied, before that is synced) with the
// data file's path, and "wal-truncate" (after the epoch ended, before the
// log is cut) with the log's path. An error it returns stands for that
// step's I/O failing. Crash tests copy the files there. Never set in
// production.
var CheckpointTestHook func(path, step string) error

func checkpointTestStep(path, step string) error {
	if CheckpointTestHook == nil {
		return nil
	}
	return CheckpointTestHook(path, step)
}

// ErrJournalCommitUnknown wraps a failure while emptying the rollback
// journal at the end of an epoch (its truncation, or the sync after it):
// the data file holds the new image, but whether the journal that would
// roll it back is gone is unknown, so the next open finds either the
// epoch's start image or the new one, each consistent. The backend then
// refuses every write (its record of what the journal covers may no
// longer match the disk), and a WAL checkpoint fails the log, until the
// database is reopened.
var ErrJournalCommitUnknown = errors.New("rollback journal commit outcome unknown")

// ErrStorageFailed wraps the failure that made a backend refuse writes
// until the database is reopened (FailWrites, ErrJournalCommitUnknown).
var ErrStorageFailed = errors.New("storage refuses writes; reopen the database")

// WriteFailer is implemented by backends that can be made to refuse every
// later write (and by wrappers around them).
type WriteFailer interface {
	FailWrites(err error)
}

// FailWrites makes backend refuse every later write, sync and journal
// commit with err until the database is reopened, if it can.
func FailWrites(backend Backend, err error) {
	if f, ok := backend.(WriteFailer); ok {
		f.FailWrites(err)
	}
}

// FailWrites implements WriteFailer.
func (d *DiskBackend) FailWrites(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failWritesLocked(err)
}

func (d *DiskBackend) failWritesLocked(err error) {
	if d.failure == nil {
		d.failure = fmt.Errorf("%w: %w", ErrStorageFailed, err)
	}
}

// ErrJournalCorrupt reports a rollback journal that cannot be applied.
var ErrJournalCorrupt = errors.New("rollback journal is corrupt")

// JournalCommitter is implemented by backends that keep a rollback journal
// (and by wrappers around them).
type JournalCommitter interface {
	// CommitJournal ends the current epoch: the data file is synced and the
	// journal emptied. Call it only when the file holds a consistent image.
	CommitJournal() error
}

// CommitJournal ends the journal epoch of backend if it keeps a journal.
func CommitJournal(backend Backend) error {
	if j, ok := backend.(JournalCommitter); ok {
		return j.CommitJournal()
	}
	return nil
}

type pendingWrite struct {
	offset int64
	data   []byte
}

type rollbackJournal struct {
	path      string
	file      *os.File
	w         *bufio.Writer
	epochSize int64
	started   bool
	unsynced  bool
	covered   map[int64]int
	pending   []pendingWrite
	pendBytes int
}

// JournalPath returns the rollback journal path of a data file.
func JournalPath(dataPath string) string { return dataPath + "-journal" }

// journalRange appends the original bytes of [offset, offset+n) that lie
// below the epoch-start size and were not yet saved this epoch. Callers hold
// the backend's write lock.
func (d *DiskBackend) journalRange(offset int64, n int) error {
	j := d.journal
	if j == nil || offset >= j.epochSize {
		return nil
	}
	end := offset + int64(n)
	if end > j.epochSize {
		end = j.epochSize
	}
	for offset < end {
		chunk := end - offset
		if chunk > journalChunk {
			chunk = journalChunk
		}
		if err := d.journalChunkLocked(offset, int(chunk)); err != nil {
			return err
		}
		offset += chunk
	}
	return nil
}

func (d *DiskBackend) journalChunkLocked(offset int64, length int) error {
	j := d.journal
	if l, ok := j.covered[offset]; ok && l >= length {
		return nil
	}
	if err := j.ensureOpen(); err != nil {
		return err
	}
	orig := make([]byte, length)
	if _, err := d.file.ReadAt(orig, offset); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("journal: read original bytes at %d: %w", offset, err)
	}
	var hdr [journalRecHeader]byte
	binary.LittleEndian.PutUint64(hdr[0:8], uint64(offset))  // #nosec G115 -- offset >= 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(length)) // #nosec G115 -- one write's length
	crc := crc32.Update(crc32.Checksum(hdr[:], journalCRC), journalCRC, orig)
	var tail [4]byte
	binary.LittleEndian.PutUint32(tail[:], crc)
	for _, b := range [][]byte{hdr[:], orig, tail[:]} {
		if _, err := j.w.Write(b); err != nil {
			return fmt.Errorf("journal: append: %w", err)
		}
	}
	j.covered[offset] = length
	j.unsynced = true
	return nil
}

func (j *rollbackJournal) ensureOpen() error {
	if j.started {
		return nil
	}
	if j.file == nil {
		f, err := os.OpenFile(j.path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600) // #nosec G304 -- derived from the validated data file path
		if err != nil {
			return fmt.Errorf("journal: create: %w", err)
		}
		j.file = f
		if err := syncDiskParentDir(j.path); err != nil {
			return fmt.Errorf("journal: sync directory: %w", err)
		}
	}
	j.w = bufio.NewWriterSize(j.file, 256<<10)
	var hdr [journalHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], journalMagic)
	binary.LittleEndian.PutUint64(hdr[4:12], uint64(j.epochSize)) // #nosec G115 -- file sizes are non-negative
	binary.LittleEndian.PutUint32(hdr[12:16], crc32.Checksum(hdr[:12], journalCRC))
	if _, err := j.w.Write(hdr[:]); err != nil {
		return fmt.Errorf("journal: write header: %w", err)
	}
	j.started = true
	j.unsynced = true
	return nil
}

// flushPendingLocked makes the journal durable and then applies the held
// back data writes in order.
func (d *DiskBackend) flushPendingLocked() error {
	j := d.journal
	if j == nil {
		return nil
	}
	if j.unsynced {
		if err := j.w.Flush(); err != nil {
			return fmt.Errorf("journal: flush: %w", err)
		}
		if err := j.file.Sync(); err != nil {
			return fmt.Errorf("journal: sync: %w", err)
		}
		j.unsynced = false
	}
	for i, p := range j.pending {
		if _, err := writeDiskFullAt(d.file, p.data, p.offset); err != nil {
			j.pending = j.pending[i:]
			return err
		}
		if DataWriteTestHook != nil {
			DataWriteTestHook(d.filePath)
		}
	}
	j.pending = j.pending[:0]
	j.pendBytes = 0
	return nil
}

func (j *rollbackJournal) overlapsPending(offset int64, n int) bool {
	end := offset + int64(n)
	for _, p := range j.pending {
		if p.offset < end && offset < p.offset+int64(len(p.data)) {
			return true
		}
	}
	return false
}

// CommitJournal implements JournalCommitter.
func (d *DiskBackend) CommitJournal() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.file == nil {
		return ErrBackendClosed
	}
	if d.failure != nil {
		return d.failure
	}
	if err := d.flushPendingLocked(); err != nil {
		return err
	}
	if err := checkpointTestStep(d.filePath, "data-sync"); err != nil {
		return err
	}
	if err := d.file.Sync(); err != nil {
		return err
	}
	j := d.journal
	if j == nil {
		return nil
	}
	if j.started {
		// From here a failure leaves the journal's state on disk unknown
		// (ErrJournalCommitUnknown): writes stop until a reopen decides it.
		unknown := func(op string, err error) error {
			err = fmt.Errorf("%w: journal: %s: %w", ErrJournalCommitUnknown, op, err)
			d.failWritesLocked(err)
			return err
		}
		if err := checkpointTestStep(d.filePath, "journal-truncate"); err != nil {
			return unknown("truncate", err)
		}
		if err := j.file.Truncate(0); err != nil {
			return unknown("truncate", err)
		}
		if _, err := j.file.Seek(0, io.SeekStart); err != nil {
			return unknown("seek", err)
		}
		if err := checkpointTestStep(d.filePath, "journal-sync"); err != nil {
			return unknown("sync", err)
		}
		if err := j.file.Sync(); err != nil {
			return unknown("sync", err)
		}
		j.started = false
	}
	j.epochSize = d.fileSize
	clear(j.covered)
	return nil
}

func (j *rollbackJournal) close() error {
	if j.file == nil {
		return nil
	}
	err := j.file.Close()
	j.file = nil
	return err
}

// recoverJournal rolls the data file back to the image recorded by a
// non-empty journal left by an interrupted epoch, then empties the journal.
func recoverJournal(file diskFile, path string) error {
	jf, err := os.OpenFile(path, os.O_RDWR, 0o600) // #nosec G304 -- derived from the validated data file path
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("journal: open: %w", err)
	}
	defer jf.Close()
	r := bufio.NewReaderSize(jf, 256<<10)

	var hdr [journalHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		// Empty or torn header: nothing from this epoch reached the file.
		return truncateJournal(jf)
	}
	if binary.LittleEndian.Uint32(hdr[0:4]) != journalMagic ||
		binary.LittleEndian.Uint32(hdr[12:16]) != crc32.Checksum(hdr[:12], journalCRC) {
		return truncateJournal(jf)
	}
	epochSize := int64(binary.LittleEndian.Uint64(hdr[4:12])) // #nosec G115 -- written from a file size
	if epochSize < 0 {
		return fmt.Errorf("%w: negative epoch size", ErrJournalCorrupt)
	}

	type journalRecLoc struct {
		journalOffset int64
		dbOffset      int64
		length        uint32
	}
	var locs []journalRecLoc
	var buf []byte
	journalPos := int64(journalHeaderSize)
	for {
		var rh [journalRecHeader]byte
		if _, err := io.ReadFull(r, rh[:]); err != nil {
			break
		}
		offset := int64(binary.LittleEndian.Uint64(rh[0:8])) // #nosec G115 -- checked below
		length := binary.LittleEndian.Uint32(rh[8:12])
		if offset < 0 || length > maxJournalRecord || offset+int64(length) > epochSize {
			break
		}
		if uint32(cap(buf)) < length { // #nosec G115 -- cap(buf) is bounded by maxJournalRecord.
			buf = make([]byte, length)
		}
		data := buf[:length]
		if _, err := io.ReadFull(r, data); err != nil {
			break
		}
		var tail [4]byte
		if _, err := io.ReadFull(r, tail[:]); err != nil {
			break
		}
		crc := crc32.Update(crc32.Checksum(rh[:], journalCRC), journalCRC, data)
		if crc != binary.LittleEndian.Uint32(tail[:]) {
			break
		}
		payloadOff := journalPos + journalRecHeader
		locs = append(locs, journalRecLoc{
			journalOffset: payloadOff,
			dbOffset:      offset,
			length:        length,
		})
		journalPos = payloadOff + int64(length) + 4
	}

	// Newest first, so a byte saved by several records ends with the oldest
	// (epoch-start) copy. Read each payload back from the journal on demand
	// into the single reusable buffer rather than holding the whole journal
	// in memory during recovery.
	for i := len(locs) - 1; i >= 0; i-- {
		loc := locs[i]
		data := buf[:loc.length]
		if _, err := jf.ReadAt(data, loc.journalOffset); err != nil {
			return fmt.Errorf("journal: read %d bytes at journal offset %d: %w", loc.length, loc.journalOffset, err)
		}
		if _, err := writeDiskFullAt(file, data, loc.dbOffset); err != nil {
			return fmt.Errorf("journal: restore %d bytes at %d: %w", len(data), loc.dbOffset, err)
		}
	}
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	if stat.Size() > epochSize {
		if err := file.Truncate(epochSize); err != nil {
			return fmt.Errorf("journal: truncate data file: %w", err)
		}
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("journal: sync restored data file: %w", err)
	}
	return truncateJournal(jf)
}

func truncateJournal(f *os.File) error {
	if err := f.Truncate(0); err != nil {
		return fmt.Errorf("journal: truncate: %w", err)
	}
	return f.Sync()
}
