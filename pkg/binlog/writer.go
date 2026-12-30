package binlog

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// MySQL v4 binlog constants.
const (
	EventHeaderLen  = 19
	ChecksumLen     = 4
	ChecksumAlgCRC  = 1 // BINLOG_CHECKSUM_ALG_CRC32
	BinlogVersionV4 = 4
	DefaultMaxSize  = 100 << 20 // 100 MiB

	EventQuery             uint8 = 2
	EventRotate            uint8 = 4
	EventFormatDescription uint8 = 15
	EventXID               uint8 = 16
	EventGTIDLog           uint8 = 33
)

// BinlogMagic is the 4-byte MySQL binary log file header ("\xfebin").
var BinlogMagic = []byte{0xfe, 0x62, 0x69, 0x6e}

// Config configures a v4 binlog Writer.
type Config struct {
	Dir           string
	BaseName      string // default: "binlog"
	ServerID      uint32 // default: 1
	ServerUUID    string
	ServerVersion string // default: "8.4.6-CobaltDB"
	MaxFileSize   int64  // default: DefaultMaxSize
	InitialGNO    uint64
}

// Writer appends CRC32-checksummed MySQL v4 binary log events to rotated
// segment files and maintains <BaseName>.index. Safe for concurrent use.
type Writer struct {
	mu      sync.Mutex
	cfg     Config
	file    *os.File
	seq     int
	pos     uint32
	index   []string
	alloc   *GTIDAllocator
	gtidSet *GTIDSet
	closed  bool
}

// OpenWriter opens or creates a new binlog segment in cfg.Dir.
func OpenWriter(cfg Config) (*Writer, error) {
	if cfg.Dir == "" {
		return nil, fmt.Errorf("binlog dir is required")
	}
	if cfg.BaseName == "" {
		cfg.BaseName = "binlog"
	}
	if cfg.ServerID == 0 {
		cfg.ServerID = 1
	}
	if cfg.ServerVersion == "" {
		cfg.ServerVersion = "8.4.6-CobaltDB"
	}
	if cfg.MaxFileSize <= 0 {
		cfg.MaxFileSize = DefaultMaxSize
	}
	if cfg.ServerUUID != "" {
		raw, err := hex.DecodeString(strings.ReplaceAll(cfg.ServerUUID, "-", ""))
		if err != nil || len(raw) != 16 {
			return nil, fmt.Errorf("invalid server UUID %q", cfg.ServerUUID)
		}
		cfg.ServerUUID = fmt.Sprintf("%x-%x-%x-%x-%x", raw[:4], raw[4:6], raw[6:8], raw[8:10], raw[10:])
	}
	if err := os.MkdirAll(cfg.Dir, 0700); err != nil {
		return nil, fmt.Errorf("create binlog dir: %w", err)
	}
	w := &Writer{
		cfg:     cfg,
		alloc:   NewGTIDAllocator(cfg.ServerUUID, cfg.InitialGNO),
		gtidSet: NewGTIDSet(),
	}
	if existing, err := ListSegments(cfg.Dir, cfg.BaseName); err == nil && len(existing) > 0 {
		w.index = existing
		var maxSeq int
		var lastGNO uint64
		for _, name := range existing {
			if n := parseSegmentSeq(name, cfg.BaseName); n > maxSeq {
				maxSeq = n
			}
			res, rerr := RepairSegmentTail(filepath.Join(cfg.Dir, name))
			if rerr != nil {
				return nil, fmt.Errorf("recover binlog segment %s: %w", name, rerr)
			}
			if res.LastGNO > lastGNO {
				lastGNO = res.LastGNO
			}
			if res.ExecutedGTIDs != nil {
				for uuid, intervals := range res.ExecutedGTIDs.Snapshot() {
					for _, interval := range intervals {
						w.gtidSet.entries[uuid] = addInterval(w.gtidSet.entries[uuid], interval)
					}
				}
			}
		}
		w.seq = maxSeq
		if lastGNO > cfg.InitialGNO {
			w.alloc = NewGTIDAllocator(cfg.ServerUUID, lastGNO)
		}
	}
	if err := w.openNextSegmentLocked(); err != nil {
		return nil, err
	}
	return w, nil
}

func parseSegmentSeq(name, baseName string) int {
	prefix := baseName + "."
	if !strings.HasPrefix(name, prefix) {
		return 0
	}
	n, err := strconv.Atoi(name[len(prefix):])
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// CurrentFile returns the filename (basename) of the active binlog segment.
func (w *Writer) CurrentFile() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.index) == 0 {
		return ""
	}
	return w.index[len(w.index)-1]
}

// CurrentPosition returns the byte offset of the next event in the active
// binlog segment.
func (w *Writer) CurrentPosition() uint32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pos
}

// ExecutedGTIDs returns the canonical @@gtid_executed string recorded so far.
func (w *Writer) ExecutedGTIDs() string {
	return w.gtidSet.String()
}

// WriteQuery writes a GTID-tagged QUERY_EVENT (e.g., DDL) and returns the
// assigned GNO.
func (w *Writer) WriteQuery(schema, query string, ts time.Time) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, fmt.Errorf("binlog writer is closed")
	}
	if len(schema) > 255 {
		return 0, fmt.Errorf("query schema name exceeds one-byte length capacity")
	}
	if err := validateBinlogTimestamp(ts); err != nil {
		return 0, err
	}
	if err := w.maybeRotateLocked(); err != nil {
		return 0, err
	}
	_, gno := w.alloc.Next()
	if w.cfg.ServerUUID != "" {
		if err := w.appendEventLocked(EventGTIDLog, ts, encodeGTIDBody(w.cfg.ServerUUID, gno)); err != nil {
			return 0, err
		}
	}
	if err := w.appendEventLocked(EventQuery, ts, encodeQueryBody(schema, query)); err != nil {
		return 0, err
	}
	if err := w.file.Sync(); err != nil {
		return 0, fmt.Errorf("sync binlog: %w", err)
	}
	if w.cfg.ServerUUID != "" {
		w.gtidSet.Add(w.cfg.ServerUUID, gno)
	}
	return gno, nil
}

// WriteXID writes a GTID-tagged XID_EVENT commit marker and returns the GNO.
func (w *Writer) WriteXID(xid uint64, ts time.Time) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, fmt.Errorf("binlog writer is closed")
	}
	if err := validateBinlogTimestamp(ts); err != nil {
		return 0, err
	}
	if err := w.maybeRotateLocked(); err != nil {
		return 0, err
	}
	_, gno := w.alloc.Next()
	if w.cfg.ServerUUID != "" {
		if err := w.appendEventLocked(EventGTIDLog, ts, encodeGTIDBody(w.cfg.ServerUUID, gno)); err != nil {
			return 0, err
		}
	}
	var body [8]byte
	binary.LittleEndian.PutUint64(body[:], xid)
	if err := w.appendEventLocked(EventXID, ts, body[:]); err != nil {
		return 0, err
	}
	if err := w.file.Sync(); err != nil {
		return 0, fmt.Errorf("sync binlog: %w", err)
	}
	if w.cfg.ServerUUID != "" {
		w.gtidSet.Add(w.cfg.ServerUUID, gno)
	}
	return gno, nil
}

// Rotate emits a ROTATE_EVENT on the active segment and opens the next segment.
func (w *Writer) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return fmt.Errorf("binlog writer is closed")
	}
	return w.rotateLocked()
}

// Close syncs and closes the active binlog segment.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.file == nil {
		return nil
	}
	_ = w.file.Sync()
	err := w.file.Close()
	w.file = nil
	return err
}

func (w *Writer) maybeRotateLocked() error {
	if int64(w.pos) >= w.cfg.MaxFileSize {
		return w.rotateLocked()
	}
	return nil
}

func (w *Writer) rotateLocked() error {
	nextName := fmt.Sprintf("%s.%06d", w.cfg.BaseName, w.seq+1)
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, uint64(4)) // start position after magic
	body.WriteString(nextName)
	if err := w.appendEventLocked(EventRotate, time.Now().UTC(), body.Bytes()); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync rotated binlog: %w", err)
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("close rotated binlog: %w", err)
	}
	w.file = nil
	return w.openNextSegmentLocked()
}

func (w *Writer) openNextSegmentLocked() error {
	w.seq++
	name := fmt.Sprintf("%s.%06d", w.cfg.BaseName, w.seq)
	fullPath := filepath.Join(w.cfg.Dir, name)
	f, err := os.OpenFile(fullPath, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0600) // #nosec G304 -- path built from validated Dir and sequential name.
	if err != nil {
		return fmt.Errorf("open binlog segment %s: %w", name, err)
	}
	if _, err := f.Write(BinlogMagic); err != nil {
		_ = f.Close()
		return fmt.Errorf("write binlog magic: %w", err)
	}
	w.file = f
	w.pos = uint32(len(BinlogMagic))
	if err := w.appendEventLocked(EventFormatDescription, time.Now().UTC(), encodeFormatDescBody(w.cfg.ServerVersion, time.Now().UTC())); err != nil {
		_ = f.Close()
		w.file = nil
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		w.file = nil
		return fmt.Errorf("sync binlog header: %w", err)
	}
	w.index = append(w.index, name)
	return w.writeIndexLocked()
}

func (w *Writer) writeIndexLocked() error {
	indexPath := filepath.Join(w.cfg.Dir, w.cfg.BaseName+".index")
	tmp, err := os.CreateTemp(w.cfg.Dir, ".binlog-index-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp binlog index: %w", err)
	}
	tmpPath := tmp.Name()
	content := strings.Join(w.index, "\n") + "\n"
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, indexPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("replace binlog index: %w", err)
	}
	return nil
}

func (w *Writer) appendEventLocked(eventType uint8, ts time.Time, body []byte) error {
	eventSize := uint32(EventHeaderLen + len(body) + ChecksumLen)
	nextPos := w.pos + eventSize
	buf := make([]byte, 0, eventSize)
	var hdr [EventHeaderLen]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(ts.Unix()))
	hdr[4] = eventType
	binary.LittleEndian.PutUint32(hdr[5:9], w.cfg.ServerID)
	binary.LittleEndian.PutUint32(hdr[9:13], eventSize)
	binary.LittleEndian.PutUint32(hdr[13:17], nextPos)
	binary.LittleEndian.PutUint16(hdr[17:19], 0)
	buf = append(buf, hdr[:]...)
	buf = append(buf, body...)
	var csum [ChecksumLen]byte
	binary.LittleEndian.PutUint32(csum[:], crc32.ChecksumIEEE(buf))
	buf = append(buf, csum[:]...)
	if _, err := w.file.Write(buf); err != nil {
		return fmt.Errorf("write binlog event %d: %w", eventType, err)
	}
	w.pos = nextPos
	return nil
}

func encodeFormatDescBody(serverVersion string, ts time.Time) []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, uint16(BinlogVersionV4))
	var ver [50]byte
	copy(ver[:], serverVersion)
	b.Write(ver[:])
	_ = binary.Write(&b, binary.LittleEndian, uint32(ts.Unix()))
	b.WriteByte(EventHeaderLen)
	// Minimal post-header lengths covering events 1..EventGTIDLog.
	post := make([]byte, EventGTIDLog)
	post[EventQuery-1] = 13
	post[EventRotate-1] = 8
	post[EventFormatDescription-1] = 84
	post[EventGTIDLog-1] = 42
	b.Write(post)
	b.WriteByte(ChecksumAlgCRC)
	return b.Bytes()
}

func encodeGTIDBody(serverUUID string, gno uint64) []byte {
	var b bytes.Buffer
	b.WriteByte(1) // commit_flag
	b.Write(uuidBytes(serverUUID))
	_ = binary.Write(&b, binary.LittleEndian, gno)
	b.WriteByte(2) // logical timestamp typecode
	_ = binary.Write(&b, binary.LittleEndian, uint64(0))
	_ = binary.Write(&b, binary.LittleEndian, gno)
	return b.Bytes()
}

func encodeQueryBody(schema, query string) []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, uint32(0)) // thread_id
	_ = binary.Write(&b, binary.LittleEndian, uint32(0)) // query_exec_time
	b.WriteByte(byte(len(schema)))
	_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // error_code
	_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // status_vars_len
	b.WriteString(schema)
	b.WriteByte(0)
	b.WriteString(query)
	return b.Bytes()
}

func uuidBytes(uuid string) []byte {
	var out [16]byte
	stripped := strings.ReplaceAll(uuid, "-", "")
	if raw, err := hex.DecodeString(stripped); err == nil && len(raw) == 16 {
		copy(out[:], raw)
	}
	return out[:]
}

// VerifySegment validates a binlog segment's magic bytes, event framing,
// log_pos progression, and trailing CRC32 checksums, returning the event types
// read in order.
func VerifySegment(path string) ([]uint8, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- caller specifies binlog segment path.
	if err != nil {
		return nil, err
	}
	if len(data) < len(BinlogMagic) || !bytes.Equal(data[:len(BinlogMagic)], BinlogMagic) {
		return nil, fmt.Errorf("invalid binlog magic in %s", path)
	}
	var types []uint8
	offset := len(BinlogMagic)
	for offset < len(data) {
		if offset+EventHeaderLen+ChecksumLen > len(data) {
			return nil, fmt.Errorf("truncated event header at offset %d", offset)
		}
		evType := data[offset+4]
		evSize := int(binary.LittleEndian.Uint32(data[offset+9 : offset+13]))
		nextPos := int(binary.LittleEndian.Uint32(data[offset+13 : offset+17]))
		if evSize < EventHeaderLen+ChecksumLen || offset+evSize > len(data) {
			return nil, fmt.Errorf("invalid event size %d at offset %d", evSize, offset)
		}
		if nextPos != offset+evSize {
			return nil, fmt.Errorf("log_pos mismatch at offset %d: got %d, want %d", offset, nextPos, offset+evSize)
		}
		payloadEnd := offset + evSize - ChecksumLen
		wantCRC := binary.LittleEndian.Uint32(data[payloadEnd : offset+evSize])
		gotCRC := crc32.ChecksumIEEE(data[offset:payloadEnd])
		if gotCRC != wantCRC {
			return nil, fmt.Errorf("CRC32 mismatch at offset %d: got %#x, want %#x", offset, gotCRC, wantCRC)
		}
		types = append(types, evType)
		offset = nextPos
	}
	return types, nil
}

func validateBinlogTimestamp(ts time.Time) error {
	seconds := ts.Unix()
	if seconds < 0 || seconds > 1<<32-1 {
		return fmt.Errorf("binlog timestamp %d is out of uint32 range", seconds)
	}
	return nil
}
