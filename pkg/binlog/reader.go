package binlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
)

// Event holds a single verified raw MySQL v4 binlog event (header + body +
// CRC32 checksum in Raw, with convenience fields decoded from the header).
type Event struct {
	Type    uint8
	NextPos uint32
	GTID    string
	Raw     []byte
}

// StreamEvents reads and CRC32-verifies events from path starting after the
// 4-byte magic header (or at startPos if >= len(BinlogMagic)), invoking emit
// for each event. When skip is non-nil, GTID transactions whose (uuid, gno)
// are already contained in skip are omitted from emission (non-transactional
// events such as FORMAT_DESCRIPTION_EVENT and ROTATE_EVENT are always emitted).
func StreamEvents(path string, startPos uint32, skip *GTIDSet, emit func(Event) error) error {
	data, err := os.ReadFile(path) // #nosec G304 -- caller specifies binlog segment path.
	if err != nil {
		return err
	}
	if len(data) < len(BinlogMagic) || !bytes.Equal(data[:len(BinlogMagic)], BinlogMagic) {
		return fmt.Errorf("invalid binlog magic in %s", path)
	}
	offset := len(BinlogMagic)
	if int(startPos) > offset {
		offset = int(startPos)
	}

	explicitTxn := false
	skipTxn := false
	curGTID := ""
	for offset < len(data) {
		if offset+EventHeaderLen+ChecksumLen > len(data) {
			return fmt.Errorf("truncated event header at offset %d", offset)
		}
		evType := data[offset+4]
		evSize := int(binary.LittleEndian.Uint32(data[offset+9 : offset+13]))
		nextPos := binary.LittleEndian.Uint32(data[offset+13 : offset+17])
		if evSize < EventHeaderLen+ChecksumLen || offset+evSize > len(data) {
			return fmt.Errorf("invalid event size %d at offset %d", evSize, offset)
		}
		if int(nextPos) != offset+evSize {
			return fmt.Errorf("log_pos mismatch at offset %d: got %d, want %d", offset, nextPos, offset+evSize)
		}
		payloadEnd := offset + evSize - ChecksumLen
		wantCRC := binary.LittleEndian.Uint32(data[payloadEnd : offset+evSize])
		if crc32.ChecksumIEEE(data[offset:payloadEnd]) != wantCRC {
			return fmt.Errorf("CRC32 mismatch at offset %d", offset)
		}

		body := data[offset+EventHeaderLen : payloadEnd]
		switch evType {
		case EventGTIDLog:
			u, gno, ok := decodeGTIDBody(body)
			if !ok {
				return fmt.Errorf("malformed GTID_LOG_EVENT at offset %d", offset)
			}
			explicitTxn = false
			curGTID = fmt.Sprintf("%s:%d", u, gno)
			skipTxn = skip != nil && skip.Contains(u, gno)
		}

		if !skipTxn || evType == EventFormatDescription || evType == EventRotate {
			ev := Event{
				Type:    evType,
				NextPos: nextPos,
				GTID:    curGTID,
				Raw:     append([]byte(nil), data[offset:offset+evSize]...),
			}
			if err := emit(ev); err != nil {
				return err
			}
		}

		finished := evType == EventXID
		if evType == EventQuery {
			query, err := DecodeQueryBody(body)
			if err != nil {
				return err
			}
			explicitTxn, finished = queryTransactionBoundary(query.Query, explicitTxn)
		}
		if finished {
			skipTxn = false
			curGTID = ""
			explicitTxn = false
		}
		offset = int(nextPos)
	}
	return nil
}
