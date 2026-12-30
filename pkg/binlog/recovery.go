package binlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
)

// RecoveryResult summarizes a binlog segment tail scan and optional truncation.
type RecoveryResult struct {
	LastGoodOffset int64
	TruncatedBytes int64
	LastGNO        uint64
	ExecutedGTIDs  *GTIDSet
}

// RepairSegmentTail validates a v4 binlog segment from the beginning, truncates
// any torn/corrupt trailing event or uncommitted dangling GTID_LOG_EVENT, syncs
// the file when modified, and returns the recovered executed GTID set.
func RepairSegmentTail(path string) (RecoveryResult, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- caller specifies binlog segment path.
	if err != nil {
		return RecoveryResult{}, err
	}
	if len(data) < len(BinlogMagic) || !bytes.Equal(data[:len(BinlogMagic)], BinlogMagic) {
		return RecoveryResult{}, fmt.Errorf("invalid binlog magic in %s", path)
	}

	gtids := NewGTIDSet()
	var lastGNO uint64
	lastGood := len(BinlogMagic)
	offset := len(BinlogMagic)

	var pendingUUID string
	var pendingGNO uint64
	inTxn := false
	explicitTxn := false

	for offset < len(data) {
		if offset+EventHeaderLen+ChecksumLen > len(data) {
			break
		}
		evType := data[offset+4]
		evSize := int(binary.LittleEndian.Uint32(data[offset+9 : offset+13]))
		nextPos := int(binary.LittleEndian.Uint32(data[offset+13 : offset+17]))
		if evSize < EventHeaderLen+ChecksumLen || offset+evSize > len(data) {
			break
		}
		if nextPos != offset+evSize {
			break
		}
		payloadEnd := offset + evSize - ChecksumLen
		wantCRC := binary.LittleEndian.Uint32(data[payloadEnd : offset+evSize])
		if crc32.ChecksumIEEE(data[offset:payloadEnd]) != wantCRC {
			break
		}
		body := data[offset+EventHeaderLen : payloadEnd]
		switch evType {
		case EventGTIDLog:
			u, gno, ok := decodeGTIDBody(body)
			if !ok {
				goto done
			}
			explicitTxn = false
			pendingUUID = u
			pendingGNO = gno
			inTxn = true
		case EventQuery, EventXID:
			if evType == EventQuery {
				query, err := DecodeQueryBody(body)
				if err != nil {
					goto done
				}
				var finished bool
				explicitTxn, finished = queryTransactionBoundary(query.Query, explicitTxn)
				if !finished {
					break
				}
			}
			explicitTxn = false
			if inTxn {
				gtids.Add(pendingUUID, pendingGNO)
				if pendingGNO > lastGNO {
					lastGNO = pendingGNO
				}
				pendingUUID = ""
				pendingGNO = 0
				inTxn = false
			}
			lastGood = nextPos
		default:
			if !inTxn {
				lastGood = nextPos
			}
		}
		offset = nextPos
	}

done:
	res := RecoveryResult{
		LastGoodOffset: int64(lastGood),
		TruncatedBytes: int64(len(data) - lastGood),
		LastGNO:        lastGNO,
		ExecutedGTIDs:  gtids,
	}
	if res.TruncatedBytes > 0 {
		f, err := os.OpenFile(path, os.O_RDWR, 0600) // #nosec G304 -- caller specifies binlog segment path.
		if err != nil {
			return RecoveryResult{}, fmt.Errorf("open binlog for truncation: %w", err)
		}
		if err := f.Truncate(res.LastGoodOffset); err != nil {
			_ = f.Close()
			return RecoveryResult{}, fmt.Errorf("truncate binlog tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return RecoveryResult{}, fmt.Errorf("sync truncated binlog: %w", err)
		}
		if err := f.Close(); err != nil {
			return RecoveryResult{}, fmt.Errorf("close truncated binlog: %w", err)
		}
	}
	return res, nil
}

func decodeGTIDBody(body []byte) (string, uint64, bool) {
	// commit_flag (1) + uuid (16) + gno (8)
	if len(body) < 1+16+8 {
		return "", 0, false
	}
	u := body[1:17]
	uuid := fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
	gno := binary.LittleEndian.Uint64(body[17:25])
	return uuid, gno, true
}
