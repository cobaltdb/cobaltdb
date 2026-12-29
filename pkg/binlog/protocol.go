package binlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
)

// MySQL Classic replication command bytes.
const (
	ComBinlogDump     byte = 0x12
	ComRegisterSlave  byte = 0x15
	ComBinlogDumpGTID byte = 0x1e
)

// RegisterReplicaRequest holds the parsed payload of COM_REGISTER_REPLICA (0x15).
type RegisterReplicaRequest struct {
	ServerID uint32
	Hostname string
	Username string
	Password string
	Port     uint16
	Rank     uint32
	MasterID uint32
}

// DecodeRegisterReplica parses a COM_REGISTER_REPLICA packet payload (without
// the leading command byte).
func DecodeRegisterReplica(payload []byte) (RegisterReplicaRequest, error) {
	if len(payload) < 4+3 {
		return RegisterReplicaRequest{}, fmt.Errorf("COM_REGISTER_REPLICA payload too short: %d", len(payload))
	}
	req := RegisterReplicaRequest{
		ServerID: binary.LittleEndian.Uint32(payload[0:4]),
	}
	off := 4
	readLenStr := func() (string, error) {
		if off >= len(payload) {
			return "", fmt.Errorf("truncated string length at offset %d", off)
		}
		n := int(payload[off])
		off++
		if off+n > len(payload) {
			return "", fmt.Errorf("truncated string value at offset %d (need %d)", off, n)
		}
		s := string(payload[off : off+n])
		off += n
		return s, nil
	}
	var err error
	if req.Hostname, err = readLenStr(); err != nil {
		return RegisterReplicaRequest{}, err
	}
	if req.Username, err = readLenStr(); err != nil {
		return RegisterReplicaRequest{}, err
	}
	if req.Password, err = readLenStr(); err != nil {
		return RegisterReplicaRequest{}, err
	}
	if off+10 > len(payload) {
		return RegisterReplicaRequest{}, fmt.Errorf("COM_REGISTER_REPLICA trailing fields truncated at offset %d", off)
	}
	req.Port = binary.LittleEndian.Uint16(payload[off : off+2])
	req.Rank = binary.LittleEndian.Uint32(payload[off+2 : off+6])
	req.MasterID = binary.LittleEndian.Uint32(payload[off+6 : off+10])
	return req, nil
}

// BinlogDumpGTIDRequest holds the parsed payload of COM_BINLOG_DUMP_GTID (0x1e).
type BinlogDumpGTIDRequest struct {
	Flags    uint16
	ServerID uint32
	Filename string
	Position uint64
	GTIDSet  *GTIDSet
}

// DecodeBinlogDumpGTID parses a COM_BINLOG_DUMP_GTID packet payload (without
// the leading command byte).
func DecodeBinlogDumpGTID(payload []byte) (BinlogDumpGTIDRequest, error) {
	// flags (2) + server_id (4) + filename_len (4)
	if len(payload) < 10 {
		return BinlogDumpGTIDRequest{}, fmt.Errorf("COM_BINLOG_DUMP_GTID payload too short: %d", len(payload))
	}
	flags := binary.LittleEndian.Uint16(payload[0:2])
	serverID := binary.LittleEndian.Uint32(payload[2:6])
	nameLen := int(binary.LittleEndian.Uint32(payload[6:10]))
	off := 10
	if nameLen < 0 || off+nameLen+8 > len(payload) {
		return BinlogDumpGTIDRequest{}, fmt.Errorf("COM_BINLOG_DUMP_GTID filename/position truncated")
	}
	filename := string(payload[off : off+nameLen])
	off += nameLen
	position := binary.LittleEndian.Uint64(payload[off : off+8])
	off += 8

	gtids := NewGTIDSet()
	if flags&0x0001 == 0 && off < len(payload) { // BINLOG_THROUGH_POSITION unset -> SID block present
		if off+4 > len(payload) {
			return BinlogDumpGTIDRequest{}, fmt.Errorf("COM_BINLOG_DUMP_GTID data_size truncated")
		}
		dataSize := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if dataSize < 0 || off+dataSize > len(payload) {
			return BinlogDumpGTIDRequest{}, fmt.Errorf("COM_BINLOG_DUMP_GTID SID block truncated")
		}
		if err := decodeSIDBlock(payload[off:off+dataSize], gtids); err != nil {
			return BinlogDumpGTIDRequest{}, err
		}
	}
	return BinlogDumpGTIDRequest{
		Flags:    flags,
		ServerID: serverID,
		Filename: filename,
		Position: position,
		GTIDSet:  gtids,
	}, nil
}

func decodeSIDBlock(block []byte, out *GTIDSet) error {
	if len(block) == 0 {
		return nil
	}
	if len(block) < 8 {
		return fmt.Errorf("SID block too short: %d", len(block))
	}
	nSIDs := binary.LittleEndian.Uint64(block[0:8])
	off := 8
	for i := uint64(0); i < nSIDs; i++ {
		if off+16+8 > len(block) {
			return fmt.Errorf("SID entry %d truncated", i)
		}
		u := block[off : off+16]
		uuid := fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
		off += 16
		nIntervals := binary.LittleEndian.Uint64(block[off : off+8])
		off += 8
		for j := uint64(0); j < nIntervals; j++ {
			if off+16 > len(block) {
				return fmt.Errorf("SID interval %d truncated", j)
			}
			start := binary.LittleEndian.Uint64(block[off : off+8])
			endExcl := binary.LittleEndian.Uint64(block[off+8 : off+16])
			off += 16
			if start == 0 || endExcl <= start {
				return fmt.Errorf("invalid GTID interval [%d, %d)", start, endExcl)
			}
			out.mu.Lock()
			out.entries[uuid] = addInterval(out.entries[uuid], GTIDInterval{Start: start, End: endExcl - 1})
			out.mu.Unlock()
		}
	}
	return nil
}

// EncodeRegisterReplica serializes a COM_REGISTER_REPLICA payload (without the
// leading command byte 0x15).
func EncodeRegisterReplica(req RegisterReplicaRequest) []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, req.ServerID)
	writeLenStr := func(s string) {
		if len(s) > 255 {
			s = s[:255]
		}
		b.WriteByte(byte(len(s)))
		b.WriteString(s)
	}
	writeLenStr(req.Hostname)
	writeLenStr(req.Username)
	writeLenStr(req.Password)
	_ = binary.Write(&b, binary.LittleEndian, req.Port)
	_ = binary.Write(&b, binary.LittleEndian, req.Rank)
	_ = binary.Write(&b, binary.LittleEndian, req.MasterID)
	return b.Bytes()
}

// EncodeBinlogDumpGTID serializes a COM_BINLOG_DUMP_GTID payload (without the
// leading command byte 0x1e).
func EncodeBinlogDumpGTID(req BinlogDumpGTIDRequest) []byte {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, req.Flags)
	_ = binary.Write(&b, binary.LittleEndian, req.ServerID)
	_ = binary.Write(&b, binary.LittleEndian, uint32(len(req.Filename)))
	b.WriteString(req.Filename)
	_ = binary.Write(&b, binary.LittleEndian, req.Position)
	if req.Flags&0x0001 == 0 {
		sidBlock := encodeSIDBlock(req.GTIDSet)
		_ = binary.Write(&b, binary.LittleEndian, uint32(len(sidBlock)))
		b.Write(sidBlock)
	}
	return b.Bytes()
}

func encodeSIDBlock(set *GTIDSet) []byte {
	snap := set.Snapshot()
	if len(snap) == 0 {
		var zero [8]byte
		return zero[:]
	}
	uuids := make([]string, 0, len(snap))
	for u := range snap {
		uuids = append(uuids, u)
	}
	sort.Strings(uuids)
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, uint64(len(uuids)))
	for _, u := range uuids {
		ivs := snap[u]
		b.Write(uuidBytes(u))
		_ = binary.Write(&b, binary.LittleEndian, uint64(len(ivs)))
		for _, iv := range ivs {
			_ = binary.Write(&b, binary.LittleEndian, iv.Start)
			_ = binary.Write(&b, binary.LittleEndian, iv.End+1) // MySQL SID block end is exclusive
		}
	}
	return b.Bytes()
}
