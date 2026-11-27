package replication

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Row payloads carry what a committed transaction wrote (row-based
// replication): each write's tree, key and value, in order, and the
// AUTO_INCREMENT counters of the tables written. Statement payloads are JSON
// objects; a row payload starts with rowsPayloadMagic, which no JSON text
// does.
//
//	magic(4) version(1) flags(1) count(uvarint)
//	  per op: kind(1: bit0 index, bit1 delete) tree(str) key(str) [value(str)]
//	autoinc count(uvarint) per table: name(str) value(varint)
//
// str is uvarint length + bytes.

var rowsPayloadMagic = [4]byte{0x00, 'C', 'R', 'W'}

// RowsPayloadVersion is the wire version of row payloads.
const RowsPayloadVersion = 1

// RowOp is one replicated tree write.
type RowOp struct {
	Tree    string
	Index   bool
	Key     string
	Value   []byte
	Deleted bool
}

// RowsPayload is one chunk of a committed transaction's writes.
type RowsPayload struct {
	Ops     []RowOp
	AutoInc map[string]int64
}

// IsRowsPayload reports whether data is a row payload.
func IsRowsPayload(data []byte) bool {
	return len(data) >= len(rowsPayloadMagic) && [4]byte(data[:4]) == rowsPayloadMagic
}

// maxRowsPayloadBytes bounds one encoded chunk well under the replication
// entry limit; EncodeRowsPayloads splits larger transactions.
const maxRowsPayloadBytes = 8 << 20

// EncodeRowsPayloads encodes ops (and the counters, in the last chunk) as
// one or more payloads of at most maxRowsPayloadBytes each, unless a single
// write is larger. A slave applies each chunk as it arrives.
func EncodeRowsPayloads(ops []RowOp, autoInc map[string]int64) ([][]byte, error) {
	var out [][]byte
	start := 0
	for start < len(ops) || (start == 0 && len(ops) == 0) {
		end, size := start, 16
		for end < len(ops) {
			op := ops[end]
			n := 1 + 3*binary.MaxVarintLen64 + len(op.Tree) + len(op.Key) + len(op.Value)
			if end > start && size+n > maxRowsPayloadBytes {
				break
			}
			size += n
			end++
		}
		var inc map[string]int64
		if end >= len(ops) {
			inc = autoInc
		}
		out = append(out, encodeRowsChunk(ops[start:end], inc))
		if end >= len(ops) {
			break
		}
		start = end
	}
	return out, nil
}

func encodeRowsChunk(ops []RowOp, autoInc map[string]int64) []byte {
	size := 16
	for _, op := range ops {
		size += 1 + 3*binary.MaxVarintLen64 + len(op.Tree) + len(op.Key) + len(op.Value)
	}
	buf := make([]byte, 0, size)
	buf = append(buf, rowsPayloadMagic[:]...)
	buf = append(buf, RowsPayloadVersion, 0)
	buf = binary.AppendUvarint(buf, uint64(len(ops)))
	appendStr := func(b []byte, s []byte) []byte {
		b = binary.AppendUvarint(b, uint64(len(s)))
		return append(b, s...)
	}
	for _, op := range ops {
		var kind byte
		if op.Index {
			kind |= 1
		}
		if op.Deleted {
			kind |= 2
		}
		buf = append(buf, kind)
		buf = appendStr(buf, []byte(op.Tree))
		buf = appendStr(buf, []byte(op.Key))
		if !op.Deleted {
			buf = appendStr(buf, op.Value)
		}
	}
	buf = binary.AppendUvarint(buf, uint64(len(autoInc)))
	for name, v := range autoInc {
		buf = appendStr(buf, []byte(name))
		buf = binary.AppendVarint(buf, v)
	}
	return buf
}

var errRowsPayloadTruncated = errors.New("replication: truncated row payload")

// DecodeRowsPayload decodes a row payload.
func DecodeRowsPayload(data []byte) (*RowsPayload, error) {
	if !IsRowsPayload(data) {
		return nil, errors.New("replication: not a row payload")
	}
	p := data[4:]
	if len(p) < 2 {
		return nil, errRowsPayloadTruncated
	}
	if p[0] != RowsPayloadVersion {
		return nil, fmt.Errorf("replication: unsupported row payload version %d", p[0])
	}
	p = p[2:]
	readUvarint := func() (uint64, error) {
		v, n := binary.Uvarint(p)
		if n <= 0 {
			return 0, errRowsPayloadTruncated
		}
		p = p[n:]
		return v, nil
	}
	readStr := func() ([]byte, error) {
		n, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if n > uint64(len(p)) {
			return nil, errRowsPayloadTruncated
		}
		s := p[:n]
		p = p[n:]
		return s, nil
	}
	count, err := readUvarint()
	if err != nil {
		return nil, err
	}
	if count > uint64(len(p)) {
		return nil, errRowsPayloadTruncated
	}
	out := &RowsPayload{Ops: make([]RowOp, 0, count)}
	for i := uint64(0); i < count; i++ {
		if len(p) == 0 {
			return nil, errRowsPayloadTruncated
		}
		kind := p[0]
		p = p[1:]
		tree, err := readStr()
		if err != nil {
			return nil, err
		}
		key, err := readStr()
		if err != nil {
			return nil, err
		}
		op := RowOp{Tree: string(tree), Key: string(key), Index: kind&1 != 0, Deleted: kind&2 != 0}
		if !op.Deleted {
			v, err := readStr()
			if err != nil {
				return nil, err
			}
			op.Value = append([]byte(nil), v...)
		}
		out.Ops = append(out.Ops, op)
	}
	n, err := readUvarint()
	if err != nil {
		return nil, err
	}
	for i := uint64(0); i < n; i++ {
		name, err := readStr()
		if err != nil {
			return nil, err
		}
		v, m := binary.Varint(p)
		if m <= 0 {
			return nil, errRowsPayloadTruncated
		}
		p = p[m:]
		if out.AutoInc == nil {
			out.AutoInc = map[string]int64{}
		}
		out.AutoInc[string(name)] = v
	}
	return out, nil
}
