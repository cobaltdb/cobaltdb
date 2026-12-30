package binlog

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
)

// TableMapEvent is the decoded payload of a MySQL v4 TABLE_MAP_EVENT.
type TableMapEvent struct {
	TableID uint64
	Schema  string
	Table   string
	Columns []ColumnSpec
}

// RowsEvent is the decoded payload of a MySQL v4 WRITE/UPDATE/DELETE_ROWS_EVENTv2.
// For EventWriteRowsV2 and EventDeleteRowsV2, Rows holds the affected row images.
// For EventUpdateRowsV2, BeforeRows[i] and Rows[i] hold the before/after image pair.
type RowsEvent struct {
	TableID    uint64
	EventType  uint8
	BeforeRows [][]interface{}
	Rows       [][]interface{}
}

// QueryEvent is the decoded payload of a MySQL v4 QUERY_EVENT.
type QueryEvent struct {
	Schema string
	Query  string
}

// EventBody returns the event payload slice between the 19-byte v4 header and
// the 4-byte trailing CRC32 checksum.
func EventBody(ev Event) ([]byte, error) {
	if len(ev.Raw) < EventHeaderLen+ChecksumLen {
		return nil, fmt.Errorf("binlog event too short: %d bytes", len(ev.Raw))
	}
	return ev.Raw[EventHeaderLen : len(ev.Raw)-ChecksumLen], nil
}

// DecodeQueryBody decodes a MySQL v4 QUERY_EVENT body.
func DecodeQueryBody(body []byte) (*QueryEvent, error) {
	// Post-header: thread_id(4) + exec_time(4) + schema_len(1) + error_code(2) + status_vars_len(2) = 13 bytes.
	if len(body) < 13 {
		return nil, fmt.Errorf("truncated QUERY_EVENT body: %d bytes", len(body))
	}
	schemaLen := int(body[8])
	statusVarsLen := int(binary.LittleEndian.Uint16(body[11:13]))
	pos := 13 + statusVarsLen
	if pos+schemaLen+1 > len(body) {
		return nil, fmt.Errorf("truncated QUERY_EVENT schema/status vars (len=%d, need=%d)", len(body), pos+schemaLen+1)
	}
	schema := string(body[pos : pos+schemaLen])
	pos += schemaLen + 1 // skip NUL terminator
	return &QueryEvent{
		Schema: schema,
		Query:  string(body[pos:]),
	}, nil
}

// DecodeTableMapBody decodes a MySQL v4 TABLE_MAP_EVENT body.
func DecodeTableMapBody(body []byte) (*TableMapEvent, error) {
	if len(body) < 10 {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT body: %d bytes", len(body))
	}
	tableID := readUint48(body[0:6])
	pos := 8 // table_id(6) + flags(2)

	if pos >= len(body) {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT schema length")
	}
	schemaLen := int(body[pos])
	pos++
	if pos+schemaLen+1 > len(body) {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT schema")
	}
	schema := string(body[pos : pos+schemaLen])
	pos += schemaLen + 1 // NUL

	if pos >= len(body) {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT table length")
	}
	tableLen := int(body[pos])
	pos++
	if pos+tableLen+1 > len(body) {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT table")
	}
	table := string(body[pos : pos+tableLen])
	pos += tableLen + 1 // NUL

	colCount, n, err := readLenEncInt(body[pos:])
	if err != nil {
		return nil, fmt.Errorf("TABLE_MAP_EVENT column count: %w", err)
	}
	pos += n
	if pos+int(colCount) > len(body) {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT column types")
	}
	colTypes := body[pos : pos+int(colCount)]
	pos += int(colCount)

	metaLen, n, err := readLenEncInt(body[pos:])
	if err != nil {
		return nil, fmt.Errorf("TABLE_MAP_EVENT metadata length: %w", err)
	}
	pos += n
	if pos+int(metaLen) > len(body) {
		return nil, fmt.Errorf("truncated TABLE_MAP_EVENT metadata block")
	}
	metaBlock := body[pos : pos+int(metaLen)]

	cols := make([]ColumnSpec, int(colCount))
	metaPos := 0
	for i, ct := range colTypes {
		cols[i].Type = ct
		mLen := columnMetadataLen(ct)
		if mLen > 0 {
			if metaPos+mLen > len(metaBlock) {
				return nil, fmt.Errorf("truncated TABLE_MAP_EVENT metadata for column %d (type %d)", i, ct)
			}
			cols[i].Metadata = append([]byte(nil), metaBlock[metaPos:metaPos+mLen]...)
			metaPos += mLen
		}
	}

	return &TableMapEvent{
		TableID: tableID,
		Schema:  schema,
		Table:   table,
		Columns: cols,
	}, nil
}

// DecodeRowsV2Body decodes a MySQL v4 WRITE/UPDATE/DELETE_ROWS_EVENTv2 body
// using the column definitions from tm.
func DecodeRowsV2Body(eventType uint8, body []byte, tm *TableMapEvent) (*RowsEvent, error) {
	if tm == nil {
		return nil, fmt.Errorf("missing TABLE_MAP_EVENT for rows event %d", eventType)
	}
	if len(body) < 10 {
		return nil, fmt.Errorf("truncated ROWS_EVENTv2 body: %d bytes", len(body))
	}
	tableID := readUint48(body[0:6])
	extraDataLen := int(binary.LittleEndian.Uint16(body[8:10]))
	if extraDataLen < 2 || 8+extraDataLen > len(body) {
		return nil, fmt.Errorf("invalid ROWS_EVENTv2 extra_data_len %d", extraDataLen)
	}
	pos := 8 + extraDataLen

	colCount, n, err := readLenEncInt(body[pos:])
	if err != nil {
		return nil, fmt.Errorf("ROWS_EVENTv2 column count: %w", err)
	}
	pos += n
	if int(colCount) != len(tm.Columns) {
		return nil, fmt.Errorf("ROWS_EVENTv2 column count %d != TABLE_MAP count %d", colCount, len(tm.Columns))
	}

	bitmapLen := (len(tm.Columns) + 7) / 8
	if pos+bitmapLen > len(body) {
		return nil, fmt.Errorf("truncated ROWS_EVENTv2 columns-present bitmap")
	}
	beforePresent := body[pos : pos+bitmapLen]
	pos += bitmapLen

	var afterPresent []byte
	if eventType == EventUpdateRowsV2 {
		if pos+bitmapLen > len(body) {
			return nil, fmt.Errorf("truncated UPDATE_ROWS_EVENTv2 after-image bitmap")
		}
		afterPresent = body[pos : pos+bitmapLen]
		pos += bitmapLen
	}

	out := &RowsEvent{
		TableID:   tableID,
		EventType: eventType,
	}

	for pos < len(body) {
		if eventType == EventUpdateRowsV2 {
			before, consumed, err := decodeRowImage(body[pos:], tm.Columns, beforePresent)
			if err != nil {
				return nil, fmt.Errorf("UPDATE_ROWS_EVENTv2 before image: %w", err)
			}
			pos += consumed
			after, consumed, err := decodeRowImage(body[pos:], tm.Columns, afterPresent)
			if err != nil {
				return nil, fmt.Errorf("UPDATE_ROWS_EVENTv2 after image: %w", err)
			}
			pos += consumed
			out.BeforeRows = append(out.BeforeRows, before)
			out.Rows = append(out.Rows, after)
		} else {
			row, consumed, err := decodeRowImage(body[pos:], tm.Columns, beforePresent)
			if err != nil {
				return nil, fmt.Errorf("ROWS_EVENTv2 row image: %w", err)
			}
			pos += consumed
			out.Rows = append(out.Rows, row)
		}
	}
	return out, nil
}

func decodeRowImage(data []byte, cols []ColumnSpec, presentBitmap []byte) ([]interface{}, int, error) {
	presentCount := 0
	for i := range cols {
		if bitmapBit(presentBitmap, i) {
			presentCount++
		}
	}
	nullBitmapLen := (presentCount + 7) / 8
	if len(data) < nullBitmapLen {
		return nil, 0, fmt.Errorf("truncated row NULL bitmap (need %d, have %d)", nullBitmapLen, len(data))
	}
	nullBitmap := data[:nullBitmapLen]
	pos := nullBitmapLen

	row := make([]interface{}, len(cols))
	presentIdx := 0
	for i, c := range cols {
		if !bitmapBit(presentBitmap, i) {
			continue
		}
		isNull := bitmapBit(nullBitmap, presentIdx)
		presentIdx++
		if isNull {
			row[i] = nil
			continue
		}
		val, consumed, err := decodeRowValue(data[pos:], c)
		if err != nil {
			return nil, 0, fmt.Errorf("column %d (type %d): %w", i, c.Type, err)
		}
		row[i] = val
		pos += consumed
	}
	return row, pos, nil
}

func decodeRowValue(data []byte, c ColumnSpec) (interface{}, int, error) {
	switch c.Type {
	case ColumnTypeLong:
		if len(data) < 4 {
			return nil, 0, fmt.Errorf("truncated LONG value")
		}
		return int64(int32(binary.LittleEndian.Uint32(data[0:4]))), 4, nil
	case ColumnTypeLongLong:
		if len(data) < 8 {
			return nil, 0, fmt.Errorf("truncated LONGLONG value")
		}
		return int64(binary.LittleEndian.Uint64(data[0:8])), 8, nil
	case ColumnTypeDouble:
		if len(data) < 8 {
			return nil, 0, fmt.Errorf("truncated DOUBLE value")
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(data[0:8])), 8, nil
	case ColumnTypeVarchar:
		maxLen := uint16(255)
		if len(c.Metadata) >= 2 {
			maxLen = binary.LittleEndian.Uint16(c.Metadata[0:2])
		}
		lenBytes := 1
		if maxLen >= 256 {
			lenBytes = 2
		}
		if len(data) < lenBytes {
			return nil, 0, fmt.Errorf("truncated VARCHAR length")
		}
		var strLen int
		if lenBytes == 1 {
			strLen = int(data[0])
		} else {
			strLen = int(binary.LittleEndian.Uint16(data[0:2]))
		}
		if len(data) < lenBytes+strLen {
			return nil, 0, fmt.Errorf("truncated VARCHAR payload (need %d, have %d)", strLen, len(data)-lenBytes)
		}
		return string(data[lenBytes : lenBytes+strLen]), lenBytes + strLen, nil
	case ColumnTypeBlob:
		lenBytes := 4
		if len(c.Metadata) >= 1 && c.Metadata[0] >= 1 && c.Metadata[0] <= 4 {
			lenBytes = int(c.Metadata[0])
		}
		if len(data) < lenBytes {
			return nil, 0, fmt.Errorf("truncated BLOB length")
		}
		var blobLen int
		switch lenBytes {
		case 1:
			blobLen = int(data[0])
		case 2:
			blobLen = int(binary.LittleEndian.Uint16(data[0:2]))
		case 3:
			blobLen = int(data[0]) | int(data[1])<<8 | int(data[2])<<16
		case 4:
			blobLen = int(binary.LittleEndian.Uint32(data[0:4]))
		}
		if len(data) < lenBytes+blobLen {
			return nil, 0, fmt.Errorf("truncated BLOB payload (need %d, have %d)", blobLen, len(data)-lenBytes)
		}
		out := make([]byte, blobLen)
		copy(out, data[lenBytes:lenBytes+blobLen])
		return out, lenBytes + blobLen, nil
	default:
		return nil, 0, fmt.Errorf("unsupported binlog column type %d", c.Type)
	}
}

func columnMetadataLen(colType uint8) int {
	switch colType {
	case ColumnTypeVarchar:
		return 2
	case ColumnTypeBlob:
		return 1
	default:
		return 0
	}
}

func bitmapBit(bitmap []byte, idx int) bool {
	return (bitmap[idx/8] & (1 << uint(idx%8))) != 0
}

func readUint48(b []byte) uint64 {
	var buf [8]byte
	copy(buf[:6], b[:6])
	return binary.LittleEndian.Uint64(buf[:])
}

func readLenEncInt(b []byte) (uint64, int, error) {
	if len(b) == 0 {
		return 0, 0, fmt.Errorf("unexpected EOF reading lenenc int")
	}
	switch b[0] {
	case 0xfc:
		if len(b) < 3 {
			return 0, 0, fmt.Errorf("truncated 2-byte lenenc int")
		}
		return uint64(binary.LittleEndian.Uint16(b[1:3])), 3, nil
	case 0xfd:
		if len(b) < 4 {
			return 0, 0, fmt.Errorf("truncated 3-byte lenenc int")
		}
		return uint64(b[1]) | uint64(b[2])<<8 | uint64(b[3])<<16, 4, nil
	case 0xfe:
		if len(b) < 9 {
			return 0, 0, fmt.Errorf("truncated 8-byte lenenc int")
		}
		return binary.LittleEndian.Uint64(b[1:9]), 9, nil
	default:
		return uint64(b[0]), 1, nil
	}
}

// queryTransactionBoundary distinguishes a standalone statement from a
// statement inside an explicit transaction, whose commit marker follows.
func queryTransactionBoundary(query string, explicit bool) (bool, bool) {
	switch strings.ToUpper(strings.TrimSpace(query)) {
	case "BEGIN":
		return true, false
	case "COMMIT", "ROLLBACK":
		return false, true
	default:
		return explicit, !explicit
	}
}
