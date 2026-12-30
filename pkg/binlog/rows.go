package binlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"time"
)

// MySQL v4 row-based binlog event types and column type codes.
const (
	EventTableMap     uint8 = 19
	EventWriteRowsV2  uint8 = 30
	EventUpdateRowsV2 uint8 = 31
	EventDeleteRowsV2 uint8 = 32

	ColumnTypeLong     uint8 = 3
	ColumnTypeDouble   uint8 = 5
	ColumnTypeLongLong uint8 = 8
	ColumnTypeVarchar  uint8 = 15
	ColumnTypeBlob     uint8 = 252
)

// ColumnSpec describes one column in a TABLE_MAP_EVENT / WRITE_ROWS_EVENTv2.
type ColumnSpec struct {
	Type     uint8
	Metadata []byte // e.g., 2-byte max length for VARCHAR, 1-byte length size for BLOB
}

// WriteInsertRow writes a GTID-tagged TABLE_MAP_EVENT + WRITE_ROWS_EVENTv2 +
// XID_EVENT transaction for a single inserted row and returns the assigned GNO.
func (w *Writer) WriteInsertRow(tableID uint64, schema, table string, cols []ColumnSpec, row []interface{}, xid uint64, ts time.Time) (uint64, error) {
	if len(cols) == 0 || len(cols) != len(row) {
		return 0, fmt.Errorf("column spec count (%d) must match non-empty row length (%d)", len(cols), len(row))
	}
	if err := validateRowDescriptor(tableID, schema, table, cols); err != nil {
		return 0, err
	}
	tableMapBody := encodeTableMapBody(tableID, schema, table, cols)
	writeRowsBody, err := encodeWriteRowsV2Body(tableID, cols, row)
	if err != nil {
		return 0, err
	}
	return w.writeRowTxn(EventWriteRowsV2, tableMapBody, writeRowsBody, xid, ts)
}

// WriteDeleteRow writes a GTID-tagged TABLE_MAP_EVENT + DELETE_ROWS_EVENTv2 +
// XID_EVENT transaction for a single deleted row and returns the assigned GNO.
func (w *Writer) WriteDeleteRow(tableID uint64, schema, table string, cols []ColumnSpec, row []interface{}, xid uint64, ts time.Time) (uint64, error) {
	if len(cols) == 0 || len(cols) != len(row) {
		return 0, fmt.Errorf("column spec count (%d) must match non-empty row length (%d)", len(cols), len(row))
	}
	if err := validateRowDescriptor(tableID, schema, table, cols); err != nil {
		return 0, err
	}
	tableMapBody := encodeTableMapBody(tableID, schema, table, cols)
	deleteRowsBody, err := encodeWriteRowsV2Body(tableID, cols, row)
	if err != nil {
		return 0, err
	}
	return w.writeRowTxn(EventDeleteRowsV2, tableMapBody, deleteRowsBody, xid, ts)
}

// WriteUpdateRow writes a GTID-tagged TABLE_MAP_EVENT + UPDATE_ROWS_EVENTv2 +
// XID_EVENT transaction for a single updated row (before and after images) and
// returns the assigned GNO.
func (w *Writer) WriteUpdateRow(tableID uint64, schema, table string, cols []ColumnSpec, before, after []interface{}, xid uint64, ts time.Time) (uint64, error) {
	if len(cols) == 0 || len(cols) != len(before) || len(cols) != len(after) {
		return 0, fmt.Errorf("column spec count (%d) must match non-empty before (%d) and after (%d) row lengths", len(cols), len(before), len(after))
	}
	if err := validateRowDescriptor(tableID, schema, table, cols); err != nil {
		return 0, err
	}
	tableMapBody := encodeTableMapBody(tableID, schema, table, cols)
	updateRowsBody, err := encodeUpdateRowsV2Body(tableID, cols, before, after)
	if err != nil {
		return 0, err
	}
	return w.writeRowTxn(EventUpdateRowsV2, tableMapBody, updateRowsBody, xid, ts)
}

// validateRowDescriptor checks field widths before any transaction bytes are written.
func validateRowDescriptor(tableID uint64, schema, table string, cols []ColumnSpec) error {
	if tableID >= uint64(1)<<48 {
		return fmt.Errorf("table ID %d exceeds 48-bit field capacity", tableID)
	}
	if len(schema) > 255 || len(table) > 255 {
		return fmt.Errorf("schema and table names must fit one-byte length fields")
	}
	for i, col := range cols {
		switch col.Type {
		case ColumnTypeLong, ColumnTypeLongLong, ColumnTypeDouble, ColumnTypeVarchar, ColumnTypeBlob:
		default:
			return fmt.Errorf("column %d: unsupported binlog column type %d", i, col.Type)
		}
		if len(col.Metadata) != columnMetadataLen(col.Type) {
			return fmt.Errorf("column %d: invalid metadata length %d for type %d", i, len(col.Metadata), col.Type)
		}
		if col.Type == ColumnTypeBlob && (col.Metadata[0] < 1 || col.Metadata[0] > 4) {
			return fmt.Errorf("column %d: BLOB length size must be between 1 and 4", i)
		}
	}
	return nil
}

func (w *Writer) writeRowTxn(rowEventType uint8, tableMapBody, rowEventBody []byte, xid uint64, ts time.Time) (uint64, error) {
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
	if err := w.appendEventLocked(EventTableMap, ts, tableMapBody); err != nil {
		return 0, err
	}
	if err := w.appendEventLocked(rowEventType, ts, rowEventBody); err != nil {
		return 0, err
	}
	var xidBody [8]byte
	binary.LittleEndian.PutUint64(xidBody[:], xid)
	if err := w.appendEventLocked(EventXID, ts, xidBody[:]); err != nil {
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

func encodeUpdateRowsV2Body(tableID uint64, cols []ColumnSpec, before, after []interface{}) ([]byte, error) {
	var b bytes.Buffer
	writeUint48(&b, tableID)
	_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // flags
	_ = binary.Write(&b, binary.LittleEndian, uint16(2)) // extra_data_len (header only)
	writeLenEncInt(&b, uint64(len(cols)))

	bitmapLen := (len(cols) + 7) / 8
	present := make([]byte, bitmapLen)
	for i := range cols {
		present[i/8] |= 1 << uint(i%8)
	}
	b.Write(present) // before-image columns present
	b.Write(present) // after-image columns present

	if err := writeRowImage(&b, cols, before); err != nil {
		return nil, fmt.Errorf("before image: %w", err)
	}
	if err := writeRowImage(&b, cols, after); err != nil {
		return nil, fmt.Errorf("after image: %w", err)
	}
	return b.Bytes(), nil
}

func writeRowImage(b *bytes.Buffer, cols []ColumnSpec, row []interface{}) error {
	bitmapLen := (len(cols) + 7) / 8
	nulls := make([]byte, bitmapLen)
	for i, v := range row {
		if v == nil {
			nulls[i/8] |= 1 << uint(i%8)
		}
	}
	b.Write(nulls)
	for i, c := range cols {
		if row[i] == nil {
			continue
		}
		if err := encodeRowValue(b, c, row[i]); err != nil {
			return fmt.Errorf("column %d: %w", i, err)
		}
	}
	return nil
}

func encodeTableMapBody(tableID uint64, schema, table string, cols []ColumnSpec) []byte {
	var b bytes.Buffer
	writeUint48(&b, tableID)
	_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // flags
	b.WriteByte(byte(len(schema)))
	b.WriteString(schema)
	b.WriteByte(0)
	b.WriteByte(byte(len(table)))
	b.WriteString(table)
	b.WriteByte(0)
	writeLenEncInt(&b, uint64(len(cols)))
	var meta bytes.Buffer
	nullBitmap := make([]byte, (len(cols)+7)/8)
	for i, c := range cols {
		b.WriteByte(c.Type)
		meta.Write(c.Metadata)
		nullBitmap[i/8] |= 1 << uint(i%8)
	}
	writeLenEncInt(&b, uint64(meta.Len()))
	b.Write(meta.Bytes())
	b.Write(nullBitmap)
	return b.Bytes()
}

func encodeWriteRowsV2Body(tableID uint64, cols []ColumnSpec, row []interface{}) ([]byte, error) {
	var b bytes.Buffer
	writeUint48(&b, tableID)
	_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // flags
	_ = binary.Write(&b, binary.LittleEndian, uint16(2)) // extra_data_len (header only)
	writeLenEncInt(&b, uint64(len(cols)))

	bitmapLen := (len(cols) + 7) / 8
	present := make([]byte, bitmapLen)
	nulls := make([]byte, bitmapLen)
	for i, v := range row {
		present[i/8] |= 1 << uint(i%8)
		if v == nil {
			nulls[i/8] |= 1 << uint(i%8)
		}
	}
	b.Write(present)
	b.Write(nulls)

	for i, c := range cols {
		v := row[i]
		if v == nil {
			continue
		}
		if err := encodeRowValue(&b, c, v); err != nil {
			return nil, fmt.Errorf("column %d: %w", i, err)
		}
	}
	return b.Bytes(), nil
}

func encodeRowValue(b *bytes.Buffer, c ColumnSpec, v interface{}) error {
	switch c.Type {
	case ColumnTypeLong:
		n, ok := asInt64(v)
		if !ok {
			return fmt.Errorf("expected integer for LONG, got %T", v)
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			return fmt.Errorf("LONG value %d is out of signed 32-bit range", n)
		}
		return binary.Write(b, binary.LittleEndian, int32(n))
	case ColumnTypeLongLong:
		n, ok := asInt64(v)
		if !ok {
			return fmt.Errorf("expected integer for LONGLONG, got %T", v)
		}
		return binary.Write(b, binary.LittleEndian, n)
	case ColumnTypeDouble:
		f, ok := v.(float64)
		if !ok {
			return fmt.Errorf("expected float64 for DOUBLE, got %T", v)
		}
		return binary.Write(b, binary.LittleEndian, math.Float64bits(f))
	case ColumnTypeVarchar:
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("expected string for VARCHAR, got %T", v)
		}
		maxLen := uint16(255)
		if len(c.Metadata) >= 2 {
			maxLen = binary.LittleEndian.Uint16(c.Metadata[0:2])
		}
		if len(s) > int(maxLen) {
			return fmt.Errorf("VARCHAR length %d exceeds declared maximum %d", len(s), maxLen)
		}
		twoByteLen := maxLen >= 256
		if !twoByteLen {
			b.WriteByte(byte(len(s)))
		} else {
			_ = binary.Write(b, binary.LittleEndian, uint16(len(s)))
		}
		b.WriteString(s)
		return nil
	case ColumnTypeBlob:
		var raw []byte
		switch x := v.(type) {
		case []byte:
			raw = x
		case string:
			raw = []byte(x)
		default:
			return fmt.Errorf("expected []byte or string for BLOB, got %T", v)
		}
		lenBytes := 4
		if len(c.Metadata) >= 1 && c.Metadata[0] >= 1 && c.Metadata[0] <= 4 {
			lenBytes = int(c.Metadata[0])
		}
		if uint64(len(raw)) >= uint64(1)<<uint(8*lenBytes) {
			return fmt.Errorf("BLOB length %d exceeds %d-byte length capacity", len(raw), lenBytes)
		}
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(raw)))
		b.Write(lenBuf[:lenBytes])
		b.Write(raw)
		return nil
	default:
		return fmt.Errorf("unsupported binlog column type %d", c.Type)
	}
}

func asInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	default:
		return 0, false
	}
}

func writeUint48(b *bytes.Buffer, v uint64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	b.Write(buf[:6])
}

func writeLenEncInt(b *bytes.Buffer, v uint64) {
	switch {
	case v < 251:
		b.WriteByte(byte(v))
	case v < 1<<16:
		b.WriteByte(0xfc)
		_ = binary.Write(b, binary.LittleEndian, uint16(v))
	case v < 1<<24:
		b.WriteByte(0xfd)
		b.WriteByte(byte(v))
		b.WriteByte(byte(v >> 8))
		b.WriteByte(byte(v >> 16))
	default:
		b.WriteByte(0xfe)
		_ = binary.Write(b, binary.LittleEndian, v)
	}
}
