package binlog

import (
	"bytes"
	"context"
	"encoding/binary"
	"reflect"
	"strings"
	"testing"
	"time"
)

type recordedOp struct {
	Kind   string
	Schema string
	Table  string
	Query  string
	Before []interface{}
	Row    []interface{}
}

type recordingHandler struct {
	ops []recordedOp
}

func (h *recordingHandler) OnQuery(_ context.Context, schema, q string) error {
	h.ops = append(h.ops, recordedOp{Kind: "QUERY", Schema: schema, Query: q})
	return nil
}

func (h *recordingHandler) OnInsert(_ context.Context, tm *TableMapEvent, row []interface{}) error {
	h.ops = append(h.ops, recordedOp{Kind: "INSERT", Schema: tm.Schema, Table: tm.Table, Row: row})
	return nil
}

func (h *recordingHandler) OnUpdate(_ context.Context, tm *TableMapEvent, before, after []interface{}) error {
	h.ops = append(h.ops, recordedOp{Kind: "UPDATE", Schema: tm.Schema, Table: tm.Table, Before: before, Row: after})
	return nil
}

func (h *recordingHandler) OnDelete(_ context.Context, tm *TableMapEvent, row []interface{}) error {
	h.ops = append(h.ops, recordedOp{Kind: "DELETE", Schema: tm.Schema, Table: tm.Table, Row: row})
	return nil
}

func TestApplierRoundTripAndGTIDIdempotency(t *testing.T) {
	dir := t.TempDir()
	uuid := "11111111-2222-3333-4444-555555555555"
	w, err := OpenWriter(Config{
		Dir:         dir,
		BaseName:    "binlog",
		ServerID:    7,
		ServerUUID:  uuid,
		MaxFileSize: 256, // force rotation across transactions
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}

	ts := time.Unix(1700000000, 0).UTC()
	if _, err := w.WriteQuery("app", "CREATE TABLE items (id INT, big BIGINT, score DOUBLE, name VARCHAR(500), raw BLOB)", ts); err != nil {
		t.Fatalf("WriteQuery: %v", err)
	}

	var vcMeta [2]byte
	binary.LittleEndian.PutUint16(vcMeta[:], 500) // >= 256 -> 2-byte length prefix
	cols := []ColumnSpec{
		{Type: ColumnTypeLong},
		{Type: ColumnTypeLongLong},
		{Type: ColumnTypeDouble},
		{Type: ColumnTypeVarchar, Metadata: vcMeta[:]},
		{Type: ColumnTypeBlob, Metadata: []byte{4}},
	}

	longStr := strings.Repeat("a", 300)
	// Note: encodeRowValue encodes VARCHAR with 1-byte length when len(s)<256 and 2-byte when >=256.
	// Using len>=256 matches vcMeta=500 (>=256).
	row1 := []interface{}{int64(42), int64(9000000000), 3.25, longStr, []byte{0xde, 0xad, 0xbe, 0xef}}
	row1After := []interface{}{int64(42), int64(9000000001), nil, longStr + "!", []byte("updated")}

	if _, err := w.WriteInsertRow(101, "app", "items", cols, row1, 1, ts); err != nil {
		t.Fatalf("WriteInsertRow: %v", err)
	}
	if _, err := w.WriteUpdateRow(101, "app", "items", cols, row1, row1After, 2, ts); err != nil {
		t.Fatalf("WriteUpdateRow: %v", err)
	}
	if _, err := w.WriteDeleteRow(101, "app", "items", cols, row1After, 3, ts); err != nil {
		t.Fatalf("WriteDeleteRow: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	h := &recordingHandler{}
	applier := NewApplier(nil, h)
	ctx := context.Background()
	if err := applier.ApplyIndex(ctx, dir, "binlog"); err != nil {
		t.Fatalf("ApplyIndex: %v", err)
	}

	if len(h.ops) != 4 {
		t.Fatalf("applied ops = %d, want 4: %+v", len(h.ops), h.ops)
	}
	if h.ops[0].Kind != "QUERY" || h.ops[0].Schema != "app" || !strings.HasPrefix(h.ops[0].Query, "CREATE TABLE items") {
		t.Fatalf("op[0] = %+v", h.ops[0])
	}
	if h.ops[1].Kind != "INSERT" || h.ops[1].Schema != "app" || h.ops[1].Table != "items" || !reflect.DeepEqual(h.ops[1].Row, row1) {
		t.Fatalf("op[1] = %+v, want row %+v", h.ops[1], row1)
	}
	if h.ops[2].Kind != "UPDATE" || !reflect.DeepEqual(h.ops[2].Before, row1) || !reflect.DeepEqual(h.ops[2].Row, row1After) {
		t.Fatalf("op[2] = %+v", h.ops[2])
	}
	if h.ops[3].Kind != "DELETE" || !reflect.DeepEqual(h.ops[3].Row, row1After) {
		t.Fatalf("op[3] = %+v", h.ops[3])
	}
	if got := applier.ExecutedGTIDs().String(); got != uuid+":1-4" {
		t.Fatalf("ExecutedGTIDs = %q, want %q", got, uuid+":1-4")
	}

	// Replaying the same index must skip every already-executed GTID (0 new ops).
	if err := applier.ApplyIndex(ctx, dir, "binlog"); err != nil {
		t.Fatalf("second ApplyIndex: %v", err)
	}
	if len(h.ops) != 4 {
		t.Fatalf("expected idempotent replay with 4 total ops, got %d", len(h.ops))
	}
}

func TestDecodeShortVarcharAndMalformedBodies(t *testing.T) {
	var shortMeta [2]byte
	binary.LittleEndian.PutUint16(shortMeta[:], 100)
	cols := []ColumnSpec{{Type: ColumnTypeVarchar, Metadata: shortMeta[:]}}
	tmBody := encodeTableMapBody(5, "db1", "t1", cols)
	tm, err := DecodeTableMapBody(tmBody)
	if err != nil {
		t.Fatalf("DecodeTableMapBody: %v", err)
	}
	wrBody, err := encodeWriteRowsV2Body(5, cols, []interface{}{"hello"})
	if err != nil {
		t.Fatalf("encodeWriteRowsV2Body: %v", err)
	}
	re, err := DecodeRowsV2Body(EventWriteRowsV2, wrBody, tm)
	if err != nil {
		t.Fatalf("DecodeRowsV2Body: %v", err)
	}
	if len(re.Rows) != 1 || re.Rows[0][0] != "hello" {
		t.Fatalf("decoded rows = %+v, want [[hello]]", re.Rows)
	}

	// Malformed / truncated bodies must return errors without panicking.
	if _, err := DecodeQueryBody([]byte{1, 2}); err == nil {
		t.Error("expected error for truncated QUERY_EVENT")
	}
	if _, err := DecodeTableMapBody([]byte{1, 2}); err == nil {
		t.Error("expected error for truncated TABLE_MAP_EVENT")
	}
	if _, err := DecodeRowsV2Body(EventWriteRowsV2, []byte{1, 2}, tm); err == nil {
		t.Error("expected error for truncated ROWS_EVENTv2")
	}
	if _, err := DecodeRowsV2Body(EventWriteRowsV2, wrBody, nil); err == nil {
		t.Error("expected error for missing TABLE_MAP_EVENT")
	}
	if _, err := EventBody(Event{Raw: bytes.Repeat([]byte{0}, 10)}); err == nil {
		t.Error("expected error for short raw event")
	}
}
