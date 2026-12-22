package binlog

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestBinlogWriteInsertRowAndRecover(t *testing.T) {
	dir := t.TempDir()
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	w, err := OpenWriter(Config{
		Dir:        dir,
		ServerID:   3,
		ServerUUID: uuid,
	})
	if err != nil {
		t.Fatal(err)
	}

	cols := []ColumnSpec{
		{Type: ColumnTypeLongLong},
		{Type: ColumnTypeVarchar, Metadata: []byte{100, 0}},
		{Type: ColumnTypeDouble},
		{Type: ColumnTypeBlob, Metadata: []byte{4}},
		{Type: ColumnTypeLong},
	}
	row := []interface{}{int64(42), "alice", 3.5, []byte{0x01, 0x02}, nil}
	ts := time.Unix(1700000100, 0).UTC()

	gno, err := w.WriteInsertRow(101, "app", "users", cols, row, 7, ts)
	if err != nil || gno != 1 {
		t.Fatalf("WriteInsertRow = (%d, %v), want (1, nil)", gno, err)
	}
	after := []interface{}{int64(42), "bob", 4.25, []byte{0x03}, int32(9)}
	gno2, err := w.WriteUpdateRow(101, "app", "users", cols, row, after, 8, ts)
	if err != nil || gno2 != 2 {
		t.Fatalf("WriteUpdateRow = (%d, %v), want (2, nil)", gno2, err)
	}
	gno3, err := w.WriteDeleteRow(101, "app", "users", cols, after, 9, ts)
	if err != nil || gno3 != 3 {
		t.Fatalf("WriteDeleteRow = (%d, %v), want (3, nil)", gno3, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	segPath := filepath.Join(dir, "binlog.000001")
	types, err := VerifySegment(segPath)
	if err != nil {
		t.Fatalf("VerifySegment: %v", err)
	}
	want := []uint8{
		EventFormatDescription,
		EventGTIDLog, EventTableMap, EventWriteRowsV2, EventXID,
		EventGTIDLog, EventTableMap, EventUpdateRowsV2, EventXID,
		EventGTIDLog, EventTableMap, EventDeleteRowsV2, EventXID,
	}
	if !reflect.DeepEqual(types, want) {
		t.Fatalf("events = %v, want %v", types, want)
	}

	res, err := RepairSegmentTail(segPath)
	if err != nil {
		t.Fatalf("RepairSegmentTail: %v", err)
	}
	if res.TruncatedBytes != 0 || res.LastGNO != 3 || res.ExecutedGTIDs.String() != uuid+":1-3" {
		t.Fatalf("unexpected recovery result: %+v (%q)", res, res.ExecutedGTIDs.String())
	}
}
