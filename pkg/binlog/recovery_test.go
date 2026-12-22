package binlog

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestRepairSegmentTailTruncatesTornAndDanglingGTID(t *testing.T) {
	dir := t.TempDir()
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	w, err := OpenWriter(Config{
		Dir:        dir,
		ServerID:   1,
		ServerUUID: uuid,
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Unix(1700000000, 0).UTC()
	if _, err := w.WriteQuery("app", "CREATE TABLE t (id INT)", ts); err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteXID(1, ts); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	segPath := filepath.Join(dir, "binlog.000001")
	cleanRaw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}

	// Clean segment requires no truncation.
	res, err := RepairSegmentTail(segPath)
	if err != nil {
		t.Fatalf("clean RepairSegmentTail: %v", err)
	}
	if res.TruncatedBytes != 0 || res.LastGNO != 2 || res.ExecutedGTIDs.String() != uuid+":1-2" {
		t.Fatalf("unexpected clean result: %+v (%q)", res, res.ExecutedGTIDs.String())
	}

	// Case 1: Append torn partial event bytes and verify truncation back to clean length.
	torn := append(append([]byte(nil), cleanRaw...), 0xaa, 0xbb, 0xcc, 0xdd, 0xee)
	if err := os.WriteFile(segPath, torn, 0600); err != nil {
		t.Fatal(err)
	}
	res, err = RepairSegmentTail(segPath)
	if err != nil {
		t.Fatalf("torn RepairSegmentTail: %v", err)
	}
	if res.TruncatedBytes != 5 || res.LastGoodOffset != int64(len(cleanRaw)) {
		t.Fatalf("unexpected torn recovery result: %+v", res)
	}
	if _, err := VerifySegment(segPath); err != nil {
		t.Fatalf("segment invalid after torn repair: %v", err)
	}

	// Case 2: Append a valid GTID_LOG_EVENT without a following XID/QUERY (crash mid-txn).
	w2, err := OpenWriter(Config{
		Dir:        dir,
		BaseName:   "dangling",
		ServerID:   1,
		ServerUUID: uuid,
		InitialGNO: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w2.WriteXID(9, ts); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	dPath := filepath.Join(dir, "dangling.000001")
	dRaw, err := os.ReadFile(dPath)
	if err != nil {
		t.Fatal(err)
	}
	// Strip the trailing XID_EVENT so the segment ends with an uncommitted GTID_LOG_EVENT.
	typesBefore, err := VerifySegment(dPath)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(typesBefore, []uint8{EventFormatDescription, EventGTIDLog, EventXID}) {
		t.Fatalf("unexpected events: %v", typesBefore)
	}
	// XID_EVENT body is 8 bytes -> total event size is 19 + 8 + 4 = 31 bytes.
	if err := os.WriteFile(dPath, dRaw[:len(dRaw)-31], 0600); err != nil {
		t.Fatal(err)
	}
	resD, err := RepairSegmentTail(dPath)
	if err != nil {
		t.Fatalf("dangling RepairSegmentTail: %v", err)
	}
	if resD.TruncatedBytes == 0 || resD.LastGNO != 0 {
		t.Fatalf("expected dangling GTID truncation and LastGNO=0, got %+v", resD)
	}
	typesAfter, err := VerifySegment(dPath)
	if err != nil {
		t.Fatalf("VerifySegment after dangling repair: %v", err)
	}
	if !reflect.DeepEqual(typesAfter, []uint8{EventFormatDescription}) {
		t.Fatalf("events after dangling repair = %v, want [%d]", typesAfter, EventFormatDescription)
	}
}
