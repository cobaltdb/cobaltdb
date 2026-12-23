package binlog

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestBinlogWriterAndVerifySegment(t *testing.T) {
	dir := t.TempDir()
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	w, err := OpenWriter(Config{
		Dir:        dir,
		ServerID:   7,
		ServerUUID: uuid,
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	ts := time.Unix(1700000000, 0).UTC()
	g1, err := w.WriteQuery("app", "CREATE TABLE t (id INT PRIMARY KEY)", ts)
	if err != nil || g1 != 1 {
		t.Fatalf("WriteQuery = (%d, %v), want (1, nil)", g1, err)
	}
	g2, err := w.WriteXID(42, ts)
	if err != nil || g2 != 2 {
		t.Fatalf("WriteXID = (%d, %v), want (2, nil)", g2, err)
	}
	if err := w.Rotate(); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if got := w.CurrentFile(); got != "binlog.000002" {
		t.Fatalf("CurrentFile() = %q, want binlog.000002", got)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got, want := w.ExecutedGTIDs(), uuid+":1-2"; got != want {
		t.Fatalf("ExecutedGTIDs() = %q, want %q", got, want)
	}

	types1, err := VerifySegment(filepath.Join(dir, "binlog.000001"))
	if err != nil {
		t.Fatalf("VerifySegment(1): %v", err)
	}
	want1 := []uint8{EventFormatDescription, EventGTIDLog, EventQuery, EventGTIDLog, EventXID, EventRotate}
	if !reflect.DeepEqual(types1, want1) {
		t.Fatalf("segment 1 events = %v, want %v", types1, want1)
	}

	types2, err := VerifySegment(filepath.Join(dir, "binlog.000002"))
	if err != nil {
		t.Fatalf("VerifySegment(2): %v", err)
	}
	if !reflect.DeepEqual(types2, []uint8{EventFormatDescription}) {
		t.Fatalf("segment 2 events = %v, want [%d]", types2, EventFormatDescription)
	}

	idxRaw, err := os.ReadFile(filepath.Join(dir, "binlog.index"))
	if err != nil {
		t.Fatalf("read binlog.index: %v", err)
	}
	if got := strings.TrimSpace(string(idxRaw)); got != "binlog.000001\nbinlog.000002" {
		t.Fatalf("binlog.index = %q", got)
	}

	// Corrupting one byte must fail CRC32 verification.
	p1 := filepath.Join(dir, "binlog.000001")
	raw, err := os.ReadFile(p1)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-5] ^= 0xff
	if err := os.WriteFile(p1, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySegment(p1); err == nil {
		t.Fatal("expected CRC32 verification failure on corrupted segment")
	}
}

func TestBinlogWriterResumesExistingSegments(t *testing.T) {
	dir := t.TempDir()
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	ts := time.Unix(1700000500, 0).UTC()

	w1, err := OpenWriter(Config{Dir: dir, ServerID: 1, ServerUUID: uuid})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w1.WriteXID(1, ts); err != nil {
		t.Fatal(err)
	}
	if _, err := w1.WriteXID(2, ts); err != nil {
		t.Fatal(err)
	}
	if err := w1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopening must NOT overwrite binlog.000001 and must continue GNOs at 3.
	w2, err := OpenWriter(Config{Dir: dir, ServerID: 1, ServerUUID: uuid})
	if err != nil {
		t.Fatalf("reopen OpenWriter: %v", err)
	}
	if got := w2.CurrentFile(); got != "binlog.000002" {
		t.Fatalf("reopened CurrentFile() = %q, want binlog.000002", got)
	}
	g3, err := w2.WriteXID(3, ts)
	if err != nil || g3 != 3 {
		t.Fatalf("reopened WriteXID = (%d, %v), want (3, nil)", g3, err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := w2.ExecutedGTIDs(), uuid+":1-3"; got != want {
		t.Fatalf("ExecutedGTIDs() = %q, want %q", got, want)
	}
	segs, err := ListSegments(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(segs, []string{"binlog.000001", "binlog.000002"}) {
		t.Fatalf("segments = %v, want [binlog.000001 binlog.000002]", segs)
	}
}
