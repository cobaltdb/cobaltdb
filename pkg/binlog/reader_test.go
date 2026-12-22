package binlog

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestStreamEventsSkipsExecutedGTIDs(t *testing.T) {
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
	ts := time.Unix(1700000200, 0).UTC()
	if _, err := w.WriteQuery("app", "CREATE TABLE t (id INT)", ts); err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteXID(10, ts); err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteXID(20, ts); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	skip := NewGTIDSet()
	skip.Add(uuid, 1)
	skip.Add(uuid, 2)

	var gotTypes []uint8
	var gotGTIDs []string
	err = StreamEvents(filepath.Join(dir, "binlog.000001"), 0, skip, func(ev Event) error {
		gotTypes = append(gotTypes, ev.Type)
		if ev.Type == EventGTIDLog {
			gotGTIDs = append(gotGTIDs, ev.GTID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}
	wantTypes := []uint8{EventFormatDescription, EventGTIDLog, EventXID}
	if !reflect.DeepEqual(gotTypes, wantTypes) {
		t.Fatalf("event types = %v, want %v", gotTypes, wantTypes)
	}
	if !reflect.DeepEqual(gotGTIDs, []string{uuid + ":3"}) {
		t.Fatalf("gtids = %v, want [%s:3]", gotGTIDs, uuid)
	}
}
