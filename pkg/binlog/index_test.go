package binlog

import (
	"reflect"
	"testing"
	"time"
)

func TestStreamIndexAcrossRotatedSegments(t *testing.T) {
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
	ts := time.Unix(1700000300, 0).UTC()
	if _, err := w.WriteXID(1, ts); err != nil {
		t.Fatal(err)
	}
	if err := w.Rotate(); err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteXID(2, ts); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	segs, err := ListSegments(dir, "")
	if err != nil {
		t.Fatalf("ListSegments: %v", err)
	}
	if !reflect.DeepEqual(segs, []string{"binlog.000001", "binlog.000002"}) {
		t.Fatalf("ListSegments = %v", segs)
	}

	skip := NewGTIDSet()
	skip.Add(uuid, 1)

	var seen []string
	err = StreamIndex(dir, "", skip, func(seg string, ev Event) error {
		if ev.Type == EventGTIDLog {
			seen = append(seen, seg+":"+ev.GTID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamIndex: %v", err)
	}
	want := []string{"binlog.000002:" + uuid + ":2"}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("seen = %v, want %v", seen, want)
	}
}
