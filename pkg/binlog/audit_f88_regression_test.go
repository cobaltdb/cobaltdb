package binlog

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

func TestRegressionF88(t *testing.T) {
	check := func(i int) bool {
		const uuid = "11111111-2222-3333-4444-555555555555"
		var events []Event
		raw := append([]byte(nil), BinlogMagic...)
		add := func(kind uint8, body []byte) {
			size := EventHeaderLen + len(body) + ChecksumLen
			b := make([]byte, size)
			b[4] = kind
			binary.LittleEndian.PutUint32(b[9:13], uint32(size))
			binary.LittleEndian.PutUint32(b[13:17], uint32(len(raw)+size))
			copy(b[19:], body)
			binary.LittleEndian.PutUint32(b[size-4:], crc32.ChecksumIEEE(b[:size-4]))
			raw = append(raw, b...)
			events = append(events, Event{Type: kind, Raw: b})
		}
		add(EventGTIDLog, encodeGTIDBody(uuid, 1))
		if i > 0 {
			begin := "BEGIN"
			if i == 3 {
				begin = " begin "
			}
			add(EventQuery, encodeQueryBody("db", begin))
		}
		cols := []ColumnSpec{{Type: ColumnTypeLong}}
		add(EventTableMap, encodeTableMapBody(1, "db", "t", cols))
		row, e := encodeWriteRowsV2Body(1, cols, []interface{}{int64(1)})
		if e != nil {
			t.Fatal(e)
		}
		add(EventWriteRowsV2, row)
		if i != 2 {
			if i == 3 {
				add(EventQuery, encodeQueryBody("db", "COMMIT"))
			} else {
				add(EventXID, make([]byte, 8))
			}
		}
		p := filepath.Join(t.TempDir(), "binlog")
		if e := os.WriteFile(p, raw, 0600); e != nil {
			t.Fatal(e)
		}
		executed := NewGTIDSet()
		executed.Add(uuid, 1)
		emitted := 0
		e = StreamEvents(p, 0, executed, func(ev Event) error { emitted++; return nil })
		if e != nil {
			t.Fatal(e)
		}
		h := &recordingHandler{}
		a := NewApplier(executed, h)
		for _, ev := range events {
			if e := a.ApplyEvent(context.Background(), ev); e != nil {
				t.Fatal(e)
			}
		}
		res, e := RepairSegmentTail(p)
		if e != nil {
			t.Fatal(e)
		}
		wantCommitted := i != 2
		gotCommitted := res.ExecutedGTIDs.Contains(uuid, 1)
		good := emitted == 0 && len(h.ops) == 0 && gotCommitted == wantCommitted
		fmt.Println("EXPECTED: emitted=0 operations=0 committed=", wantCommitted, "ACTUAL:", emitted, len(h.ops), gotCommitted)
		return good
	}
	for i := 0; i < 4; i++ {
		if !check(i) {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Error("PROBLEM CONFIRMED")
		}
	}
	h := &recordingHandler{}
	a := NewApplier(nil, h)
	apply := func(kind uint8, body []byte) {
		raw := make([]byte, EventHeaderLen+len(body)+ChecksumLen)
		copy(raw[EventHeaderLen:], body)
		if err := a.ApplyEvent(context.Background(), Event{Type: kind, Raw: raw}); err != nil {
			t.Fatal(err)
		}
	}
	const sid = "11111111-2222-3333-4444-555555555555"
	apply(EventGTIDLog, encodeGTIDBody(sid, 1))
	apply(EventQuery, encodeQueryBody("db", "BEGIN"))
	apply(EventQuery, encodeQueryBody("db", "UPDATE t SET v=1"))
	if a.ExecutedGTIDs().Contains(sid, 1) {
		t.Fatal("premature commit")
	}
	apply(EventQuery, encodeQueryBody("db", "COMMIT"))
	if !a.ExecutedGTIDs().Contains(sid, 1) {
		t.Fatal("missing commit")
	}
	if !t.Failed() {
		fmt.Println("FIX VERIFIED")
	}
}
