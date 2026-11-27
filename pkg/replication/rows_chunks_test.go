package replication

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"
)

// A transaction past maxRowsPayloadBytes is split into chunks flagged so a
// slave can apply them together: More on all but the last, Continued on all
// but the first.
func TestRowsPayloadChunkFlags(t *testing.T) {
	big := bytes.Repeat([]byte("x"), 3<<20)
	ops := []RowOp{{Tree: "t", Key: "1", Value: big}, {Tree: "t", Key: "2", Value: big}, {Tree: "t", Key: "3", Value: big}, {Tree: "t", Key: "4", Value: big}, {Tree: "t", Key: "5", Value: big}}
	payloads, err := EncodeRowsPayloads(ops, map[string]int64{"t": 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(payloads) < 3 {
		t.Fatalf("%d chunks, want at least 3", len(payloads))
	}
	keys := 0
	for i, data := range payloads {
		p, err := DecodeRowsPayload(data)
		if err != nil {
			t.Fatal(err)
		}
		last := i == len(payloads)-1
		if p.More == last || p.Continued != (i > 0) {
			t.Errorf("chunk %d: More %v Continued %v", i, p.More, p.Continued)
		}
		if (p.AutoInc != nil) != last {
			t.Errorf("chunk %d: counters %v", i, p.AutoInc)
		}
		keys += len(p.Ops)
	}
	if keys != len(ops) {
		t.Errorf("%d ops decoded, want %d", keys, len(ops))
	}
	one, err := EncodeRowsPayloads(ops[:1], nil)
	if err != nil || len(one) != 1 {
		t.Fatalf("%d chunks, %v", len(one), err)
	}
	if p, _ := DecodeRowsPayload(one[0]); p.More || p.Continued {
		t.Errorf("single chunk flagged: %+v", p)
	}
}

// An entry the applier holds (ErrApplyDeferred) is not recorded applied:
// the position stays before it until the entry completing it is applied.
func TestDeferredEntryKeepsPosition(t *testing.T) {
	cfg := &Config{Role: RoleSlave, StateFile: filepath.Join(t.TempDir(), "state.json")}
	m := NewManager(cfg)
	m.OnApply = func(e *WALEntry) error {
		if e.LSN < 3 {
			return ErrApplyDeferred
		}
		return nil
	}
	frame := func(lsns ...uint64) []byte {
		var entries []*WALEntry
		for _, lsn := range lsns {
			data := []byte{byte(lsn)}
			entries = append(entries, &WALEntry{LSN: lsn, Timestamp: time.Unix(0, 1), Data: data, Checksum: calculateCRC32(data)})
		}
		out, err := encodeWALEntries(entries)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	if err := m.applyWALDataBytes(frame(1, 2)); err != nil {
		t.Fatal(err)
	}
	if got := m.LastAppliedLSN(); got != 0 {
		t.Fatalf("position %d after held entries, want 0", got)
	}
	if err := m.applyWALDataBytes(frame(3)); err != nil {
		t.Fatal(err)
	}
	if got := m.LastAppliedLSN(); got != 3 {
		t.Fatalf("position %d, want 3", got)
	}
	reopened := NewManager(cfg)
	if err := reopened.loadReplicationState(); err != nil {
		t.Fatal(err)
	}
	if got := reopened.LastAppliedLSN(); got != 3 {
		t.Fatalf("persisted position %d, want 3", got)
	}
}
