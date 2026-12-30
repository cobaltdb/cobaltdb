package replication

import "testing"

func TestRowsPayloadRegression(t *testing.T) {
	frame := func() []byte {
		return encodeRowsChunk([]RowOp{{Tree: "t", Key: "1", Value: []byte("x")}}, map[string]int64{"t": 1}, 0)
	}
	if _, err := DecodeRowsPayload(frame()); err != nil {
		t.Fatal(err)
	}
	flags, kind, early, dup := frame(), frame(), frame(), frame()
	flags[5], kind[7], early[5] = 4, 4, rowsFlagMore
	dup[len(dup)-4] = 2
	dup = append(dup, 1, 't', 4)
	for name, b := range map[string][]byte{"flags": flags, "kind": kind, "early counters": early, "duplicate counter": dup, "trailing": append(frame(), 0)} {
		if p, err := DecodeRowsPayload(b); p != nil || err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
