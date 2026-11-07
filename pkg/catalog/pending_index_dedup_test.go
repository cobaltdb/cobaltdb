package catalog

import "testing"

// A row updated again in a transaction re-emits its index entry. The
// pending index overlay listed the row once per write, so a point lookup's
// candidates grew with the number of updates: a loop of UPDATEs in one
// transaction went quadratic deduplicating them (9.9 s instead of 1.8 s
// for 800 UPDATEs over 8,000 rows). Each (index key, row) pair is listed
// once.
func TestPendingIndexOverlayListsEachRowOnce(t *testing.T) {
	ts := &catalogTxnState{}
	for i := 0; i < 50; i++ {
		ts.pendingWrites = append(ts.pendingWrites, PendingWrite{
			TreeName: "t",
			Key:      "r1",
			IndexUpdates: []PendingIndexUpdate{
				{IndexName: "t_g", Key: "I:3\x00r1", IsDelete: true},
				{IndexName: "t_g", Key: "I:3\x00r1", Value: []byte("r1")},
			},
		})
	}
	ts.pendingWrites = append(ts.pendingWrites, PendingWrite{
		TreeName:     "t",
		Key:          "r2",
		IndexUpdates: []PendingIndexUpdate{{IndexName: "t_g", Key: "I:3\x00r2", Value: []byte("r2")}},
	})
	got := ts.pendingIndexRows("t_g", "I:3")
	if len(got) != 2 || got[0] != "r1" || got[1] != "r2" {
		t.Fatalf("pendingIndexRows = %v, want [r1 r2]", got)
	}
	if st := ts.pendingIndexKeyState("t_g", "I:3\x00r1"); st != 1 {
		t.Fatalf("key state = %d, want 1 (put last)", st)
	}
}
