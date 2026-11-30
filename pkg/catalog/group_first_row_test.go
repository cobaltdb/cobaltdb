package catalog

import (
	"fmt"
	"testing"
)

// A streamed group holds only the first-row columns something reads, not
// a row as wide as the table, and firstRow puts them back in place.
func TestGroupFirstRowHoldsKeptColumns(t *testing.T) {
	g := newGroupFolder(&Catalog{}, nil, nil, []bool{false, true, false, true, false}, nil)
	st := g.newState([]interface{}{int64(1), "abc", int64(3), int64(4), "x"}, "\x02\x03abc")
	if len(st.first) != 2 {
		t.Fatalf("first row holds %d values, want the 2 kept", len(st.first))
	}
	if got := fmt.Sprint(g.firstRow(st)); got != "[<nil> abc <nil> 4 <nil>]" {
		t.Fatalf("firstRow = %s", got)
	}
	all := newGroupFolder(&Catalog{}, nil, nil, nil, nil)
	st = all.newState([]interface{}{int64(1), "abc"}, "")
	if got := fmt.Sprint(all.firstRow(st)); got != "[1 abc]" {
		t.Fatalf("firstRow without keep = %s", got)
	}
}
