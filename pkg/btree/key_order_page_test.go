package btree

import (
	"fmt"
	"reflect"
	"testing"
)

func TestKeyOrderPage(t *testing.T) {
	var o keyOrder
	var all []string
	for i := 0; i < 3000; i += 3 {
		k := fmt.Sprintf("%05d", i)
		o.insert(k)
		all = append(all, k)
	}
	rev := make([]string, len(all))
	for i := range all {
		rev[i] = all[len(all)-1-i]
	}
	// Walk the whole set in pages, both ways, from the edges.
	for _, desc := range []bool{false, true} {
		want := all
		if desc {
			want = rev
		}
		var got []string
		from := ""
		for {
			page := o.page(from, 77, desc)
			if len(page) == 0 {
				break
			}
			got = append(got, page...)
			from = page[len(page)-1]
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("desc=%v: walked %d keys, want %d", desc, len(got), len(want))
		}
	}
	// A starting key that is not in the set.
	if got := o.page("00004", 2, false); !reflect.DeepEqual(got, []string{"00006", "00009"}) {
		t.Errorf("after 00004: %v", got)
	}
	if got := o.page("00004", 2, true); !reflect.DeepEqual(got, []string{"00003", "00000"}) {
		t.Errorf("before 00004: %v", got)
	}
	if got := o.page("99999", 1, true); !reflect.DeepEqual(got, []string{"02997"}) {
		t.Errorf("before 99999: %v", got)
	}
	if got := o.page("99999", 1, false); len(got) != 0 {
		t.Errorf("after the last key: %v", got)
	}
}

func TestKeysPageNegativeLimit(t *testing.T) {
	tree := NewTransientBTree(nil)
	if err := tree.Put([]byte("a"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	for _, desc := range []bool{false, true} {
		if keys, err := tree.KeysPage("", -1, desc); err != nil || len(keys) != 0 {
			t.Fatalf("desc=%t: got %v, %v", desc, keys, err)
		}
	}
}
