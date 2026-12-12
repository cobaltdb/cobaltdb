package catalog

import (
	"fmt"
	"path/filepath"
	"testing"
)

// TestKeyDedupeFindsEveryKey checks keyDedupe's slot table against a map:
// keys added with repeats, keys sharing all their hash bits (every one a
// slot tag match, told apart by the log) and keys only some of whose
// hash bits match, with the log in memory and in a scratch file.
func TestKeyDedupeFindsEveryKey(t *testing.T) {
	for _, budget := range []int64{32 << 20, 1} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			defer SetUnionSpillBytes(budget)()
			c := newTestCatalog(t)
			c.SetScratchPrefix(filepath.Join(t.TempDir(), "kd"))
			spills := UnionSpillCount()

			d := newKeyDedupe(c, nil)
			defer d.close()
			d.key = func(row []interface{}) string { return row[0].(string) }
			want := map[string]int{}
			for i := 0; i < 50000; i++ {
				k := fmt.Sprintf("key-%d", (i*7919)%30000)
				fresh, err := d.add([]interface{}{k})
				if err != nil {
					t.Fatal(err)
				}
				_, seen := want[k]
				if fresh == seen {
					t.Fatalf("add(%s) fresh %v after %d keys", k, fresh, len(want))
				}
				if fresh {
					want[k] = len(want)
				}
			}
			for k, i := range want {
				kk, h := d.rowKey([]interface{}{k})
				if got, err := d.find(kk, h); err != nil || got != i {
					t.Fatalf("find(%s) = %d, %v; want %d", k, got, err, i)
				}
			}
			if i, err := d.find("absent", 7); err != nil || i != -1 {
				t.Fatalf("find(absent) = %d, %v", i, err)
			}

			// Hashes chosen by hand: one shared by 300 keys, and 300
			// keys sharing the slot position but not the tag.
			e := newKeyDedupe(c, nil)
			defer e.close()
			same := uint64(0x9e3779b9) << 32
			for i := 0; i < 300; i++ {
				for _, k := range []struct {
					s string
					h uint64
				}{{fmt.Sprintf("same-%d", i), same | uint64(i)}, {fmt.Sprintf("near-%d", i), uint64(i+1)<<44 | 5<<32}} {
					if j, err := e.find(k.s, k.h); err != nil || j != -1 {
						t.Fatalf("find(%s) before insert = %d, %v", k.s, j, err)
					}
					if _, err := e.insert(k.s, k.h); err != nil {
						t.Fatal(err)
					}
				}
			}
			for i := 0; i < 300; i++ {
				if j, err := e.find(fmt.Sprintf("same-%d", i), same|uint64(i)); err != nil || j != 2*i {
					t.Fatalf("find(same-%d) = %d, %v; want %d", i, j, err, 2*i)
				}
				if j, err := e.find(fmt.Sprintf("near-%d", i), uint64(i+1)<<44|5<<32); err != nil || j != 2*i+1 {
					t.Fatalf("find(near-%d) = %d, %v; want %d", i, j, err, 2*i+1)
				}
			}
			if j, err := e.find("same-x", same); err != nil || j != -1 {
				t.Fatalf("find(same-x) = %d, %v", j, err)
			}
			// A miss of one key, then an insert of another: the insert
			// must not take the slot where the miss stopped.
			if j, err := e.find("other-a", 1<<32); err != nil || j != -1 {
				t.Fatalf("find(other-a) = %d, %v", j, err)
			}
			if _, err := e.insert("other-b", 900<<32); err != nil {
				t.Fatal(err)
			}
			if j, err := e.find("other-b", 900<<32); err != nil || j != 600 {
				t.Fatalf("find(other-b) = %d, %v; want 600", j, err)
			}

			n := UnionSpillCount() - spills
			if budget == 1 && n == 0 {
				t.Errorf("no scratch file with a 1 byte budget")
			}
			if budget > 1 && n != 0 {
				t.Errorf("%d scratch files under the default budget", n)
			}
		})
	}
}
