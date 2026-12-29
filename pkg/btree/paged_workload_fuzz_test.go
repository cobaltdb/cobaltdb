package btree

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// workloadModel is the expected content of a tree under test.
type workloadModel map[string][]byte

func (m workloadModel) sortedKeys() []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (m workloadModel) clone() workloadModel {
	c := make(workloadModel, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// checkTreeReads compares every read path of tree with model: full and
// bounded scans, key pages both ways, key ranges, batched and single gets,
// unordered scans and the size. snap marks reads under a bound snapshot,
// where only the snapshot-aware paths are compared.
func checkTreeReads(t *testing.T, r *rand.Rand, tree *BTree, m workloadModel, snap bool, where string) {
	t.Helper()
	keys := m.sortedKeys()
	fail := func(format string, args ...any) {
		t.Helper()
		t.Fatalf("%s: %s", where, fmt.Sprintf(format, args...))
	}
	scan := func(start, end []byte) []string {
		t.Helper()
		it, err := tree.Scan(start, end)
		if err != nil {
			fail("Scan: %v", err)
		}
		defer it.Close()
		var got []string
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil {
				fail("Scan next: %v", err)
			}
			if want, ok := m[string(k)]; !ok || !bytes.Equal(v, want) {
				fail("Scan(%q, %q) returned %q (%d bytes), in model %v", start, end, short(string(k)), len(v), ok)
			}
			got = append(got, string(k))
		}
		return got
	}
	expectRange := func(start, end []byte) []string {
		lo := 0
		if start != nil {
			lo = sort.SearchStrings(keys, string(start))
		}
		hi := len(keys)
		if end != nil {
			hi = sort.Search(len(keys), func(i int) bool { return keys[i] > string(end) })
		}
		if lo >= hi {
			return nil
		}
		return keys[lo:hi]
	}
	same := func(what string, got, want []string) {
		t.Helper()
		if len(got) != len(want) {
			fail("%s: %d keys, want %d", what, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				fail("%s: key %d = %q, want %q", what, i, short(got[i]), short(want[i]))
			}
		}
	}
	// A bound: a key of the tree, a key between two, or past either end.
	bound := func() []byte {
		if len(keys) == 0 || r.Intn(5) == 0 {
			return []byte(fmt.Sprintf("%020d", r.Intn(1<<20)))
		}
		k := keys[r.Intn(len(keys))]
		switch r.Intn(3) {
		case 0:
			return []byte(k)
		case 1:
			return []byte(k + "\x00")
		default:
			return []byte(k[:len(k)-1])
		}
	}

	same("full Scan", scan(nil, nil), keys)
	for i := 0; i < 12; i++ {
		a, b := bound(), bound()
		if bytes.Compare(a, b) > 0 {
			a, b = b, a
		}
		switch i % 3 {
		case 1:
			a = nil
		case 2:
			b = nil
		}
		same(fmt.Sprintf("Scan(%q, %q)", a, b), scan(a, b), expectRange(a, b))
	}
	if len(keys) > 0 {
		v, err := tree.Get([]byte(keys[0]))
		if err != nil || !bytes.Equal(v, m[keys[0]]) {
			fail("Get(first) = %d bytes, %v", len(v), err)
		}
		v, err = tree.Get([]byte(keys[len(keys)-1]))
		if err != nil || !bytes.Equal(v, m[keys[len(keys)-1]]) {
			fail("Get(last) = %d bytes, %v", len(v), err)
		}
	}
	probe := make([]string, 0, 64)
	for i := 0; i < 64; i++ {
		probe = append(probe, string(bound()))
	}
	sort.Strings(probe)
	vals, err := tree.GetMany(probe)
	if err != nil {
		fail("GetMany: %v", err)
	}
	for i, k := range probe {
		want, ok := m[k]
		if ok != (vals[i] != nil) || ok && !bytes.Equal(vals[i], want) {
			fail("GetMany(%q) = %d bytes, want present=%v", short(k), len(vals[i]), ok)
		}
	}
	unordered := func(name string, it TreeIterator, err error) {
		t.Helper()
		if err != nil {
			fail("%s: %v", name, err)
		}
		defer it.Close()
		seen := 0
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil {
				fail("%s next: %v", name, err)
			}
			if want, ok := m[string(k)]; !ok || !bytes.Equal(v, want) {
				fail("%s returned %q, in model %v", name, short(string(k)), ok)
			}
			seen++
		}
		if seen != len(keys) {
			fail("%s returned %d entries, want %d", name, seen, len(keys))
		}
	}
	it, err := tree.ScanUnordered()
	unordered("ScanUnordered", it, err)
	it, err = tree.CopyUnordered()
	unordered("CopyUnordered", it, err)
	seen := 0
	if _, err := tree.ForEachLocked(func(k string, v []byte) bool {
		if want, ok := m[k]; !ok || !bytes.Equal(v, want) {
			fail("ForEachLocked returned %q, in model %v", short(k), ok)
		}
		seen++
		return true
	}); err != nil {
		fail("ForEachLocked: %v", err)
	}
	if seen != len(keys) {
		fail("ForEachLocked returned %d entries, want %d", seen, len(keys))
	}
	if snap {
		return
	}
	if tree.Size() != len(keys) {
		fail("Size = %d, want %d", tree.Size(), len(keys))
	}
	for i := 0; i < 8; i++ {
		from := ""
		if r.Intn(4) > 0 {
			from = string(bound())
		}
		n := 1 + r.Intn(300)
		desc := i%2 == 1
		got, err := tree.KeysPage(from, n, desc)
		if err != nil {
			fail("KeysPage: %v", err)
		}
		var want []string
		if desc {
			end := len(keys)
			if from != "" {
				end = sort.SearchStrings(keys, from)
			}
			for j := end - 1; j >= 0 && len(want) < n; j-- {
				want = append(want, keys[j])
			}
		} else {
			start := 0
			if from != "" {
				start = sort.Search(len(keys), func(j int) bool { return keys[j] > from })
			}
			for j := start; j < len(keys) && len(want) < n; j++ {
				want = append(want, keys[j])
			}
		}
		same(fmt.Sprintf("KeysPage(%q, %d, desc=%v)", short(from), n, desc), got, want)
	}
	for i := 0; i < 6; i++ {
		a, b := bound(), bound()
		if bytes.Compare(a, b) > 0 {
			a, b = b, a
		}
		limit := 1 + r.Intn(2000)
		got, ok, err := tree.KeysInRange(a, b, limit)
		if err != nil {
			fail("KeysInRange: %v", err)
		}
		want := expectRange(a, b)
		if len(want) > limit {
			if ok {
				fail("KeysInRange(%q, %q, %d) ok with %d keys in range", a, b, limit, len(want))
			}
			continue
		}
		if !ok {
			fail("KeysInRange(%q, %q, %d) not ok with %d keys in range", a, b, limit, len(want))
		}
		same(fmt.Sprintf("KeysInRange(%q, %q)", a, b), got, want)
	}
}

// TestPagedTreeTableWorkloads runs the write patterns of real tables and
// indexes against a paged tree and checks every read path after each
// phase: rows appended in key order, the oldest deleted first (a queue or
// a retention job), random deletes, rows rewritten larger (soft-delete
// tombstones) and smaller, index-like keys sharing long prefixes, batches,
// and reads under a snapshot while writes go on. The randomized model test
// uses random keys only, which never produced the empty edge leaf that
// made scans of a queue-like table read nothing; this one left a node with
// no cells before redistribute (8f26e2c3).
func TestPagedTreeTableWorkloads(t *testing.T) {
	seeds := int64(3)
	if testing.Short() {
		seeds = 1
	}
	for seed := int64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			pool := storage.NewBufferPool(64, storage.NewMemory()) // small: pages are evicted and read back
			tree := newPagedBTree(t, pool)
			m := workloadModel{}
			next, oldest := 0, 0
			rowKey := func(i int) string { return fmt.Sprintf("%020d", i) }
			small := func(i int) []byte { return []byte(fmt.Sprintf(`[%d,"row %d",3]`, i, i)) }
			big := func(i int) []byte {
				return []byte(fmt.Sprintf(`[%d,"row %d %s",3,{"deleted":true}]`, i, i, strings.Repeat("x", r.Intn(1200))))
			}
			put := func(k string, v []byte) {
				t.Helper()
				if err := tree.PutString(k, v); err != nil {
					t.Fatal(err)
				}
				m[k] = v
			}
			del := func(k string) {
				t.Helper()
				if err := tree.DeleteString(k); err != nil && err != ErrKeyNotFound {
					t.Fatal(err)
				}
				delete(m, k)
			}
			anyKey := func() (string, bool) {
				if len(m) == 0 {
					return "", false
				}
				for i := 0; i < 20; i++ {
					k := rowKey(oldest + r.Intn(next-oldest+1))
					if _, ok := m[k]; ok {
						return k, true
					}
				}
				return "", false
			}
			for phase := 0; phase < 40; phase++ {
				var snapSet *SnapshotSet
				var snapModel workloadModel
				if phase%5 == 4 {
					var err error
					if snapSet, err = BeginSnapshots([]*BTree{tree}); err != nil {
						t.Fatal(err)
					}
					snapModel = m.clone()
				}
				n := 500 + r.Intn(3000)
				switch kind := r.Intn(7); kind {
				case 0, 1: // appends, sometimes in batches; large, so that the tree
					// gets a third level with many internal nodes
					n *= 4
					if r.Intn(2) == 0 {
						for i := 0; i < n; i++ {
							put(rowKey(next), small(next))
							next++
						}
						break
					}
					keys := make([][]byte, 0, n)
					vals := make([][]byte, 0, n)
					for i := 0; i < n; i++ {
						k, v := rowKey(next), small(next)
						keys, vals = append(keys, []byte(k)), append(vals, v)
						m[k] = v
						next++
					}
					if err := tree.PutBatch(keys, vals); err != nil {
						t.Fatal(err)
					}
				case 2: // the oldest rows first, a few newer ones here and there
					for i := 0; i < n && oldest < next; i++ {
						if r.Intn(8) == 0 {
							if k, ok := anyKey(); ok {
								del(k)
							}
							continue
						}
						del(rowKey(oldest))
						oldest++
					}
				case 3: // random deletes, sometimes in a batch
					var batch [][]byte
					for i := 0; i < n/2; i++ {
						k, ok := anyKey()
						if !ok {
							break
						}
						if r.Intn(2) == 0 {
							del(k)
						} else {
							batch = append(batch, []byte(k))
							delete(m, k)
						}
					}
					if len(batch) > 0 {
						if err := tree.DeleteBatch(batch); err != nil && err != ErrKeyNotFound {
							t.Fatal(err)
						}
					}
				case 4: // rows rewritten larger (tombstones) or back to small
					for i := 0; i < n/2; i++ {
						if k, ok := anyKey(); ok {
							id := 0
							fmt.Sscan(k, &id)
							if r.Intn(3) == 0 {
								put(k, small(id))
							} else {
								put(k, big(id))
							}
						}
					}
				case 5: // index entries: shared long prefixes, value + row key
					for i := 0; i < n/3; i++ {
						p := strings.Repeat("S:customer-name-", 1+r.Intn(60))
						k := fmt.Sprintf("%s%04d\x00%08d", p, r.Intn(40), r.Intn(5000))
						if r.Intn(3) == 0 {
							del(k)
						} else {
							put(k, []byte{1})
						}
					}
				case 6: // index entries of one value removed, a range emptied
					for k := range m {
						if strings.HasPrefix(k, "S:") && r.Intn(2) == 0 {
							del(k)
						}
					}
				}
				where := fmt.Sprintf("phase %d", phase)
				if snapSet != nil {
					unbind := snapSet.Bind()
					checkTreeReads(t, r, tree, snapModel, true, where+" (snapshot)")
					unbind()
					snapSet.Release()
				}
				checkTreeReads(t, r, tree, m, false, where)
				// Nodes left with no cells under the root mean a rebalance
				// gave up (they made scans stop early before 6268e4cb).
				if e := emptyNonRootNodes(t, tree.paged); e > 0 {
					t.Fatalf("%s: %d nodes below the root have no cells (%d keys)", where, e, len(m))
				}
			}
			// Drain the rest oldest first: the tree must read empty, not
			// stop at an empty leaf with rows still behind it.
			for oldest < next {
				del(rowKey(oldest))
				oldest++
				if oldest%4096 == 0 {
					checkTreeReads(t, r, tree, m, false, "drain")
				}
			}
			for k := range m {
				del(k)
			}
			checkTreeReads(t, r, tree, m, false, "empty")
		})
	}
}
