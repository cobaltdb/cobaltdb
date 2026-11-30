package btree

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// pagedModelCheck compares a paged tree with a map holding what it should.
func pagedModelCheck(t *testing.T, tr *pagedTree, model map[string][]byte) {
	t.Helper()
	if err := tr.Check(); err != nil {
		t.Fatalf("structure check: %v", err)
	}
	if tr.Len() != len(model) {
		t.Fatalf("Len = %d, want %d", tr.Len(), len(model))
	}
	keys := make([]string, 0, len(model))
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	pairs, err := tr.Pairs(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != len(keys) {
		t.Fatalf("Pairs returned %d entries, want %d", len(pairs), len(keys))
	}
	for i, p := range pairs {
		if p.key != keys[i] || !bytes.Equal(p.value, model[keys[i]]) {
			t.Fatalf("entry %d = %q (%d bytes), want %q (%d bytes)", i, short(p.key), len(p.value), short(keys[i]), len(model[keys[i]]))
		}
	}
	for _, k := range keys {
		v, err := tr.Get([]byte(k))
		if err != nil || !bytes.Equal(v, model[k]) {
			t.Fatalf("Get(%q) = %d bytes, %v", short(k), len(v), err)
		}
	}
	if len(keys) > 0 {
		got, err := tr.KeysPage("", len(keys)+5, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(keys) {
			t.Fatalf("KeysPage desc returned %d keys, want %d", len(got), len(keys))
		}
		for i := range got {
			if got[i] != keys[len(keys)-1-i] {
				t.Fatalf("KeysPage desc %d = %q, want %q", i, short(got[i]), short(keys[len(keys)-1-i]))
			}
		}
	}
}

func short(s string) string {
	if len(s) > 24 {
		return fmt.Sprintf("%s...(%d)", s[:24], len(s))
	}
	return s
}

func randomKey(r *rand.Rand) string {
	switch r.Intn(10) {
	case 0: // long keys spill to overflow pages
		return fmt.Sprintf("long%06d", r.Intn(400)) + string(bytes.Repeat([]byte{byte('a' + r.Intn(3))}, 900+r.Intn(1500)))
	case 1, 2: // shared prefixes, like index keys
		return fmt.Sprintf("S:customer-%04d\x00%08d", r.Intn(50), r.Intn(3000))
	default:
		return fmt.Sprintf("%08d", r.Intn(20000))
	}
}

func randomValue(r *rand.Rand) []byte {
	n := 1 + r.Intn(200)
	if r.Intn(20) == 0 {
		n = 1000 + r.Intn(20000) // overflow values
	}
	v := make([]byte, n)
	r.Read(v)
	return v
}

func TestPagedTreeRandomizedAgainstModel(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(48, backend) // small: pages are evicted and read back
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	model := map[string][]byte{}
	r := rand.New(rand.NewSource(7))
	for step := 0; step < 30000; step++ {
		k := randomKey(r)
		switch op := r.Intn(10); {
		case op < 6:
			v := randomValue(r)
			if err := tr.Put([]byte(k), v, nil); err != nil {
				t.Fatalf("step %d put: %v", step, err)
			}
			model[k] = v
		case op < 9:
			existed, err := tr.Delete([]byte(k), nil)
			if err != nil {
				t.Fatalf("step %d delete: %v", step, err)
			}
			if _, want := model[k]; existed != want {
				t.Fatalf("step %d delete existed = %v, want %v", step, existed, want)
			}
			delete(model, k)
		default:
			v, err := tr.Get([]byte(k))
			want, ok := model[k]
			if ok != (err == nil) || ok && !bytes.Equal(v, want) {
				t.Fatalf("step %d get(%q) = %d bytes, %v; want present=%v", step, short(k), len(v), err, ok)
			}
		}
		if step%5000 == 4999 {
			pagedModelCheck(t, tr, model)
		}
	}
	pagedModelCheck(t, tr, model)

	// Everything through the file: flush, then read with a new pool.
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	pool2 := storage.NewBufferPool(32, backend)
	tr2, err := openPagedTree(pool2, tr.header)
	if err != nil {
		t.Fatal(err)
	}
	pagedModelCheck(t, tr2, model)

	// Delete everything: the tree shrinks back to one empty leaf and
	// frees its pages.
	for k := range model {
		if _, err := tr2.Delete([]byte(k), nil); err != nil {
			t.Fatal(err)
		}
		delete(model, k)
	}
	pagedModelCheck(t, tr2, model)
	if tr2.height != 1 || tr2.pages.Load() != 1 {
		t.Fatalf("empty tree: height %d, %d pages", tr2.height, tr2.pages.Load())
	}
}

func TestPagedTreeSequentialAndRanges(t *testing.T) {
	pool := storage.NewBufferPool(64, storage.NewMemory())
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	const n = 50000
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("%010d", i)
		if err := tr.Put([]byte(k), []byte("value-"+k), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Check(); err != nil {
		t.Fatal(err)
	}
	if tr.height < 3 {
		t.Fatalf("height %d for %d keys", tr.height, n)
	}
	keys, ok, err := tr.KeysInRange([]byte("0000001000"), []byte("0000001009"), 100)
	if err != nil || !ok || len(keys) != 10 || keys[0] != "0000001000" || keys[9] != "0000001009" {
		t.Fatalf("KeysInRange = %v, %v, %v", keys, ok, err)
	}
	if _, ok, _ := tr.KeysInRange(nil, nil, 10); ok {
		t.Fatal("KeysInRange over the limit reported ok")
	}
	page, err := tr.KeysPage("0000040000", 3, false)
	if err != nil || fmt.Sprint(page) != "[0000040001 0000040002 0000040003]" {
		t.Fatalf("KeysPage asc = %v, %v", page, err)
	}
	page, err = tr.KeysPage("0000040000", 3, true)
	if err != nil || fmt.Sprint(page) != "[0000039999 0000039998 0000039997]" {
		t.Fatalf("KeysPage desc = %v, %v", page, err)
	}
	pairs, err := tr.Pairs([]byte("0000049998"), nil)
	if err != nil || len(pairs) != 2 {
		t.Fatalf("Pairs tail = %d, %v", len(pairs), err)
	}
	// Delete every other key, then the rest, checking merges keep order.
	for i := 0; i < n; i += 2 {
		if _, err := tr.Delete([]byte(fmt.Sprintf("%010d", i)), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Check(); err != nil {
		t.Fatal(err)
	}
	if tr.Len() != n/2 {
		t.Fatalf("Len = %d", tr.Len())
	}
	for i := 1; i < n; i += 2 {
		if _, err := tr.Delete([]byte(fmt.Sprintf("%010d", i)), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Check(); err != nil {
		t.Fatal(err)
	}
	if tr.Len() != 0 || tr.height != 1 || tr.pages.Load() != 1 {
		t.Fatalf("after deleting all: len %d height %d pages %d", tr.Len(), tr.height, tr.pages.Load())
	}
}

func TestPagedTreeOldValues(t *testing.T) {
	pool := storage.NewBufferPool(16, storage.NewMemory())
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	rec := &testRecorder{}
	_ = tr.Put([]byte("a"), []byte("1"), rec)
	_ = tr.Put([]byte("a"), []byte("2"), rec)
	_, _ = tr.Delete([]byte("a"), rec)
	_, _ = tr.Delete([]byte("a"), rec)
	if got := fmt.Sprint(rec.seen); got != "[a=/false a=1/true a=2/true]" {
		t.Fatalf("old values = %s", got)
	}
}

func TestPagedTreeSeedsTinyPool(t *testing.T) {
	for _, seed := range []int64{1, 2, 3, 99} {
		pool := storage.NewBufferPool(16, storage.NewMemory())
		tr, err := newPagedTree(pool)
		if err != nil {
			t.Fatal(err)
		}
		model := map[string][]byte{}
		r := rand.New(rand.NewSource(seed))
		for step := 0; step < 8000; step++ {
			k := randomKey(r)
			if r.Intn(3) > 0 {
				v := randomValue(r)
				if err := tr.Put([]byte(k), v, nil); err != nil {
					t.Fatalf("seed %d step %d: %v", seed, step, err)
				}
				model[k] = v
			} else {
				if _, err := tr.Delete([]byte(k), nil); err != nil {
					t.Fatalf("seed %d step %d: %v", seed, step, err)
				}
				delete(model, k)
			}
		}
		pagedModelCheck(t, tr, model)
	}
}

func BenchmarkPagedTreePut(b *testing.B) {
	pool := storage.NewBufferPool(1<<16, storage.NewMemory())
	tr, _ := newPagedTree(pool)
	v := bytes.Repeat([]byte("v"), 120)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tr.Put([]byte(fmt.Sprintf("%012d", i)), v, nil)
	}
}

func BenchmarkPagedTreeGet(b *testing.B) {
	pool := storage.NewBufferPool(1<<16, storage.NewMemory())
	tr, _ := newPagedTree(pool)
	v := bytes.Repeat([]byte("v"), 120)
	const n = 200000
	for i := 0; i < n; i++ {
		_ = tr.Put([]byte(fmt.Sprintf("%012d", i)), v, nil)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = tr.Get([]byte(fmt.Sprintf("%012d", i%n)))
	}
}

type testRecorder struct{ seen []string }

func (r *testRecorder) want() bool { return true }
func (r *testRecorder) record(k, old []byte, present bool) {
	r.seen = append(r.seen, fmt.Sprintf("%s=%s/%v", k, old, present))
}

// Keys inserted in order fill their leaves: the rightmost leaf splits off
// only the new entry.
func TestPagedTreeSequentialFill(t *testing.T) {
	pool := storage.NewBufferPool(256, storage.NewMemory())
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	v := bytes.Repeat([]byte("v"), 100)
	const n = 20000
	for i := 0; i < n; i++ {
		if err := tr.Put([]byte(fmt.Sprintf("%010d", i)), v, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Check(); err != nil {
		t.Fatal(err)
	}
	perEntry := 2 + 3 + 10 + 100 // slot, flags and lengths, key, value
	minimal := n * perEntry / pnUsable
	if pages := int(tr.pages.Load()); pages > minimal*11/10+5 {
		t.Fatalf("%d pages for %d sequential entries (%d when full)", pages, n, minimal)
	}
}

// PutBatch writes a run of keys through a leaf cursor (putCursor), reusing
// the leaf the previous key went to while the next one is within its
// bound. Sorted, unsorted, duplicate and overlapping batches, large values
// that split leaves and overflow, and deletes between batches must leave
// the tree its model.
func TestPagedTreePutBatchCursorAgainstModel(t *testing.T) {
	pool := storage.NewBufferPool(48, storage.NewMemory())
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	model := map[string][]byte{}
	r := rand.New(rand.NewSource(11))
	for round := 0; round < 400; round++ {
		n := 1 + r.Intn(300)
		keys := make([][]byte, 0, n)
		vals := make([][]byte, 0, n)
		base := r.Intn(20000)
		for i := 0; i < n; i++ {
			var k string
			switch round % 4 {
			case 0: // ascending run
				k = fmt.Sprintf("k%08d", base+i*(1+r.Intn(3)))
			case 1: // random
				k = randomKey(r)
			case 2: // ascending with repeats
				k = fmt.Sprintf("k%08d", base+i/2)
			default: // descending
				k = fmt.Sprintf("k%08d", base+n-i)
			}
			v := randomValue(r)
			if r.Intn(50) == 0 {
				v = bytes.Repeat([]byte{byte(i)}, 6000) // overflow
			}
			keys = append(keys, []byte(k))
			vals = append(vals, v)
		}
		if err := tr.PutBatch(keys, vals, nil); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		for i := range keys {
			model[string(keys[i])] = vals[i]
		}
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("k%08d", r.Intn(20000))
			if _, err := tr.Delete([]byte(k), nil); err != nil {
				t.Fatal(err)
			}
			delete(model, k)
		}
		if round%100 == 99 {
			pagedModelCheck(t, tr, model)
		}
	}
	pagedModelCheck(t, tr, model)
}

// getMany reads keys through a leaf cursor: sorted, unsorted, repeated and
// absent keys, overflow values and leaves of many shapes must read as Get
// reads them.
func TestPagedTreeGetManyAgainstModel(t *testing.T) {
	pool := storage.NewBufferPool(48, storage.NewMemory())
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	model := map[string][]byte{}
	r := rand.New(rand.NewSource(13))
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("k%08d", r.Intn(60000))
		v := randomValue(r)
		if r.Intn(80) == 0 {
			v = bytes.Repeat([]byte{byte(i)}, 7000)
		}
		if err := tr.Put([]byte(k), v, nil); err != nil {
			t.Fatal(err)
		}
		model[k] = v
	}
	for round := 0; round < 200; round++ {
		n := 1 + r.Intn(400)
		keys := make([][]byte, n)
		base := r.Intn(60000)
		for i := range keys {
			switch round % 3 {
			case 0:
				keys[i] = []byte(fmt.Sprintf("k%08d", base+i))
			case 1:
				keys[i] = []byte(fmt.Sprintf("k%08d", r.Intn(60000)))
			default:
				keys[i] = []byte(fmt.Sprintf("k%08d", base+i/3))
			}
		}
		vals, err := tr.getMany(keys)
		if err != nil {
			t.Fatal(err)
		}
		for i, k := range keys {
			want, ok := model[string(k)]
			if ok != (vals[i] != nil) || ok && !bytes.Equal(vals[i], want) {
				t.Fatalf("round %d key %s: got %d bytes (present %v), want present %v", round, k, len(vals[i]), vals[i] != nil, ok)
			}
		}
	}
}
