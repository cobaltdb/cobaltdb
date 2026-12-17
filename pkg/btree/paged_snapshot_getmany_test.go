package btree

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// GetMany of a goroutine bound to a snapshot reads the tree as of the
// snapshot, as GetString does: keys changed, deleted or added since come
// from the history, the others through one leaf cursor.
func TestPagedSnapshotGetManyMatchesGet(t *testing.T) {
	pool := storage.NewBufferPool(256, storage.NewMemory())
	tr := newPagedBTree(t, pool)
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	const n = 4000
	for i := 0; i < n; i += 2 {
		if err := tr.PutString(key(i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	set, err := BeginSnapshots([]*BTree{tr})
	if err != nil {
		t.Fatal(err)
	}
	defer set.Release()
	rng := rand.New(rand.NewSource(11))
	done := make(chan struct{})
	go func() { // the bound goroutine must not be the writer
		defer close(done)
		for j := 0; j < 1500; j++ {
			i := rng.Intn(n + 100)
			switch rng.Intn(3) {
			case 0:
				_ = tr.PutString(key(i), []byte("new"))
			case 1:
				_ = tr.Delete([]byte(key(i)))
			default:
				_ = tr.PutString(key(i), []byte("newer"))
			}
		}
	}()
	<-done
	unbind := set.Bind()
	defer unbind()
	var keys []string
	for i := 0; i < n+100; i++ {
		keys = append(keys, key(i))
	}
	rng.Shuffle(len(keys), func(a, b int) { keys[a], keys[b] = keys[b], keys[a] })
	got, err := tr.GetMany(keys)
	if err != nil {
		t.Fatal(err)
	}
	for i, k := range keys {
		want, err := tr.GetString(k)
		if err != nil {
			want = nil
		}
		if string(got[i]) != string(want) || (got[i] == nil) != (want == nil) {
			t.Fatalf("GetMany(%q) = %q, GetString %q", k, got[i], want)
		}
		// The snapshot holds the even keys as first written.
		var i2 int
		fmt.Sscanf(k, "k%d", &i2)
		if i2 < n && i2%2 == 0 && string(got[i]) != fmt.Sprintf("v%d", i2) {
			t.Fatalf("snapshot read %q for %s", got[i], k)
		}
		if (i2 >= n || i2%2 == 1) && got[i] != nil {
			t.Fatalf("snapshot read %q for %s, absent at its start", got[i], k)
		}
	}
	if _, err := tr.GetMany([]string{""}); err != ErrInvalidKey {
		t.Fatalf("empty key: %v", err)
	}
}
