package storage

import (
	"encoding/binary"
	"testing"
)

// coalescingCounter counts writes and takes multi-page writes.
type coalescingCounter struct {
	*MemoryBackend
	writes int
}

func (c *coalescingCounter) WriteAt(buf []byte, offset int64) (int, error) {
	c.writes++
	return c.MemoryBackend.WriteAt(buf, offset)
}

func (c *coalescingCounter) coalescesPageWrites() {}

// Evicting dirty pages from a backend that coalesces writes writes the
// LRU tail's dirty pages together, consecutive IDs in one write, and every
// page reads back as written, pinned pages and pages dirtied again included.
func TestEvictionWritesDirtyPagesInBatches(t *testing.T) {
	backend := &coalescingCounter{MemoryBackend: NewMemory()}
	bp, err := NewBufferPoolWithError(16, backend)
	if err != nil {
		t.Fatal(err)
	}
	const n = 600
	stamp := func(p *CachedPage, v uint64) {
		p.WithDataWrite(func(d []byte) { binary.LittleEndian.PutUint64(d[100:], v) })
		p.SetDirty(true)
	}
	var pinned []*CachedPage
	for i := 0; i < n; i++ {
		p, err := bp.NewPage(PageTypeLeaf)
		if err != nil {
			t.Fatal(err)
		}
		stamp(p, uint64(p.ID())*10)
		if i%7 == 3 && len(pinned) < 4 {
			pinned = append(pinned, p) // held: evictions skip it
			continue
		}
		bp.Unpin(p)
	}
	// Dirty some evicted pages again (read back, changed).
	for id := uint32(5); id < n; id += 50 {
		p, err := bp.GetPage(id)
		if err != nil {
			t.Fatal(err)
		}
		stamp(p, uint64(id)*10+1)
		bp.Unpin(p)
	}
	for _, p := range pinned {
		bp.Unpin(p)
	}
	if backend.writes == 0 || backend.writes > n/8 {
		t.Fatalf("%d writes for %d evicted pages, want batches", backend.writes, n)
	}
	for id := uint32(0); id < n; id++ {
		p, err := bp.GetPage(id)
		if err != nil {
			t.Fatalf("page %d: %v", id, err)
		}
		got := binary.LittleEndian.Uint64(p.Data()[100:])
		want := uint64(id) * 10
		if id >= 5 && (id-5)%50 == 0 {
			want++
		}
		if got != want {
			t.Fatalf("page %d holds %d, want %d", id, got, want)
		}
		bp.Unpin(p)
	}
}
