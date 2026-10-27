package storage

import "testing"

func TestBufferPoolReusesFreedPages(t *testing.T) {
	bp, err := NewBufferPoolWithError(16, NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	var ids []uint32
	for i := 0; i < 4; i++ {
		p, err := bp.NewPage(PageTypeLeaf)
		if err != nil {
			t.Fatal(err)
		}
		p.WithDataWrite(func(d []byte) { d[PageHeaderSize] = 'x' })
		ids = append(ids, p.ID())
		bp.Unpin(p)
	}
	next := bp.AllocatedPageCount()

	if err := bp.FreePage(ids[1]); err != nil {
		t.Fatalf("FreePage: %v", err)
	}
	if err := bp.FreePage(ids[1]); err != nil {
		t.Fatalf("double FreePage: %v", err)
	}
	if bp.FreePageCount() != 1 {
		t.Fatalf("free pages = %d, want 1", bp.FreePageCount())
	}
	p, err := bp.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatal(err)
	}
	if p.ID() != ids[1] || bp.AllocatedPageCount() != next {
		t.Fatalf("NewPage = %d (allocated %d); want reuse of %d without growing past %d", p.ID(), bp.AllocatedPageCount(), ids[1], next)
	}
	if p.Data()[PageHeaderSize] != 0 {
		t.Fatal("a reused page kept its previous contents")
	}

	// A pinned page is still in use and cannot be freed.
	if err := bp.FreePage(p.ID()); err == nil {
		t.Fatal("FreePage accepted a pinned page")
	}
	bp.Unpin(p)

	if err := bp.FreePage(0); err == nil {
		t.Fatal("FreePage accepted the meta page")
	}
	if err := bp.SetFreePages([]uint32{ids[2], ids[3], ids[3]}); err != nil {
		t.Fatalf("SetFreePages: %v", err)
	}
	if bp.FreePageCount() != 2 {
		t.Fatalf("free pages = %d, want 2", bp.FreePageCount())
	}
	if err := bp.SetFreePages([]uint32{next + 5}); err == nil {
		t.Fatal("SetFreePages accepted a page past the end of the file")
	}
}
