package storage

import (
	"encoding/binary"
	"fmt"
)

// The persistent free list. Once enabled (SetFreeListPersistence), every
// consistent image a checkpoint writes (flushConsistentImage) includes the
// free page IDs, in a chain of PageTypeFreeList pages named by the meta
// page's FreeListID, so an open reads the list instead of walking every
// tree to find the unused pages. The chain only grows; its pages are not
// on the list. A crash rolls the file back (journal) to the last image,
// whose list matches its trees.
//
// Chain page body: [count u32][page IDs u32...], next page in RightPtr,
// with the page checksum trailer.

const freeListIDsPerPage = (PageSize - PageHeaderSize - PageChecksumSize - 4) / 4

// SetFreeListPersistence turns the persistent free list on or off; chain
// lists the pages of the chain read at open (ReadFreeList).
func (bp *BufferPool) SetFreeListPersistence(on bool, chain []uint32) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.persistFree = on
	bp.freeChain = append([]uint32(nil), chain...)
}

// FreeListPersistent reports whether checkpoints write the free list.
func (bp *BufferPool) FreeListPersistent() bool {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.persistFree
}

// allocateIDLocked takes a page ID from the free list or past the file's
// end. Callers hold bp.mu.
func (bp *BufferPool) allocateIDLocked() (uint32, error) {
	if n := len(bp.free); n > 0 {
		id := bp.free[n-1]
		bp.free = bp.free[:n-1]
		delete(bp.freeSet, id)
		return id, nil
	}
	if bp.nextPageID == 0 {
		return 0, ErrPageIDExhausted
	}
	id := bp.nextPageID
	bp.nextPageID++
	return id, nil
}

// installPageLocked makes data (a full page, which the pool owns from now
// on) the dirty cached content of page id. Callers hold bp.mu.
func (bp *BufferPool) installPageLocked(id uint32, data []byte) error {
	if cached, ok := bp.pages[id]; ok {
		cached.WithDataWrite(func(d []byte) { copy(d, data) })
		putPageData(data)
		cached.SetDirty(true)
		return nil
	}
	if len(bp.pages) >= bp.capacity {
		if err := bp.evict(); err != nil {
			putPageData(data)
			return err
		}
	}
	page := &CachedPage{id: id, data: data, dirty: 1}
	bp.pages[id] = page
	page.lruElem = bp.lru.PushFront(page)
	return nil
}

// persistFreeList writes the free list into its chain and the meta page.
// flushConsistentImage calls it with multi-page writes paused.
func (bp *BufferPool) persistFreeList() error {
	bp.mu.Lock()
	if !bp.persistFree || bp.closed {
		bp.mu.Unlock()
		return nil
	}
	for {
		need := (len(bp.free) + freeListIDsPerPage - 1) / freeListIDsPerPage
		if need == 0 {
			need = 1
		}
		if len(bp.freeChain) >= need {
			break
		}
		id, err := bp.allocateIDLocked()
		if err != nil {
			bp.mu.Unlock()
			return err
		}
		bp.freeChain = append(bp.freeChain, id)
	}
	ids := bp.free
	for i, pid := range bp.freeChain {
		data := getPageData()
		binary.LittleEndian.PutUint32(data[0:4], pid)
		data[4] = byte(PageTypeFreeList)
		data[pageFlagsOffset] = PageFlagChecksum
		if i+1 < len(bp.freeChain) {
			binary.LittleEndian.PutUint32(data[12:16], bp.freeChain[i+1])
		}
		n := len(ids)
		if n > freeListIDsPerPage {
			n = freeListIDsPerPage
		}
		body := data[PageHeaderSize:]
		binary.LittleEndian.PutUint32(body[0:4], uint32(n)) // #nosec G115 -- at most freeListIDsPerPage
		for j, id := range ids[:n] {
			binary.LittleEndian.PutUint32(body[4+4*j:], id)
		}
		ids = ids[n:]
		if err := bp.installPageLocked(pid, data); err != nil {
			bp.mu.Unlock()
			return err
		}
	}
	head, pages := bp.freeChain[0], bp.nextPageID
	bp.mu.Unlock()
	return updateMetaPage(bp.backend, func(m *MetaPage) {
		m.FreeListID = head
		if pages > m.PageCount {
			m.PageCount = pages
		}
	})
}

// updateMetaPage rewrites the meta page with fn's changes.
func updateMetaPage(backend Backend, fn func(*MetaPage)) error {
	data := make([]byte, PageSize)
	if _, err := ReadFullAt(backend, data, 0); err != nil {
		return fmt.Errorf("read meta page: %w", err)
	}
	var m MetaPage
	if err := m.Deserialize(data); err != nil {
		return err
	}
	fn(&m)
	m.Serialize(data)
	_, err := WriteFullAt(backend, data, 0)
	return err
}

// ReadFreeList reads the free list chain starting at head, returning the
// free page IDs and the chain's own pages.
func ReadFreeList(backend Backend, head uint32) (free, chain []uint32, err error) {
	data := make([]byte, PageSize)
	seen := map[uint32]bool{}
	for id := head; id != 0; {
		if seen[id] {
			return nil, nil, fmt.Errorf("%w: free list chain loops at page %d", ErrPageCorrupted, id)
		}
		seen[id] = true
		if _, err := ReadFullAt(backend, data, int64(id)*PageSize); err != nil {
			return nil, nil, fmt.Errorf("read free list page %d: %w", id, err)
		}
		if err := validatePageHeader(data, id); err != nil {
			return nil, nil, err
		}
		if err := verifyPageChecksum(data, id); err != nil {
			return nil, nil, err
		}
		if PageType(data[4]) != PageTypeFreeList {
			return nil, nil, fmt.Errorf("%w: page %d is not a free list page", ErrPageCorrupted, id)
		}
		body := data[PageHeaderSize:]
		n := int(binary.LittleEndian.Uint32(body[0:4]))
		if n > freeListIDsPerPage {
			return nil, nil, fmt.Errorf("%w: free list page %d holds %d IDs", ErrPageCorrupted, id, n)
		}
		for j := 0; j < n; j++ {
			free = append(free, binary.LittleEndian.Uint32(body[4+4*j:]))
		}
		chain = append(chain, id)
		id = binary.LittleEndian.Uint32(data[12:16])
	}
	return free, chain, nil
}

// SetRegistryPage records the paged-tree registry's header page in the
// meta page.
func SetRegistryPage(backend Backend, id uint32) error {
	return updateMetaPage(backend, func(m *MetaPage) {
		m.RegistryID = id
		if id >= m.PageCount {
			m.PageCount = id + 1
		}
	})
}

// PersistFreeList writes the free list into the next image with multi-page
// writes paused; for code that ends a journal epoch without
// flushConsistentImage (closing a database without a WAL).
func PersistFreeList(bp *BufferPool) error {
	defer PausePageWrites()()
	return bp.persistFreeList()
}

// SetFreeListPage records head as the meta page's free list (0: none).
func SetFreeListPage(backend Backend, head uint32) error {
	return updateMetaPage(backend, func(m *MetaPage) { m.FreeListID = head })
}
