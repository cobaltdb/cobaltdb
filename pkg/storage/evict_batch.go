package storage

import (
	"fmt"
	"slices"
	"time"
)

// Evicting a dirty page wrote it alone: during a bulk load nearly every
// page at the LRU tail is dirty, so each new page cost one pwrite (a
// spilled 1M row INSERT ... SELECT made ~1 s of them on its scratch file).
// When a backend takes several pages in one write (coalescingBackend),
// evict writes the dirty unpinned pages of the LRU tail together instead:
// sorted by ID, each run of consecutive IDs in one write. The pages stay
// cached and clean, so the next evictions take them without I/O.

// evictFlushBatch is the number of dirty tail pages one eviction writes.
const evictFlushBatch = 64

// coalescingBackend marks backends that take a write spanning several
// pages as the writes of those pages (ScratchFile, DiskBackend: its
// rollback journal covers byte ranges). Encrypting or compressing
// backends work page by page and do not implement it.
type coalescingBackend interface {
	coalescesPageWrites()
}

func (s *ScratchFile) coalescesPageWrites() {}

func (d *DiskBackend) coalescesPageWrites() {}

// flushEvictionBatch writes up to evictFlushBatch dirty unpinned pages of
// the LRU tail, victim among them. Called with bp.mu held.
func (bp *BufferPool) flushEvictionBatch(victim *CachedPage) error {
	if _, ok := bp.backend.(coalescingBackend); !ok {
		return bp.flushPage(victim)
	}
	batch := make([]*CachedPage, 0, evictFlushBatch)
	batch = append(batch, victim)
	for elem := victim.lruElem.Prev(); elem != nil && len(batch) < evictFlushBatch; elem = elem.Prev() {
		page := elem.Value.(*CachedPage)
		if !page.IsPinned() && page.IsDirty() {
			batch = append(batch, page)
		}
	}
	if len(batch) == 1 {
		return bp.flushPage(victim)
	}
	slices.SortFunc(batch, func(a, b *CachedPage) int {
		switch {
		case a.id < b.id:
			return -1
		case a.id > b.id:
			return 1
		}
		return 0
	})
	for start := 0; start < len(batch); {
		end := start + 1
		for end < len(batch) && batch[end].id == batch[end-1].id+1 {
			end++
		}
		if err := bp.flushRun(batch[start:end]); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// flushRun writes pages of consecutive IDs in one write, as flushPage
// writes one: each page's dirty bit is cleared before its snapshot and
// restored if the write fails. A page found clean splits the run.
func (bp *BufferPool) flushRun(run []*CachedPage) error {
	for _, p := range run {
		p.flushMu.Lock()
	}
	defer func() {
		for _, p := range run {
			p.flushMu.Unlock()
		}
	}()
	buf := bp.evictBuf[:0]
	var first uint32
	var taken []*CachedPage
	write := func() error {
		if len(taken) == 0 {
			return nil
		}
		start := time.Now()
		_, err := WriteFullAt(bp.backend, buf, int64(first)*int64(PageSize))
		if err != nil {
			for _, p := range taken {
				p.SetDirty(true) // retry on the next flush cycle
			}
			return fmt.Errorf("failed to write pages %d-%d: %w", first, first+uint32(len(taken))-1, err) // #nosec G115 -- at most evictFlushBatch pages
		}
		bp.stats.recordWrite(time.Since(start))
		buf, taken = buf[:0], taken[:0]
		return nil
	}
	for _, p := range run {
		if !p.IsDirty() {
			if err := write(); err != nil {
				return err
			}
			continue
		}
		if len(taken) == 0 {
			first = p.id
		}
		p.SetDirty(false)
		off := len(buf)
		buf = append(buf, make([]byte, PageSize)...)
		p.mu.RLock()
		copy(buf[off:], p.data)
		p.mu.RUnlock()
		sealPageChecksum(buf[off : off+PageSize])
		taken = append(taken, p)
	}
	err := write()
	bp.evictBuf = buf[:0]
	return err
}
