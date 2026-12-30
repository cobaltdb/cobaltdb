package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
)

const (
	// PageSize is the default page size (4KB)
	PageSize = 4096
	// MaxPageSize is the maximum allowed page size (64KB)
	MaxPageSize = 65536
)

var (
	ErrInvalidPageID   = errors.New("invalid page ID")
	ErrInvalidPageType = errors.New("invalid page type")
	ErrPageCorrupted   = errors.New("page is corrupted")
)

// pageDataPool recycles PageSize byte slices to reduce GC pressure
var pageDataPool = sync.Pool{
	New: func() interface{} {
		b := make([]byte, PageSize)
		return &b
	},
}

// getPageData retrieves a page-sized buffer from the pool
func getPageData() []byte {
	bp := pageDataPool.Get().(*[]byte)
	b := *bp
	// Zero the buffer before reuse
	clear(b)
	return b
}

// getPageDataNoZero retrieves a page-sized buffer from the pool without
// zeroing it. Only use when the caller immediately overwrites the entire
// buffer (e.g. ReadFullAt of a full page) before any byte is read.
func getPageDataNoZero() []byte {
	bp := pageDataPool.Get().(*[]byte)
	return *bp
}

// putPageData returns a page-sized buffer to the pool
func putPageData(b []byte) {
	if cap(b) >= PageSize {
		b = b[:PageSize]
		pageDataPool.Put(&b)
	}
}

// PageType represents the type of a page
type PageType uint8

const (
	// PageTypeMeta is the database metadata page (page 0)
	PageTypeMeta PageType = 0x01
	// PageTypeInternal is a B+Tree internal node
	PageTypeInternal PageType = 0x02
	// PageTypeLeaf is a B+Tree leaf node
	PageTypeLeaf PageType = 0x03
	// PageTypeOverflow is for large values that don't fit in a page
	PageTypeOverflow PageType = 0x04
	// PageTypeFreeList tracks free pages
	PageTypeFreeList PageType = 0x05
)

// PageHeader is the header stored at the beginning of each page (16 bytes)
type PageHeader struct {
	PageID    uint32   // 4 bytes - page number
	PageType  PageType // 1 byte - type flag
	Flags     uint8    // 1 byte - dirty, pinned, etc.
	CellCount uint16   // 2 bytes - number of cells in page
	FreeStart uint16   // 2 bytes - offset to free space start
	FreeEnd   uint16   // 2 bytes - offset to free space end
	RightPtr  uint32   // 4 bytes - right sibling / overflow pointer
}

const PageHeaderSize = 16

// Page represents a database page
type Page struct {
	Header PageHeader
	Data   []byte // PageSize bytes, includes header at offset 0
}

// NewPage creates a new page with the given ID and type
func NewPage(pageID uint32, pageType PageType) *Page {
	data := getPageData()
	page := &Page{
		Header: PageHeader{
			PageID:    pageID,
			PageType:  pageType,
			Flags:     0,
			CellCount: 0,
			FreeStart: PageHeaderSize,
			FreeEnd:   uint16(PageSize),
			RightPtr:  0,
		},
		Data: data,
	}
	page.SerializeHeader()
	return page
}

// SerializeHeader writes the header to the page data
func (p *Page) SerializeHeader() {
	binary.LittleEndian.PutUint32(p.Data[0:4], p.Header.PageID)
	p.Data[4] = byte(p.Header.PageType)
	p.Data[5] = p.Header.Flags
	binary.LittleEndian.PutUint16(p.Data[6:8], p.Header.CellCount)
	binary.LittleEndian.PutUint16(p.Data[8:10], p.Header.FreeStart)
	binary.LittleEndian.PutUint16(p.Data[10:12], p.Header.FreeEnd)
	binary.LittleEndian.PutUint32(p.Data[12:16], p.Header.RightPtr)
}

// DeserializeHeader reads the header from the page data
func (p *Page) DeserializeHeader() {
	p.Header.PageID = binary.LittleEndian.Uint32(p.Data[0:4])
	p.Header.PageType = PageType(p.Data[4])
	p.Header.Flags = p.Data[5]
	p.Header.CellCount = binary.LittleEndian.Uint16(p.Data[6:8])
	p.Header.FreeStart = binary.LittleEndian.Uint16(p.Data[8:10])
	p.Header.FreeEnd = binary.LittleEndian.Uint16(p.Data[10:12])
	p.Header.RightPtr = binary.LittleEndian.Uint32(p.Data[12:16])
}

func validPageType(pageType PageType) bool {
	switch pageType {
	case PageTypeMeta, PageTypeInternal, PageTypeLeaf, PageTypeOverflow, PageTypeFreeList:
		return true
	default:
		return false
	}
}

func validatePageHeader(data []byte, expectedPageID uint32) error {
	if len(data) < PageHeaderSize {
		return fmt.Errorf("%w: page %d header too short", ErrPageCorrupted, expectedPageID)
	}
	actualPageID := binary.LittleEndian.Uint32(data[0:4])
	if actualPageID != expectedPageID {
		return fmt.Errorf("%w: page header ID %d does not match requested page %d", ErrPageCorrupted, actualPageID, expectedPageID)
	}
	pageType := PageType(data[4])
	if !validPageType(pageType) {
		return fmt.Errorf("%w: page %d has invalid page type %d", ErrPageCorrupted, expectedPageID, pageType)
	}
	return nil
}

// FreeSpace returns the amount of free space in the page
func (p *Page) FreeSpace() int {
	return int(p.Header.FreeEnd) - int(p.Header.FreeStart)
}

// IsDirty returns true if the page has been modified
func (p *Page) IsDirty() bool {
	return p.Header.Flags&0x01 != 0
}

// SetDirty marks the page as dirty
func (p *Page) SetDirty(dirty bool) {
	if dirty {
		p.Header.Flags |= 0x01
	} else {
		p.Header.Flags &= ^uint8(0x01)
	}
	p.SerializeHeader()
}

// IsPinned returns true if the page is pinned in memory
func (p *Page) IsPinned() bool {
	return p.Header.Flags&0x02 != 0
}

// SetPinned marks the page as pinned
func (p *Page) SetPinned(pinned bool) {
	if pinned {
		p.Header.Flags |= 0x02
	} else {
		p.Header.Flags &= ^uint8(0x02)
	}
	p.SerializeHeader()
}

// MetaPage is the database metadata stored in page 0
type MetaPage struct {
	Magic      [4]byte // "CBDB" (CobaltDB)
	Version    uint32  // format version
	PageSize   uint32  // page size in bytes
	PageCount  uint32  // total pages in file
	FreeListID uint32  // page ID of free list head
	RootPageID uint32  // root page of system catalog B+Tree
	TxnCounter uint64  // monotonic transaction counter
	Checksum   uint32  // CRC32 of this page
	// RegistryID is the header page of the paged-tree registry (0: none),
	// which lists every paged tree so dropped ones are found on open.
	RegistryID uint32
}

const (
	MagicString = "CBDB"
	Version     = 1
)

// NewMetaPage creates a new metadata page
func NewMetaPage() *MetaPage {
	return &MetaPage{
		Magic:      [4]byte{'C', 'B', 'D', 'B'},
		Version:    Version,
		PageSize:   PageSize,
		PageCount:  1, // Page 0 is the meta page
		FreeListID: 0,
		RootPageID: 0,
		TxnCounter: 0,
		Checksum:   0,
	}
}

// Serialize writes the meta page to a page's data
func (m *MetaPage) Serialize(data []byte) {
	copy(data[0:4], m.Magic[:])
	binary.LittleEndian.PutUint32(data[4:8], m.Version)
	binary.LittleEndian.PutUint32(data[8:12], m.PageSize)
	binary.LittleEndian.PutUint32(data[12:16], m.PageCount)
	binary.LittleEndian.PutUint32(data[16:20], m.FreeListID)
	binary.LittleEndian.PutUint32(data[20:24], m.RootPageID)
	binary.LittleEndian.PutUint64(data[24:32], m.TxnCounter)
	binary.LittleEndian.PutUint32(data[36:40], m.RegistryID)
	m.Checksum = metaPageChecksum(data)
	binary.LittleEndian.PutUint32(data[32:36], m.Checksum)
}

// Deserialize reads the meta page from a page's data
func (m *MetaPage) Deserialize(data []byte) error {
	if len(data) < 36 {
		return fmt.Errorf("invalid MetaPage data: expected at least 36 bytes, got %d", len(data))
	}
	copy(m.Magic[:], data[0:4])
	m.Version = binary.LittleEndian.Uint32(data[4:8])
	m.PageSize = binary.LittleEndian.Uint32(data[8:12])
	m.PageCount = binary.LittleEndian.Uint32(data[12:16])
	m.FreeListID = binary.LittleEndian.Uint32(data[16:20])
	m.RootPageID = binary.LittleEndian.Uint32(data[20:24])
	m.TxnCounter = binary.LittleEndian.Uint64(data[24:32])
	m.Checksum = binary.LittleEndian.Uint32(data[32:36])
	m.RegistryID = 0
	if len(data) >= 40 {
		m.RegistryID = binary.LittleEndian.Uint32(data[36:40])
	}

	// Verify magic
	if string(m.Magic[:]) != MagicString {
		return ErrPageCorrupted
	}
	// Serialize always writes a checksum, so there is no legacy zero-checksum
	// population: always verify (a stored zero checksum is itself corruption).
	if metaPageChecksum(data) != m.Checksum {
		return fmt.Errorf("%w: meta page checksum mismatch", ErrPageCorrupted)
	}

	return nil
}

// Validate checks if the meta page is valid
func (m *MetaPage) Validate() error {
	if string(m.Magic[:]) != MagicString {
		return ErrPageCorrupted
	}
	if m.Version != Version {
		return errors.New("unsupported database version")
	}
	if m.PageSize != PageSize {
		return errors.New("unsupported page size")
	}
	if m.PageCount == 0 {
		return fmt.Errorf("%w: meta page count is zero", ErrPageCorrupted)
	}
	if m.RootPageID >= m.PageCount {
		return fmt.Errorf("%w: root page ID %d exceeds page count %d", ErrPageCorrupted, m.RootPageID, m.PageCount)
	}
	if m.FreeListID >= m.PageCount {
		return fmt.Errorf("%w: free list page ID %d exceeds page count %d", ErrPageCorrupted, m.FreeListID, m.PageCount)
	}
	if m.RegistryID >= m.PageCount {
		return fmt.Errorf("%w: registry page ID %d exceeds page count %d", ErrPageCorrupted, m.RegistryID, m.PageCount)
	}
	return nil
}

func metaPageChecksum(data []byte) uint32 {
	if len(data) < 36 {
		return 0
	}
	crc := crc32.NewIEEE()
	_, _ = crc.Write(data[:32])
	if len(data) > 36 {
		_, _ = crc.Write(data[36:])
	}
	return crc.Sum32()
}
