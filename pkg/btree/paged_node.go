package btree

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Node pages of paged trees (docs/PAGED_STORAGE_PLAN.md).
//
// A node page keeps the 16-byte storage header (type, flags, CellCount,
// FreeStart, FreeEnd, RightPtr), then a slot array of u16 cell offsets in
// key order growing up from pnBody, and cell bodies growing down from
// pnEnd. The last storage.PageChecksumSize bytes hold the page checksum
// the buffer pool maintains.
//
// RightPtr is a leaf's right sibling (0: none) and an internal node's
// rightmost child.
//
// Leaf cell:     [flags u8][keyLen uvarint][valLen uvarint][local payload][overflow u32]
// Internal cell: [flags u8][child u32][keyLen uvarint][local payload][overflow u32]
//
// The payload is key || value (an internal cell's is its key). A payload
// longer than maxLocalPayload keeps its first maxLocalPayload bytes in the
// cell, followed by the first page of an overflow chain holding the rest;
// cellOverflow is set in flags then.

const (
	pnBody = storage.PageHeaderSize
	pnEnd  = storage.PageSize - storage.PageChecksumSize
	// pnUsable is the space for slots and cells.
	pnUsable = pnEnd - pnBody
	// maxLocalPayload bounds the payload bytes a cell keeps inline, so a
	// page holds at least four cells.
	maxLocalPayload = 900

	cellOverflow uint8 = 0x01

	// overflow page body: [len u32][bytes], next page in RightPtr.
	ovfHeader   = 4
	ovfCapacity = pnUsable - ovfHeader
)

var errCorruptNode = errors.New("btree: corrupt node page")

func nodeType(d []byte) storage.PageType { return storage.PageType(d[4]) }
func nodeIsLeaf(d []byte) bool           { return nodeType(d) == storage.PageTypeLeaf }
func nodeCount(d []byte) int             { return int(binary.LittleEndian.Uint16(d[6:8])) }
func nodeFreeEnd(d []byte) int           { return int(binary.LittleEndian.Uint16(d[10:12])) }
func nodeRight(d []byte) uint32          { return binary.LittleEndian.Uint32(d[12:16]) }
func nodeSlot(d []byte, i int) int       { return int(binary.LittleEndian.Uint16(d[pnBody+2*i:])) }
func setNodeRight(d []byte, id uint32)   { binary.LittleEndian.PutUint32(d[12:16], id) }
func setNodeSlot(d []byte, i, off int)   { binary.LittleEndian.PutUint16(d[pnBody+2*i:], uint16(off)) } // #nosec G115 -- offsets < PageSize
func nodeFree(d []byte) int              { return nodeFreeEnd(d) - (pnBody + 2*nodeCount(d)) }
func setNodeCountFree(d []byte, n, freeEnd int) {
	binary.LittleEndian.PutUint16(d[6:8], uint16(n))           // #nosec G115 -- bounded by page size
	binary.LittleEndian.PutUint16(d[8:10], uint16(pnBody+2*n)) // #nosec G115 -- bounded by page size
	binary.LittleEndian.PutUint16(d[10:12], uint16(freeEnd))   // #nosec G115 -- bounded by page size
}

// initNode formats d as an empty node of the given type.
func initNode(d []byte, id uint32, typ storage.PageType, right uint32) {
	clear(d)
	binary.LittleEndian.PutUint32(d[0:4], id)
	d[4] = byte(typ)
	d[5] = storage.PageFlagChecksum
	setNodeCountFree(d, 0, pnEnd)
	setNodeRight(d, right)
}

// cellRef describes one decoded cell of a node page.
type cellRef struct {
	off      int    // cell start
	size     int    // encoded size
	child    uint32 // internal cells
	keyLen   int
	valLen   int // leaf cells
	local    []byte
	overflow uint32 // first overflow page, 0 without one
}

// localSize is the number of payload bytes a cell keeps inline.
func localSize(total int) int {
	if total <= maxLocalPayload {
		return total
	}
	return maxLocalPayload
}

// decodeCell decodes the cell at offset off of node d.
func decodeCell(d []byte, off int, leaf bool) (cellRef, error) {
	c := cellRef{off: off}
	if off < pnBody || off >= pnEnd {
		return c, errCorruptNode
	}
	p := off
	flags := d[p]
	p++
	if !leaf {
		if p+4 > pnEnd {
			return c, errCorruptNode
		}
		c.child = binary.LittleEndian.Uint32(d[p:])
		p += 4
	}
	kl, n := binary.Uvarint(d[p:pnEnd])
	if n <= 0 || kl > uint64(MaxKeyLength) {
		return c, errCorruptNode
	}
	p += n
	c.keyLen = int(kl)
	total := c.keyLen
	if leaf {
		vl, n := binary.Uvarint(d[p:pnEnd])
		if n <= 0 || vl > 1<<31 {
			return c, errCorruptNode
		}
		p += n
		c.valLen = int(vl)
		total += c.valLen
	}
	local := localSize(total)
	if p+local > pnEnd {
		return c, errCorruptNode
	}
	c.local = d[p : p+local]
	p += local
	if flags&cellOverflow != 0 {
		if total <= maxLocalPayload || p+4 > pnEnd {
			return c, errCorruptNode
		}
		c.overflow = binary.LittleEndian.Uint32(d[p:])
		p += 4
	} else if total > maxLocalPayload {
		return c, errCorruptNode
	}
	c.size = p - off
	return c, nil
}

// cellAt decodes the i-th cell of node d.
func cellAt(d []byte, i int) (cellRef, error) {
	if i < 0 || i >= nodeCount(d) {
		return cellRef{}, errCorruptNode
	}
	return decodeCell(d, nodeSlot(d, i), nodeIsLeaf(d))
}

// encodeCell builds a cell. payload is the full key || value (internal:
// the key); when it is longer than maxLocalPayload the caller stored the
// rest in the overflow chain starting at overflow.
func encodeCell(leaf bool, child uint32, keyLen, valLen int, payload []byte, overflow uint32) []byte {
	total := keyLen
	if leaf {
		total += valLen
	}
	local := localSize(total)
	buf := make([]byte, 0, 1+4+2*binary.MaxVarintLen32+local+4)
	var flags uint8
	if total > local {
		flags |= cellOverflow
	}
	buf = append(buf, flags)
	if !leaf {
		buf = binary.LittleEndian.AppendUint32(buf, child)
	}
	buf = binary.AppendUvarint(buf, uint64(keyLen))
	if leaf {
		buf = binary.AppendUvarint(buf, uint64(valLen))
	}
	buf = append(buf, payload[:local]...)
	if total > local {
		buf = binary.LittleEndian.AppendUint32(buf, overflow)
	}
	return buf
}

// setCellChild rewrites the child pointer of the internal cell at off.
func setCellChild(d []byte, off int, child uint32) {
	binary.LittleEndian.PutUint32(d[off+1:], child)
}

// nodeUsed is the space the node's slots and live cells take.
func nodeUsed(d []byte) (int, error) {
	n := nodeCount(d)
	used := 2 * n
	leaf := nodeIsLeaf(d)
	for i := 0; i < n; i++ {
		c, err := decodeCell(d, nodeSlot(d, i), leaf)
		if err != nil {
			return 0, err
		}
		used += c.size
	}
	return used, nil
}

// insertCellAt puts cell at slot i of node d, compacting the page first
// when its free space is fragmented. It reports false when the cell does
// not fit.
func insertCellAt(d []byte, i int, cell []byte) (bool, error) {
	n := nodeCount(d)
	need := len(cell) + 2
	if nodeFree(d) < need {
		used, err := nodeUsed(d)
		if err != nil {
			return false, err
		}
		if pnUsable-used < need {
			return false, nil
		}
		if err := compactNode(d); err != nil {
			return false, err
		}
	}
	off := nodeFreeEnd(d) - len(cell)
	copy(d[off:], cell)
	slots := d[pnBody : pnBody+2*(n+1)]
	copy(slots[2*(i+1):], slots[2*i:2*n])
	setNodeSlot(d, i, off)
	setNodeCountFree(d, n+1, off)
	return true, nil
}

// removeCellAt drops slot i of node d; its bytes become free space that
// the next compaction reclaims.
func removeCellAt(d []byte, i int) {
	n := nodeCount(d)
	slots := d[pnBody : pnBody+2*n]
	copy(slots[2*i:], slots[2*(i+1):])
	freeEnd := nodeFreeEnd(d)
	if n-1 == 0 {
		freeEnd = pnEnd
	}
	setNodeCountFree(d, n-1, freeEnd)
}

// nodeCells copies the encoded cells of node d in slot order.
func nodeCells(d []byte) ([][]byte, error) {
	n := nodeCount(d)
	out := make([][]byte, n)
	leaf := nodeIsLeaf(d)
	for i := 0; i < n; i++ {
		c, err := decodeCell(d, nodeSlot(d, i), leaf)
		if err != nil {
			return nil, err
		}
		out[i] = append([]byte(nil), d[c.off:c.off+c.size]...)
	}
	return out, nil
}

// writeNodeCells replaces the contents of node d by cells (which must
// fit), keeping its ID and type and setting its RightPtr.
func writeNodeCells(d []byte, cells [][]byte, right uint32) error {
	id := binary.LittleEndian.Uint32(d[0:4])
	typ := nodeType(d)
	size := 2 * len(cells)
	for _, c := range cells {
		size += len(c)
	}
	if size > pnUsable {
		return fmt.Errorf("btree: %d bytes of cells exceed a node page", size)
	}
	initNode(d, id, typ, right)
	off := pnEnd
	for i, c := range cells {
		off -= len(c)
		copy(d[off:], c)
		setNodeSlot(d, i, off)
	}
	setNodeCountFree(d, len(cells), off)
	return nil
}

// compactNode rewrites node d with its cells packed at the page's end.
func compactNode(d []byte) error {
	cells, err := nodeCells(d)
	if err != nil {
		return err
	}
	return writeNodeCells(d, cells, nodeRight(d))
}

// cellsSize is the page space a list of cells takes with their slots.
func cellsSize(cells [][]byte) int {
	n := 2 * len(cells)
	for _, c := range cells {
		n += len(c)
	}
	return n
}
