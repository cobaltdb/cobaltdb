package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// Page checksums. A page whose header sets PageFlagChecksum keeps a
// CRC-32C of its first PageSize-PageChecksumSize bytes in its last
// PageChecksumSize bytes. The buffer pool writes the checksum whenever it
// writes such a page to the backend and verifies it whenever it reads one
// back, so a damaged page fails with ErrPageChecksum instead of returning
// changed data. Pages without the flag (the meta page, legacy tree pages)
// are written and read as they are.

const (
	// PageFlagChecksum marks a page that carries a checksum trailer.
	PageFlagChecksum uint8 = 0x80
	// PageChecksumSize is the size of the checksum trailer.
	PageChecksumSize = 4
	// pageFlagsOffset is the header byte holding the page flags.
	pageFlagsOffset = 5
)

// ErrPageChecksum reports a page whose stored checksum does not match its
// bytes: the data file was damaged after the page was written.
var ErrPageChecksum = errors.New("page checksum mismatch")

var pageCRCTable = crc32.MakeTable(crc32.Castagnoli)

// pageHasChecksum reports whether a page's header sets PageFlagChecksum.
func pageHasChecksum(data []byte) bool {
	return len(data) == PageSize && data[pageFlagsOffset]&PageFlagChecksum != 0
}

// sealPageChecksum writes the checksum trailer of a page that carries one.
func sealPageChecksum(data []byte) {
	if !pageHasChecksum(data) {
		return
	}
	sum := crc32.Checksum(data[:PageSize-PageChecksumSize], pageCRCTable)
	binary.LittleEndian.PutUint32(data[PageSize-PageChecksumSize:], sum)
}

// verifyPageChecksum checks the checksum trailer of a page read from the
// backend, if it carries one.
func verifyPageChecksum(data []byte, pageID uint32) error {
	if !pageHasChecksum(data) {
		return nil
	}
	want := binary.LittleEndian.Uint32(data[PageSize-PageChecksumSize:])
	if crc32.Checksum(data[:PageSize-PageChecksumSize], pageCRCTable) != want {
		return fmt.Errorf("%w: page %d", ErrPageChecksum, pageID)
	}
	return nil
}
