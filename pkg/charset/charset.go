// Package charset converts text between UTF-8 and MySQL's connection
// character sets.
//
// CobaltDB stores text as UTF-8. A MySQL client that sets another
// character_set_client (SET NAMES sjis, a latin1 handshake) sends its
// statements in that character set, and one that sets another
// character_set_results expects result text in it. Codec converts both
// ways with MySQL 8.4's own tables (extracted by mkdata/extract.py, packed
// into tables.bin by mkdata/pack.go), so bytes round-trip as MySQL
// converts them: sjis 0x5C and 0x815F both read as '\', which MySQL
// writes back as 0x815F; a character the set lacks is written as '?'.
//
// Bytes that are no character of the set (a lone sjis lead byte, ascii's
// 0x80..0xFF) are kept as they are while decoding, so a statement that
// writes them to a text column fails like other text that is no UTF-8
// (MySQL's 1366), and invalid UTF-8 is kept while encoding.
package charset

import (
	"strings"
	"sync"
	"unicode/utf8"
)

// Collation is a MySQL collation a handshake may name.
type Collation struct {
	Name    string
	Charset string
	Default bool
}

// CollationByID returns the collation with a handshake id.
func CollationByID(id byte) (Collation, bool) {
	c, ok := collations[id]
	return c, ok
}

// DefaultCollation returns a character set's default collation and its
// id ("" and 0 for a name MySQL does not know).
func DefaultCollation(charset string) (string, uint16) {
	defaultsOnce.Do(func() {
		defaults = make(map[string]Collation, 48)
		defaultIDs = make(map[string]uint16, 48)
		for id, c := range collations {
			if c.Default {
				defaults[c.Charset] = c
				defaultIDs[c.Charset] = uint16(id)
			}
		}
		// utf8mb4's default collation has id 255.
	})
	c, ok := defaults[charset]
	if !ok {
		return "", 0
	}
	return c.Name, defaultIDs[charset]
}

var (
	defaultsOnce sync.Once
	defaults     map[string]Collation
	defaultIDs   map[string]uint16
)

// Known reports whether MySQL 8.4 has a character set of this name.
func Known(name string) bool {
	switch name {
	case "utf8mb4", "utf8mb3", "binary", "ucs2", "utf16", "utf16le", "utf32":
		return true
	}
	_, ok := tableNames[name]
	return ok
}

// ClientAllowed reports whether a character set may be
// character_set_client: MySQL refuses the ones whose characters are not
// ASCII-compatible (1231).
func ClientAllowed(name string) bool {
	switch name {
	case "ucs2", "utf16", "utf16le", "utf32":
		return false
	}
	return true
}

// Codec converts between UTF-8 and one character set.
type Codec struct {
	name   string
	maxLen int
	id     uint16

	once sync.Once
	t    *table // table-driven sets
	wide wideKind
}

// Name is the character set's name.
func (c *Codec) Name() string { return c.name }

// MaxLen is the byte count of the set's longest character (MySQL's
// mbmaxlen), which result column lengths count.
func (c *Codec) MaxLen() int { return c.maxLen }

// CollationID is the id of the set's default collation, which result
// column definitions carry.
func (c *Codec) CollationID() uint16 { return c.id }

type wideKind byte

const (
	notWide wideKind = iota
	wideUCS2
	wideUTF16
	wideUTF16LE
	wideUTF32
)

var (
	codecsMu sync.Mutex
	codecs   = map[string]*Codec{}
)

// Lookup returns the codec of a character set, or nil when its text is
// UTF-8 already (utf8mb4, utf8mb3), is passed through (binary) or the
// name is unknown.
func Lookup(name string) *Codec {
	switch name {
	case "", "utf8mb4", "utf8mb3", "utf8", "binary":
		return nil
	}
	codecsMu.Lock()
	defer codecsMu.Unlock()
	if c, ok := codecs[name]; ok {
		return c
	}
	var c *Codec
	switch name {
	case "ucs2":
		c = &Codec{name: name, maxLen: 2, wide: wideUCS2}
	case "utf16":
		c = &Codec{name: name, maxLen: 4, wide: wideUTF16}
	case "utf16le":
		c = &Codec{name: name, maxLen: 4, wide: wideUTF16LE}
	case "utf32":
		c = &Codec{name: name, maxLen: 4, wide: wideUTF32}
	default:
		maxLen, ok := tableNames[name]
		if !ok {
			return nil
		}
		c = &Codec{name: name, maxLen: maxLen}
	}
	_, c.id = DefaultCollation(name)
	codecs[name] = c
	return c
}

func (c *Codec) table() *table {
	c.once.Do(func() {
		if c.wide == notWide {
			c.t = loadTable(c.name)
		}
	})
	return c.t
}

// Decode converts text in the character set to UTF-8.
func (c *Codec) Decode(s string) string {
	if c.wide != notWide {
		return s // never a client character set
	}
	t := c.table()
	if t.asciiDecodes && isASCII(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + len(s)/2)
	for i := 0; i < len(s); {
		r, n := t.decodeAt(s, i)
		if n == 0 {
			b.WriteByte(s[i]) // no character: kept as is
			i++
			continue
		}
		b.WriteRune(r)
		i += n
	}
	return b.String()
}

// Encode converts UTF-8 text to the character set; a character the set
// lacks becomes '?', and bytes that are no UTF-8 are kept.
func (c *Codec) Encode(s string) string {
	if c.wide != notWide {
		return c.encodeWide(s)
	}
	t := c.table()
	if t.asciiEncodes && isASCII(s) {
		return s
	}
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size <= 1 {
			b = append(b, s[i])
			i++
			continue
		}
		b = t.appendRune(b, r)
		i += size
	}
	return string(b)
}

// encodeWide writes UCS-2, UTF-16 (big or little endian) or UTF-32.
func (c *Codec) encodeWide(s string) string {
	b := make([]byte, 0, len(s)*c.maxLen)
	unit := func(u uint16) {
		if c.wide == wideUTF16LE {
			b = append(b, byte(u), byte(u>>8))
		} else {
			b = append(b, byte(u>>8), byte(u))
		}
	}
	for _, r := range s { // invalid UTF-8 reads as U+FFFD
		switch c.wide {
		case wideUTF32:
			b = append(b, byte(r>>24), byte(r>>16), byte(r>>8), byte(r))
		case wideUCS2:
			if r > 0xFFFF {
				r = '?'
			}
			unit(uint16(r))
		default:
			if r > 0xFFFF {
				r -= 0x10000
				unit(uint16(0xD800 + r>>10))
				unit(uint16(0xDC00 + r&0x3FF))
			} else {
				unit(uint16(r))
			}
		}
	}
	return string(b)
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}
