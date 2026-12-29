package charset

import (
	"bytes"
	"compress/zlib"
	_ "embed" // tables.bin
	"encoding/binary"
	"io"
	"sync"
)

//go:embed tables.bin
var tablesBin []byte

// tableNames lists the table-driven character sets with their longest
// character's byte count.
var tableNames = map[string]int{
	"armscii8": 1, "ascii": 1, "big5": 2, "cp1250": 1, "cp1251": 1,
	"cp1256": 1, "cp1257": 1, "cp850": 1, "cp852": 1, "cp866": 1,
	"cp932": 2, "dec8": 1, "eucjpms": 3, "euckr": 2, "gb18030": 4,
	"gb2312": 2, "gbk": 2, "geostd8": 1, "greek": 1, "hebrew": 1,
	"hp8": 1, "keybcs2": 1, "koi8r": 1, "koi8u": 1, "latin1": 1,
	"latin2": 1, "latin5": 1, "latin7": 1, "macce": 1, "macroman": 1,
	"sjis": 2, "swe7": 1, "tis620": 1, "ujis": 3,
}

// table holds one character set's conversions.
type table struct {
	single [256]int32      // byte -> code point, -1 for none
	multi  map[uint64]rune // longer codes (byte count above bit 32)
	starts [256]uint8      // bit n: some n-byte code starts with the byte
	encode map[rune]uint64 // code point -> code (byte count above bit 32)
	gb     bool            // gb18030: supplementary characters by formula

	asciiDecodes bool // every byte below 0x80 is its own character
	asciiEncodes bool // and is written as itself
}

// packed codes keep their byte count above the code's 32 bits.
func packCode(n int, code uint32) uint64 { return uint64(n)<<32 | uint64(code) }

var (
	rawOnce sync.Once
	rawData []byte
)

// loadTable reads one character set's table from tables.bin.
func loadTable(name string) *table {
	rawOnce.Do(func() {
		r, err := zlib.NewReader(bytes.NewReader(tablesBin))
		if err != nil {
			panic("charset: tables.bin: " + err.Error())
		}
		if rawData, err = io.ReadAll(r); err != nil { // #nosec G110 -- embedded table data
			panic("charset: tables.bin: " + err.Error())
		}
	})
	d := rawData
	uv := func() uint64 {
		v, n := binary.Uvarint(d)
		d = d[n:]
		return v
	}
	sv := func() int64 {
		v, n := binary.Varint(d)
		d = d[n:]
		return v
	}
	for len(d) > 0 {
		nameLen := int(uv())
		csName := string(d[:nameLen])
		d = d[nameLen:]
		d = d[1:] // longest character, also in tableNames
		match := csName == name
		var t *table
		if match {
			t = &table{multi: map[uint64]rune{}, encode: map[rune]uint64{}, gb: name == "gb18030"}
			for i := range t.single {
				t.single[i] = -1
			}
		}
		count := int(uv())
		var code uint32
		var prevN int
		var r rune
		for i := 0; i < count; i++ {
			n := int(d[0])
			d = d[1:]
			if n != prevN {
				code, prevN = 0, n
			}
			code += uint32(uv())
			r += rune(sv())
			if !match {
				continue
			}
			if n == 1 {
				t.single[code] = r
			} else {
				t.multi[packCode(n, code)] = r
			}
			t.starts[byte(code>>(8*(n-1)))] |= 1 << n
			if _, ok := t.encode[r]; !ok { // shortest, lowest code first
				t.encode[r] = packCode(n, code)
			}
		}
		excs := int(uv())
		r = 0
		for i := 0; i < excs; i++ {
			r += rune(uv())
			c := uv()
			if !match {
				continue
			}
			if c == 0 {
				delete(t.encode, r) // written as '?'
				continue
			}
			c--
			n := 1
			for c>>(8*n) != 0 {
				n++
			}
			t.encode[r] = packCode(n, uint32(c))
		}
		if match {
			t.asciiDecodes, t.asciiEncodes = true, true
			for b := 0; b < 0x80; b++ {
				if t.single[b] != int32(b) || t.starts[b]&^2 != 0 {
					t.asciiDecodes = false
				}
				if t.encode[rune(b)] != packCode(1, uint32(b)) {
					t.asciiEncodes = false
				}
			}
			return t
		}
	}
	panic("charset: no table for " + name)
}

// decodeAt reads the character at s[i:]: its code point and byte count,
// 0 when no character of the set starts there. Longer codes are tried
// first: a lead byte is never a character on its own.
func (t *table) decodeAt(s string, i int) (rune, int) {
	st := t.starts[s[i]]
	if t.gb && i+4 <= len(s) {
		if r, ok := gbSupplementary(s[i : i+4]); ok {
			return r, 4
		}
	}
	for n := 4; n >= 2; n-- {
		if st&(1<<n) == 0 || i+n > len(s) {
			continue
		}
		var code uint32
		for k := 0; k < n; k++ {
			code = code<<8 | uint32(s[i+k])
		}
		if r, ok := t.multi[packCode(n, code)]; ok {
			return r, n
		}
	}
	if r := t.single[s[i]]; r >= 0 {
		return r, 1
	}
	return 0, 0
}

// appendRune writes a code point's code, or '?' when the set lacks it.
func (t *table) appendRune(b []byte, r rune) []byte {
	code, ok := t.encode[r]
	if !ok {
		if t.gb && r > 0xFFFF && r <= 0x10FFFF {
			return appendGBSupplementary(b, r)
		}
		return append(b, '?')
	}
	n := int(code >> 32)
	for k := n - 1; k >= 0; k-- {
		b = append(b, byte(code>>(8*k)))
	}
	return b
}

// gbSupplementary reads GB 18030's four-byte code of a supplementary
// character: 0x90308130 is U+10000, counting up linearly.
func gbSupplementary(s string) (rune, bool) {
	b1, b2, b3, b4 := s[0], s[1], s[2], s[3]
	if b1 < 0x90 || b1 > 0xE3 || b2 < 0x30 || b2 > 0x39 || b3 < 0x81 || b3 > 0xFE || b4 < 0x30 || b4 > 0x39 {
		return 0, false
	}
	r := rune(b1-0x90)*12600 + rune(b2-0x30)*1260 + rune(b3-0x81)*10 + rune(b4-0x30) + 0x10000
	if r > 0x10FFFF {
		return 0, false
	}
	return r, true
}

func appendGBSupplementary(b []byte, r rune) []byte {
	v := r - 0x10000
	b4 := v % 10
	v /= 10
	b3 := v % 126
	v /= 126
	b2 := v % 10
	b1 := v / 10
	return append(b, byte(0x90+b1), byte(0x30+b2), byte(0x81+b3), byte(0x30+b4))
}
