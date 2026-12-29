package catalog

import (
	"bytes"
	"compress/zlib"
	_ "embed" // uca_punct.bin
	"encoding/binary"
	"io"
	"sync"
)

// uca_punct.bin holds, per UCA collation, the fold of each punctuation,
// symbol, space and control character MySQL 8.4 weighs below the digits
// or as ASCII letters: its primary weights spelled as 0x01 and two bytes
// (see mkuca/pack.go, which writes it from extract.py's output).
//
//go:embed uca_punct.bin
var ucaPunctBin []byte

var ucaFolds struct {
	once   sync.Once
	tables [4]map[rune]string
	ascii  [4]*[128]asciiFold // the tables' ASCII folds
}

// asciiFold is an ASCII character's UCA fold; held is false for one the
// table lacks (letters and digits).
type asciiFold struct {
	fold string
	held bool
}

// ucaFoldTable is the punctuation fold of a UCA kind: unicode_ci's (UCA
// 4.0.0, turkish_ci too), unicode_520_ci's, 0900_ai_ci's (tr_0900 too) or
// 0900_as_ci's (the _as_ci collations); nil for the other kinds.
func ucaFoldTable(k foldKind) map[rune]string {
	i := ucaTableIndex(k)
	if i < 0 {
		return nil
	}
	ucaFolds.once.Do(loadUCAFolds)
	return ucaFolds.tables[i]
}

// ucaASCIIFolds is ucaFoldTable's folds of the ASCII characters (it holds
// punctuation, space and controls), indexed by byte; nil like
// ucaFoldTable.
func ucaASCIIFolds(k foldKind) *[128]asciiFold {
	i := ucaTableIndex(k)
	if i < 0 {
		return nil
	}
	ucaFolds.once.Do(loadUCAFolds)
	return ucaFolds.ascii[i]
}

func ucaTableIndex(k foldKind) int {
	i := 0
	switch k {
	case foldUnicode, foldTurkish:
		i = 0
	case foldUnicode520:
		i = 1
	case foldUCA, foldTurkish0900:
		i = 2
	case foldCase:
		i = 3
	default:
		return -1
	}
	return i
}

func loadUCAFolds() {
	r, err := zlib.NewReader(bytes.NewReader(ucaPunctBin))
	if err != nil {
		return
	}
	raw, err := io.ReadAll(r) // #nosec G110 -- embedded collation data
	if err != nil {
		return
	}
	var tables [4]map[rune]string
	next := func() (uint64, bool) {
		v, n := binary.Uvarint(raw)
		if n <= 0 {
			return 0, false
		}
		raw = raw[n:]
		return v, true
	}
	for i := range tables {
		count, ok := next()
		if !ok {
			return
		}
		m := make(map[rune]string, count)
		cp := uint64(0)
		for j := uint64(0); j < count; j++ {
			delta, ok1 := next()
			size, ok2 := next()
			if !ok1 || !ok2 || size > uint64(len(raw)) {
				return
			}
			cp += delta
			m[rune(cp)] = string(raw[:size])
			raw = raw[size:]
		}
		tables[i] = m
	}
	for i, m := range tables {
		var a [128]asciiFold
		for r, f := range m {
			if r < 128 {
				a[r] = asciiFold{f, true}
			}
		}
		ucaFolds.ascii[i] = &a
	}
	ucaFolds.tables = tables
}
