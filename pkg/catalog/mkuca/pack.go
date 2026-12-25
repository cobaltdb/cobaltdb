//go:build ignore

// pack turns extract.py's output into the package's uca_punct.bin:
//
//	go run ./pkg/catalog/mkuca/pack.go DIR
//
// uca_punct.bin is zlib-compressed. Per collation (utf8mb4_unicode_ci,
// utf8mb4_unicode_520_ci, utf8mb4_0900_ai_ci, utf8mb4_0900_as_ci) it
// holds a uvarint count
// and the fold of each character (code points ascending: uvarint code
// point delta, uvarint length, the bytes). The fold of a character
// spells its primary weights: a weight below the digits' is 0x01 and two
// bytes 1 + w/127, 1 + w%127 (so keys stay ASCII and sort like the
// weights, before the digits and letters), a digit's or letter's weight
// that character in lowercase; an ignorable character has an empty fold.
// Characters with another weight (the letters of other scripts, unassigned
// characters) are left out and keep the general fold, as are, for
// 0900_as_ci, characters with an accent (a secondary weight other than
// 0x0020: '≠' is '=' with one).
package main

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var collations = []string{"utf8mb4_unicode_ci", "utf8mb4_unicode_520_ci", "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_ci"}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run pack.go DIR")
		os.Exit(2)
	}
	var raw bytes.Buffer
	for _, coll := range collations {
		entries, err := foldsOf(filepath.Join(os.Args[1], coll+".txt"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		raw.Write(binary.AppendUvarint(nil, uint64(len(entries))))
		prev := 0
		for _, e := range entries {
			raw.Write(binary.AppendUvarint(nil, uint64(e.cp-prev)))
			raw.Write(binary.AppendUvarint(nil, uint64(len(e.fold))))
			raw.WriteString(e.fold)
			prev = e.cp
		}
		fmt.Printf("%s: %d characters\n", coll, len(entries))
	}
	var out bytes.Buffer
	w, _ := zlib.NewWriterLevel(&out, zlib.BestCompression)
	w.Write(raw.Bytes())
	w.Close()
	if err := os.WriteFile("pkg/catalog/uca_punct.bin", out.Bytes(), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type entry struct {
	cp   int
	fold string
}

func foldsOf(path string) ([]entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	weights := map[int][]int{}
	var cps []int
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		cpText, hexText, _ := strings.Cut(sc.Text(), "\t")
		cp, err := strconv.Atoi(cpText)
		if err != nil {
			return nil, fmt.Errorf("%s: %q", path, sc.Text())
		}
		var ws []int
		accent := false
		for i, secondary := 0, false; i+4 <= len(hexText); i += 4 {
			w, err := strconv.ParseUint(hexText[i:i+4], 16, 16)
			if err != nil {
				return nil, fmt.Errorf("%s: %q", path, sc.Text())
			}
			switch {
			case w == 0:
				secondary = true // 0900_as_ci: the secondary weights follow
			case secondary:
				accent = accent || w != 0x20
			default:
				ws = append(ws, int(w))
			}
		}
		if accent {
			continue
		}
		weights[cp] = ws
		cps = append(cps, cp)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	digit := weights['0']
	if len(digit) != 1 {
		return nil, fmt.Errorf("%s: no weight for '0'", path)
	}
	alnum := map[int]byte{}
	for c := '0'; c <= 'z'; c++ {
		if ('0' <= c && c <= '9') || ('a' <= c && c <= 'z') {
			if ws := weights[int(c)]; len(ws) == 1 {
				alnum[ws[0]] = byte(c)
			} else {
				return nil, fmt.Errorf("%s: weight of %q", path, c)
			}
		}
	}
	var out []entry
	for _, cp := range cps {
		if cp < 0x80 && (('0' <= cp && cp <= '9') || ('a' <= cp && cp <= 'z') || ('A' <= cp && cp <= 'Z')) {
			continue
		}
		var b strings.Builder
		ok := true
		for _, w := range weights[cp] {
			switch c, letter := alnum[w]; {
			case w < digit[0]:
				b.WriteByte(1)
				b.WriteByte(byte(1 + w/127))
				b.WriteByte(byte(1 + w%127))
			case letter:
				b.WriteByte(c)
			default:
				ok = false
			}
		}
		if ok {
			out = append(out, entry{cp, b.String()})
		}
	}
	return out, nil
}
