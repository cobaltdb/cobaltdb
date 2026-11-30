package catalog

import (
	"bytes"
	"hash/maphash"
)

// spillFilter is a Bloom filter over the index keys (tree \x00 key) of a
// transaction's spilled writes. An INSERT checks each new key against the
// transaction's writes (pendingTreeWrites.has/get), and each spill looks up
// every key's previous write: once a transaction spilled, each of those was
// a descent of the paged spill index, nearly always a miss. The filter
// answers a miss without one.
//
// It holds one part per spill, sized for that spill's new keys (16 to 32
// bits and 6 probes per key, under 0.1% false positives), so it never has
// to be rebuilt as the transaction grows; each part also keeps its
// smallest and largest key, so a key outside them skips the part: a bulk
// load in key order (every new key past the spilled ones) never descends.
// With 10 bits a key, a 1M row INSERT ... SELECT spilling 4 parts at ~1%
// each made ~4% of its key checks a descent of a spill index mostly on
// disk, about 2 s. Keys are never removed (a truncation into the spilled
// writes leaves them): a stale key only costs a lookup.
type spillFilter struct {
	seed  maphash.Seed
	parts []spillFilterPart
}

type spillFilterPart struct {
	bits     []uint64
	mask     uint64 // number of bits - 1 (a power of two)
	min, max []byte // the part's smallest and largest key
}

const (
	spillFilterProbes  = 6
	spillFilterKeyBits = 16
)

func newSpillFilter() *spillFilter {
	return &spillFilter{seed: maphash.MakeSeed()}
}

func (f *spillFilter) hash(ik []byte) (uint64, uint64) {
	h := maphash.Bytes(f.seed, ik)
	return h, h>>32 | h<<32 | 1 // second hash odd, so probes differ
}

// addPart adds a part holding keys.
func (f *spillFilter) addPart(keys [][]byte) {
	if len(keys) == 0 {
		return
	}
	nbits := uint64(64)
	for nbits < uint64(len(keys))*spillFilterKeyBits {
		nbits <<= 1
	}
	p := spillFilterPart{bits: make([]uint64, nbits/64), mask: nbits - 1}
	lo, hi := keys[0], keys[0]
	for _, k := range keys {
		if bytes.Compare(k, lo) < 0 {
			lo = k
		}
		if bytes.Compare(k, hi) > 0 {
			hi = k
		}
		h1, h2 := f.hash(k)
		for i := uint64(0); i < spillFilterProbes; i++ {
			b := (h1 + i*h2) & p.mask
			p.bits[b>>6] |= 1 << (b & 63)
		}
	}
	p.min, p.max = bytes.Clone(lo), bytes.Clone(hi)
	f.parts = append(f.parts, p)
}

// mayHold reports whether ik may be a spilled key; false is certain.
func (f *spillFilter) mayHold(ik []byte) bool {
	if f == nil {
		return true
	}
	hashed := false
	var h1, h2 uint64
	for _, p := range f.parts {
		if bytes.Compare(ik, p.min) < 0 || bytes.Compare(ik, p.max) > 0 {
			continue
		}
		if !hashed {
			h1, h2 = f.hash(ik)
			hashed = true
		}
		hit := true
		for i := uint64(0); i < spillFilterProbes; i++ {
			b := (h1 + i*h2) & p.mask
			if p.bits[b>>6]&(1<<(b&63)) == 0 {
				hit = false
				break
			}
		}
		if hit {
			return true
		}
	}
	return false
}
