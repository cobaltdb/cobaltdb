package catalog

import "hash/maphash"

// spillFilter is a Bloom filter over the index keys (tree \x00 key) of a
// transaction's spilled writes. An INSERT checks each new key against the
// transaction's writes (pendingTreeWrites.has/get), and each spill looks up
// every key's previous write: once a transaction spilled, each of those was
// a descent of the paged spill index, nearly always a miss. The filter
// answers a miss without one.
//
// It holds one part per spill, sized for that spill's new keys (about 10
// bits and 4 probes per key, ~1% false positives), so it never has to be
// rebuilt as the transaction grows. Keys are never removed (a truncation
// into the spilled writes leaves them): a stale key only costs a lookup.
type spillFilter struct {
	seed  maphash.Seed
	parts []spillFilterPart
}

type spillFilterPart struct {
	bits []uint64
	mask uint64 // number of bits - 1 (a power of two)
}

const spillFilterProbes = 4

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
	for nbits < uint64(len(keys))*10 {
		nbits <<= 1
	}
	p := spillFilterPart{bits: make([]uint64, nbits/64), mask: nbits - 1}
	for _, k := range keys {
		h1, h2 := f.hash(k)
		for i := uint64(0); i < spillFilterProbes; i++ {
			b := (h1 + i*h2) & p.mask
			p.bits[b>>6] |= 1 << (b & 63)
		}
	}
	f.parts = append(f.parts, p)
}

// mayHold reports whether ik may be a spilled key; false is certain.
func (f *spillFilter) mayHold(ik []byte) bool {
	if f == nil {
		return true
	}
	h1, h2 := f.hash(ik)
	for _, p := range f.parts {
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
