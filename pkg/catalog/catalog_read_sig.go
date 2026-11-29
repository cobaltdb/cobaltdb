package catalog

import "hash/maphash"

// readSig stands for a value a transaction read, for COMMIT's validation
// (and lockRowForWrite's stale-read check), which only asks whether the
// value is still the same: a copy of every row an UPDATE or DELETE read
// was kept until COMMIT (~280 bytes a row; a 500,000 row UPDATE kept
// 139 MB of them). The signature is the value's 64-bit hash and length,
// so a change goes unnoticed only on a hash collision of equal-length
// values (about 2^-64); present tells an absent key from an empty value.
type readSig struct {
	sum     uint64
	n       int32
	present bool
}

var readSigSeed = maphash.MakeSeed()

// sigOf is the signature of a value read (nil: the key was absent).
func sigOf(v []byte) readSig {
	if v == nil {
		return readSig{}
	}
	return readSig{sum: maphash.Bytes(readSigSeed, v), n: int32(len(v)), present: true} // #nosec G115 -- values are bounded by the 16 MiB row limit
}
