package catalog

import (
	"hash/maphash"
	"slices"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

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
	// managed: ver is the key's conflict version in the transaction
	// manager when it was read, which COMMIT also validates (EachRead).
	managed bool
	ver     uint64
}

// same reports whether v is the value r was taken of.
func (r readSig) same(v []byte) bool {
	s := sigOf(v)
	return r.sum == s.sum && r.n == s.n && r.present == s.present
}

var readSigSeed = maphash.MakeSeed()

// sigOf is the signature of a value read (nil: the key was absent).
func sigOf(v []byte) readSig {
	if v == nil {
		return readSig{}
	}
	return readSig{sum: maphash.Bytes(readSigSeed, v), n: int32(len(v)), present: true} // #nosec G115 -- values are bounded by the 16 MiB row limit
}

// ReadCount and EachRead give COMMIT the manager versions of the keys the
// transaction read (txn.ReadSource, set before CommitDeferred): the
// manager used to keep its own map of them.
func (ts *catalogTxnState) ReadCount() int {
	n := 0
	for _, r := range ts.readValues {
		if r.managed {
			n++
		}
	}
	return n
}

// EachRead calls fn with each key read and its manager version until it
// returns false.
func (ts *catalogTxnState) EachRead(fn func(treeName, key string, version uint64) bool) {
	for wk, r := range ts.readValues {
		if r.managed && !fn(wk.TreeName, wk.Key, r.ver) {
			return
		}
	}
}

// validateReadsSortedMin is the read count from which COMMIT validates
// reads in key order (validateReadValues).
const validateReadsSortedMin = 1024

// validateReadValues checks that every value the transaction read is
// still the one it read (readConflictError otherwise). A large read set is
// checked in tree and key order, a chunk of keys per tree read at once
// (GetMany): in map order a 500,000-row UPDATE's validation was a random
// descent per row, mostly page reads, 2.8 s.
func validateReadValues(ts *catalogTxnState) error {
	if len(ts.readValues) < validateReadsSortedMin {
		for wk, originalValue := range ts.readValues {
			tree, exists := ts.treeCache[wk.TreeName]
			if !exists || tree == nil {
				continue
			}
			currentValue, err := readCommitValidationValue(tree, wk.TreeName, wk.Key)
			if err != nil {
				return err
			}
			if !originalValue.same(currentValue) {
				return readConflictError(wk.TreeName)
			}
		}
		return nil
	}
	keys := make([]txn.WriteKey, 0, len(ts.readValues))
	for wk := range ts.readValues {
		keys = append(keys, wk)
	}
	slices.SortFunc(keys, func(a, b txn.WriteKey) int {
		if c := strings.Compare(a.TreeName, b.TreeName); c != 0 {
			return c
		}
		return strings.Compare(a.Key, b.Key)
	})
	const chunk = 512
	batch := make([]string, 0, chunk)
	for start := 0; start < len(keys); {
		name := keys[start].TreeName
		end := start
		for end < len(keys) && end-start < chunk && keys[end].TreeName == name {
			end++
		}
		tree, exists := ts.treeCache[name]
		if !exists || tree == nil {
			start = end
			continue
		}
		var vals [][]byte
		if many, ok := tree.(multiGetter); ok {
			batch = batch[:0]
			for _, wk := range keys[start:end] {
				batch = append(batch, wk.Key)
			}
			var err error
			if vals, err = many.GetMany(batch); err != nil {
				vals = nil // read key by key, reporting the error as before
			}
		}
		for i, wk := range keys[start:end] {
			var currentValue []byte
			if vals != nil && vals[i] != nil {
				currentValue = vals[i]
			} else { // GetMany gives nil for an absent key and may for an empty value
				var err error
				if currentValue, err = readCommitValidationValue(tree, wk.TreeName, wk.Key); err != nil {
					return err
				}
			}
			if !ts.readValues[wk].same(currentValue) {
				return readConflictError(wk.TreeName)
			}
		}
		start = end
	}
	return nil
}
