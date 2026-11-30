package catalog

import (
	"hash/maphash"
	"slices"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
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
	reads := make([]keyedRead, 0, len(ts.readValues))
	for wk, r := range ts.readValues {
		reads = append(reads, keyedRead{wk, r})
	}
	slices.SortFunc(reads, func(a, b keyedRead) int {
		if c := strings.Compare(a.wk.TreeName, b.wk.TreeName); c != 0 {
			return c
		}
		return strings.Compare(a.wk.Key, b.wk.Key)
	})
	return validateSortedReads(ts, reads)
}

// keyedRead is a read to validate: the key and the signature read.
type keyedRead struct {
	wk  txn.WriteKey
	sig readSig
}

// validateSortedReads checks reads, sorted by tree and key, a chunk of
// keys per tree read at once (GetMany).
func validateSortedReads(ts *catalogTxnState, reads []keyedRead) error {
	const chunk = 512
	batch := make([]string, 0, chunk)
	for start := 0; start < len(reads); {
		name := reads[start].wk.TreeName
		end := start
		for end < len(reads) && end-start < chunk && reads[end].wk.TreeName == name {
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
			for _, r := range reads[start:end] {
				batch = append(batch, r.wk.Key)
			}
			var err error
			if vals, err = many.GetMany(batch); err != nil {
				vals = nil // read key by key, reporting the error as before
			}
		}
		for i, r := range reads[start:end] {
			var currentValue []byte
			if vals != nil && vals[i] != nil {
				currentValue = vals[i]
			} else { // GetMany gives nil for an absent key and may for an empty value
				var err error
				if currentValue, err = readCommitValidationValue(tree, r.wk.TreeName, r.wk.Key); err != nil {
					return err
				}
			}
			if !r.sig.same(currentValue) {
				return readConflictError(r.wk.TreeName)
			}
		}
		start = end
	}
	return nil
}

// readOnWrite returns the signature of value, the row an UPDATE or DELETE
// scan read at key and will write, for its pending write to carry
// (PendingWrite.read), unless the transaction read the key before (the
// first read wins, kept in readValues). It caches tree for COMMIT's
// validation, as recordManagerRead does. When no write follows after all
// (the row was skipped), the caller records the read with
// recordManagerRead instead.
func readOnWrite(ts *catalogTxnState, treeName, key string, value []byte, tree btree.TreeStore) (readSig, bool) {
	if ts == nil {
		return readSig{}, false
	}
	if len(ts.readValues) > 0 {
		if _, seen := ts.readValues[txn.WriteKey{TreeName: treeName, Key: key}]; seen {
			return readSig{}, false
		}
	}
	if ts.treeCache == nil {
		ts.treeCache = make(map[string]btree.TreeStore, 4)
	}
	if ts.treeCache[treeName] == nil && tree != nil {
		ts.treeCache[treeName] = tree
	}
	return sigOf(value), true
}
