package catalog

import (
	"sort"
	"strings"
)

// pendingIndexOverlay indexes the index updates of the transaction's
// buffered writes. Index trees learn a transaction's rows only at COMMIT,
// so a point lookup inside the transaction adds the rows it put under the
// value (useIndexForExactMatch) instead of every key the transaction
// wrote, and a unique check reads the net effect on a key
// (indexKeyPendingState) instead of scanning every buffered write.
//
// It is built incrementally from ts.pendingWrites, which only grows by
// append between truncations; every truncation rebuilds the pending-write
// map (rebuildPendingWriteMap) or drops it, and both reset the overlay.
// Row entries are never removed when a later write changes a row: a stale
// key only makes the candidates a larger superset, and callers evaluate
// the WHERE on every candidate read through the pending writes.
type pendingIndexOverlay struct {
	rows  map[string]map[string][]string // index -> value key -> row keys
	state map[string]map[string]int8     // index -> exact key -> last op: 1 put, -1 delete
	keys  map[string]*pendingKeySet      // index -> exact keys put, sorted (range lookups)
	trees map[string]*pendingKeySet      // tree -> row keys written, sorted (primary-key ranges)
	// listed records the (index key, row key) pairs already in rows: a row
	// updated again re-emits its index entry, and listing it once per
	// write made a lookup's candidates grow with the number of updates
	// (an UPDATE loop in one transaction went quadratic sorting them).
	listed map[string]map[string]struct{}
	upTo   int // ts.pendingWrites[:upTo] are indexed
}

// pendingIndexRows returns the row keys the transaction's buffered writes
// put under valueKey in index idxName.
func (ts *catalogTxnState) pendingIndexRows(idxName, valueKey string) []string {
	rows := ts.syncPendingIndexOverlay().rows[idxName][valueKey]
	if ts.spill != nil {
		if spilled := ts.spill.spilledIndexRows(idxName, valueKey); len(spilled) > 0 {
			rows = append(spilled, rows...)
		}
	}
	return rows
}

// pendingIndexRangeRows returns the row keys the transaction's buffered
// writes put under an index key k with start <= k <= end (nil: open), so
// a range or LIKE lookup inside a transaction adds the rows it wrote in
// that range instead of every row it wrote: a transaction that ran one
// range lookup per INSERT cost O(rows written) per lookup.
func (ts *catalogTxnState) pendingIndexRangeRows(idxName string, start, end []byte) []string {
	o := ts.syncPendingIndexOverlay()
	var out []string
	if ts.spill != nil {
		ts.spill.eachSpilledIndexOp(idxName, start, end, func(_ string, put bool, rowKey []byte) bool {
			if put {
				out = append(out, string(rowKey))
			}
			return true
		})
	}
	set := o.keys[idxName]
	if set == nil {
		return out
	}
	set.forRange(start, end, func(k string) {
		out = append(out, o.rows[idxName][k]...)
	})
	return out
}

// pendingTreeRangeKeys returns the keys k with start <= k <= end (nil:
// open) the transaction's buffered writes wrote to tree.
func (ts *catalogTxnState) pendingTreeRangeKeys(tree string, start, end []byte) []string {
	set := ts.syncPendingIndexOverlay().trees[tree]
	var out []string
	if ts.spill != nil && ts.spill.trees[tree] {
		ts.spill.eachSpilledKeyRange(tree, start, end, func(k string) bool {
			out = append(out, k)
			return true
		})
	}
	if set == nil {
		return out
	}
	set.forRange(start, end, func(k string) { out = append(out, k) })
	return out
}

// pendingIndexKeyState is the net effect of the transaction's buffered
// writes on one index key: 1 put last, -1 deleted last, 0 untouched. It
// replaced a scan of every buffered write per call, which made each
// INSERT into a table with a unique index cost O(rows written).
func (ts *catalogTxnState) pendingIndexKeyState(idxName, key string) int {
	if st := ts.syncPendingIndexOverlay().state[idxName][key]; st != 0 || ts.spill == nil {
		return int(st)
	}
	st, _ := ts.spill.spilledIndexState(idxName, key)
	return st
}

// syncPendingIndexOverlay brings the overlay up to date with
// ts.pendingWrites and returns it.
func (ts *catalogTxnState) syncPendingIndexOverlay() *pendingIndexOverlay {
	o := &ts.pendingIdx
	if o.upTo > ts.pendingLen() {
		*o = pendingIndexOverlay{} // truncated without a reset
	}
	if n := ts.spilledN(); o.upTo < n {
		o.upTo = n // the spilled writes have their own overlay (catalog_pending_spill.go)
	}
	for ; o.upTo < ts.pendingLen(); o.upTo++ {
		pw := ts.pendingAt(o.upTo)
		if o.trees == nil {
			o.trees = make(map[string]*pendingKeySet)
		}
		set := o.trees[pw.TreeName]
		if set == nil {
			set = &pendingKeySet{}
			o.trees[pw.TreeName] = set
		}
		set.insert(pw.Key)
		for _, u := range pw.IndexUpdates {
			if o.state == nil {
				o.state = make(map[string]map[string]int8)
				o.rows = make(map[string]map[string][]string)
				o.keys = make(map[string]*pendingKeySet)
			}
			st := o.state[u.IndexName]
			if st == nil {
				st = make(map[string]int8)
				o.state[u.IndexName] = st
			}
			if u.IsDelete {
				st[u.Key] = -1
				continue
			}
			if st[u.Key] != 1 {
				set := o.keys[u.IndexName]
				if set == nil {
					set = &pendingKeySet{}
					o.keys[u.IndexName] = set
				}
				set.insert(u.Key)
			}
			st[u.Key] = 1
			if o.listed == nil {
				o.listed = make(map[string]map[string]struct{})
			}
			seen := o.listed[u.IndexName]
			if seen == nil {
				seen = make(map[string]struct{})
				o.listed[u.IndexName] = seen
			}
			pair := u.Key + "\xff\xff" + pw.Key
			if _, dup := seen[pair]; dup {
				continue
			}
			seen[pair] = struct{}{}
			m := o.rows[u.IndexName]
			if m == nil {
				m = make(map[string][]string)
				o.rows[u.IndexName] = m
			}
			// A key is the first column's value, then (composite and
			// non-unique indexes) more parts after NUL separators; a lookup
			// names the first column's value. Record every NUL-delimited
			// prefix, so a value that itself holds a NUL is found too.
			m[u.Key] = append(m[u.Key], pw.Key)
			for i := strings.IndexByte(u.Key, 0); i >= 0; {
				prefix := u.Key[:i]
				m[prefix] = append(m[prefix], pw.Key)
				next := strings.IndexByte(u.Key[i+1:], 0)
				if next < 0 {
					break
				}
				i += 1 + next
			}
		}
	}
	return o
}

// resetPendingIndexOverlay drops the overlay; the next lookup rebuilds it.
func (ts *catalogTxnState) resetPendingIndexOverlay() {
	ts.pendingIdx = pendingIndexOverlay{}
}

// pendingKeySet is an insert-only sorted set of strings held in sorted
// chunks of at most 2*pendingKeyChunk keys (as btree's keyOrder), so an
// insert costs O(chunk) whatever the set's size.
type pendingKeySet struct {
	chunks [][]string
}

const pendingKeyChunk = 256

// chunkFor returns the first chunk whose last key is >= key, or
// len(s.chunks).
func (s *pendingKeySet) chunkFor(key string) int {
	return sort.Search(len(s.chunks), func(i int) bool {
		c := s.chunks[i]
		return c[len(c)-1] >= key
	})
}

func (s *pendingKeySet) insert(key string) {
	if len(s.chunks) == 0 {
		s.chunks = [][]string{{key}}
		return
	}
	ci := s.chunkFor(key)
	if ci == len(s.chunks) {
		ci--
	}
	c := s.chunks[ci]
	pos := sort.SearchStrings(c, key)
	if pos < len(c) && c[pos] == key {
		return
	}
	c = append(c, "")
	copy(c[pos+1:], c[pos:])
	c[pos] = key
	if len(c) <= 2*pendingKeyChunk {
		s.chunks[ci] = c
		return
	}
	left := append([]string(nil), c[:pendingKeyChunk]...)
	right := append([]string(nil), c[pendingKeyChunk:]...)
	s.chunks = append(s.chunks, nil)
	copy(s.chunks[ci+2:], s.chunks[ci+1:])
	s.chunks[ci] = left
	s.chunks[ci+1] = right
}

// forRange calls fn for each key k with start <= k <= end in order; a nil
// bound is open.
func (s *pendingKeySet) forRange(start, end []byte, fn func(string)) {
	ci, pos := 0, 0
	if start != nil {
		st := string(start)
		ci = s.chunkFor(st)
		if ci < len(s.chunks) {
			pos = sort.SearchStrings(s.chunks[ci], st)
		}
	}
	endStr := string(end)
	for ; ci < len(s.chunks); ci++ {
		for _, k := range s.chunks[ci][pos:] {
			if end != nil && k > endStr {
				return
			}
			fn(k)
		}
		pos = 0
	}
}
