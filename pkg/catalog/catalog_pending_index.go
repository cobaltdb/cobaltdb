package catalog

import "strings"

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
	upTo  int                            // ts.pendingWrites[:upTo] are indexed
}

// pendingIndexRows returns the row keys the transaction's buffered writes
// put under valueKey in index idxName.
func (ts *catalogTxnState) pendingIndexRows(idxName, valueKey string) []string {
	return ts.syncPendingIndexOverlay().rows[idxName][valueKey]
}

// pendingIndexKeyState is the net effect of the transaction's buffered
// writes on one index key: 1 put last, -1 deleted last, 0 untouched. It
// replaced a scan of every buffered write per call, which made each
// INSERT into a table with a unique index cost O(rows written).
func (ts *catalogTxnState) pendingIndexKeyState(idxName, key string) int {
	return int(ts.syncPendingIndexOverlay().state[idxName][key])
}

// syncPendingIndexOverlay brings the overlay up to date with
// ts.pendingWrites and returns it.
func (ts *catalogTxnState) syncPendingIndexOverlay() *pendingIndexOverlay {
	o := &ts.pendingIdx
	if o.upTo > len(ts.pendingWrites) {
		*o = pendingIndexOverlay{} // truncated without a reset
	}
	for ; o.upTo < len(ts.pendingWrites); o.upTo++ {
		pw := ts.pendingWrites[o.upTo]
		for _, u := range pw.IndexUpdates {
			if o.state == nil {
				o.state = make(map[string]map[string]int8)
				o.rows = make(map[string]map[string][]string)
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
			st[u.Key] = 1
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
