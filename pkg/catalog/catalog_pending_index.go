package catalog

import "strings"

// pendingIndexOverlay maps, for the transaction's buffered writes, each
// index name and value key to the row keys whose buffered index updates
// put that value. Index trees learn a transaction's rows only at COMMIT,
// so a point lookup inside the transaction adds these keys
// (useIndexForExactMatch) instead of every key the transaction wrote.
//
// It is built incrementally from ts.pendingWrites, which only grows by
// append between truncations; every truncation rebuilds the pending-write
// map (rebuildPendingWriteMap) or drops it, and both reset the overlay.
// Entries are never removed when a later write changes a row: a stale key
// only makes the candidates a larger superset, and callers evaluate the
// WHERE on every candidate read through the pending writes.
type pendingIndexOverlay struct {
	rows map[string]map[string][]string // index -> value key -> row keys
	upTo int                            // ts.pendingWrites[:upTo] are indexed
}

// pendingIndexRows returns the row keys the transaction's buffered writes
// put under valueKey in index idxName.
func (ts *catalogTxnState) pendingIndexRows(idxName, valueKey string) []string {
	o := &ts.pendingIdx
	if o.upTo > len(ts.pendingWrites) {
		*o = pendingIndexOverlay{} // truncated without a reset
	}
	for ; o.upTo < len(ts.pendingWrites); o.upTo++ {
		pw := ts.pendingWrites[o.upTo]
		for _, u := range pw.IndexUpdates {
			if u.IsDelete {
				continue
			}
			if o.rows == nil {
				o.rows = make(map[string]map[string][]string)
			}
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
	return o.rows[idxName][valueKey]
}

// resetPendingIndexOverlay drops the overlay; the next lookup rebuilds it.
func (ts *catalogTxnState) resetPendingIndexOverlay() {
	ts.pendingIdx = pendingIndexOverlay{}
}
