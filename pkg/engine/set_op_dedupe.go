package engine

import (
	"hash/maphash"
	"slices"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// UNION (distinct) of top-level SELECTs kept a key string per row in a
// map, next to both sides' rows and a combined copy of them: SELECT *
// FROM t UNION SELECT * FROM t over 1M rows peaked at 2.4 GB.
// distinctSetOpRows keeps the first of equal rows of the sides in order,
// finding equal ones through 64-bit hashes of their keys (a candidate's
// key is computed again to confirm), with no key strings kept.

var setOpHashSeed = maphash.MakeSeed()

func distinctSetOpRows(folds catalog.RowFolds, sides ...[][]interface{}) [][]interface{} {
	n := 0
	for _, s := range sides {
		n += len(s)
	}
	key := func(row []interface{}) string {
		return normalizeRowKey(catalog.FoldRowForCompare(row, folds))
	}
	out := make([][]interface{}, 0, min(n, 1<<16))
	head := make(map[uint64]int32)
	var next []int32
	for _, rows := range sides {
		for _, row := range rows {
			k := key(row)
			h := maphash.String(setOpHashSeed, k)
			first := head[h]
			dup := false
			for i := first; i != 0; i = next[i-1] {
				if key(out[i-1]) == k {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			out = append(out, row)
			next = append(next, first)
			head[h] = int32(len(out)) // #nosec G115 -- results are far below 2^31 rows
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// allSetOpRows is INTERSECT ALL (intersect) or EXCEPT ALL of left and the
// right side's key counts, as MySQL 8.4 gives it: one entry per distinct
// left key, in the order the keys first appear, its first row repeated
// min(left, right) or left - right times. Left 5, 3, 5, 7 INTERSECT ALL
// right 5, 5, 3 is 5, 5, 3; under a case-insensitive collation every copy
// is spelled like the key's first row.
func allSetOpRows(left [][]interface{}, right map[string]int, folds catalog.RowFolds, intersect bool) [][]interface{} {
	type entry struct {
		row []interface{}
		n   int
	}
	var keys []string
	at := map[string]*entry{}
	for _, row := range left {
		key := normalizeRowKey(catalog.FoldRowForCompare(row, folds))
		if e := at[key]; e != nil {
			e.n++
			continue
		}
		at[key] = &entry{row: row, n: 1}
		keys = append(keys, key)
	}
	var out [][]interface{}
	for _, key := range keys {
		e := at[key]
		n := e.n
		if intersect {
			n = min(n, right[key])
		} else {
			n -= right[key]
		}
		for j := 0; j < n; j++ {
			if j == 0 {
				out = append(out, e.row)
			} else {
				out = append(out, slices.Clone(e.row))
			}
		}
	}
	return out
}
