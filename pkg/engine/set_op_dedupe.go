package engine

import (
	"hash/maphash"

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
