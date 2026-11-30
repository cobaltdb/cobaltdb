package engine

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// distinctSetOpRows keeps the same rows, in the same order, as keeping
// the first row of each normalizeRowKey of the folded row.
func TestDistinctSetOpRowsMatchesKeyedDedupe(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	values := []interface{}{nil, int64(1), "1", 1.0, int64(2), "a", "A", "b", float64(2.5), "2.5", true, uint64(3)}
	side := func(n int) [][]interface{} {
		rows := make([][]interface{}, n)
		for i := range rows {
			rows[i] = []interface{}{values[r.Intn(len(values))], values[r.Intn(len(values))]}
		}
		return rows
	}
	// Folded columns are covered by the set operation collation tests.
	for _, folds := range []catalog.RowFolds{nil} {
		left, right := side(3000), side(3000)
		var want [][]interface{}
		seen := map[string]bool{}
		for _, rows := range [][][]interface{}{left, right} {
			for _, row := range rows {
				k := normalizeRowKey(catalog.FoldRowForCompare(row, folds))
				if !seen[k] {
					seen[k] = true
					want = append(want, row)
				}
			}
		}
		got := distinctSetOpRows(folds, left, right)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("folds %v: %d rows, want %d:\n%v\n%v", folds, len(got), len(want), got, want)
		}
	}
	if distinctSetOpRows(nil, nil, nil) != nil {
		t.Fatal("no rows gave a non-nil result")
	}
}
