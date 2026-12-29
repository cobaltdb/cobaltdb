package catalog

import (
	"slices"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed INTERSECT and EXCEPT of derived results. executeCTEUnion held
// both sides' rows and a key string per right row and per row passed:
// SELECT COUNT(*) FROM (SELECT k FROM t INTERSECT SELECT id FROM t) x
// over 1M rows peaked at 360 MB. eachSetOpBatch holds instead
//
//   - the left side's rows, in memory up to unionSpillBytes and then in a
//     scratch file (unionHold, through unionMerge, which settles the
//     text/number conversions as for UNION);
//   - the right side's distinct keys with a count each (keyDedupe: 32
//     hash bits per key in memory, the keys in a scratch file past
//     keyLogMemBytes), the right rows themselves never.
//
// The left rows then go out in their order, each looked up by its key:
// INTERSECT passes a row whose key the right side has, using the key up,
// and EXCEPT a row whose key neither side met before (a passed row's key
// enters the set).
//
// The ALL forms go out as MySQL 8.4 gives them: one entry per distinct
// left key, in the order the keys first appear, its first row repeated
// min(left, right) times for INTERSECT ALL and left - right times for
// EXCEPT ALL. Left rows 5, 3, 5, 7 INTERSECT ALL right rows 5, 5, 3
// are 5, 5, 3, not 5, 3, 5; and under a case-insensitive collation
// every copy is spelled like the key's first row. Only the first row of
// each left key is held then (allCounts), not every left row.

// eachSetOpBatch passes the rows of stmt, an INTERSECT or EXCEPT [ALL], to
// fn a batch at a time with the left side's columns; fn is called at
// least once.
func (c *Catalog) eachSetOpBatch(stmt *query.UnionStmt, args []interface{}, fn batchFunc) error {
	c.noteSetOpRoot(stmt)
	keys := newKeyDedupe(c, c.setOpFolds(stmt))
	defer keys.close()
	var counts []int64 // per key: the right copies not used up
	right := func(row []interface{}) error {
		k, h := keys.rowKey(row)
		i, err := keys.find(k, h)
		if err != nil {
			return err
		}
		if i < 0 {
			_, err = keys.insert(k, h)
			counts = append(counts, 1)
			return err
		}
		if stmt.All {
			counts[i]++
		}
		return nil
	}
	var cols []string
	hold := &unionHold{c: c, spill: true}
	defer hold.close()
	m, err := c.mergeSides(stmt, args, &cols, hold, nil, right)
	if err != nil {
		return err
	}
	var batch [][]interface{}
	called := false
	emit := func(row []interface{}) error {
		batch = append(batch, row)
		if len(batch) < rowStreamBatch {
			return nil
		}
		called = true
		err := fn(cols, batch)
		batch = batch[:0]
		return err
	}
	if stmt.All {
		err = c.allCounts(m, keys, counts, stmt.Op == query.SetOpIntersect, emit)
	} else {
		err = m.eachLeft(func(row []interface{}) error {
			k, h := keys.rowKey(row)
			i, err := keys.find(k, h)
			if err != nil {
				return err
			}
			switch {
			case stmt.Op == query.SetOpIntersect:
				if i < 0 || counts[i] == 0 {
					return nil
				}
				counts[i] = 0
			case i >= 0:
				return nil
			default:
				if _, err := keys.insert(k, h); err != nil {
					return err
				}
				counts = append(counts, 0)
			}
			return emit(row)
		})
	}
	if err != nil {
		return err
	}
	if len(batch) > 0 || !called {
		return fn(cols, batch)
	}
	return nil
}

// allCounts passes the rows of an INTERSECT ALL (intersect) or EXCEPT
// ALL to emit: the left side's distinct keys in first-appearance order,
// each key's first row repeated min(left, right) or left - right times,
// right being counts of the key's entry in rightKeys.
func (c *Catalog) allCounts(m *unionMerge, rightKeys *keyDedupe, counts []int64, intersect bool, emit func([]interface{}) error) error {
	left := newKeyDedupe(c, rightKeys.folds)
	defer left.close()
	first := &unionHold{c: c, spill: true}
	defer first.close()
	var leftCount []int64
	var rightAt []int // per left key: its right key, or -1
	err := m.eachLeft(func(row []interface{}) error {
		k, h := left.rowKey(row)
		i, err := left.find(k, h)
		if err != nil || i >= 0 {
			if i >= 0 {
				leftCount[i]++
			}
			return err
		}
		r, err := rightKeys.find(k, h)
		if err != nil {
			return err
		}
		if intersect && r < 0 {
			r = -2 // never passes: not held
		}
		if _, err := left.insert(k, h); err != nil {
			return err
		}
		leftCount = append(leftCount, 1)
		rightAt = append(rightAt, r)
		if r == -2 {
			return nil
		}
		return first.add(row)
	})
	if err != nil {
		return err
	}
	i := 0
	return first.each(func(row []interface{}) error {
		for rightAt[i] == -2 {
			i++
		}
		n := leftCount[i]
		if r := rightAt[i]; r >= 0 {
			if intersect {
				n = minInt64(n, counts[r])
			} else {
				n -= counts[r]
			}
		}
		i++
		for j := int64(0); j < n; j++ {
			if j > 0 {
				row = slices.Clone(row)
			}
			if err := emit(row); err != nil {
				return err
			}
		}
		return nil
	})
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
