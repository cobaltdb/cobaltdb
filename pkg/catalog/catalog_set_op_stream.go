package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// Streamed INTERSECT and EXCEPT of derived results. executeCTEUnion held
// both sides' rows and a key string per right row and per row passed:
// SELECT COUNT(*) FROM (SELECT k FROM t INTERSECT SELECT id FROM t) x
// over 1M rows peaked at 360 MB. eachSetOpBatch holds instead
//
//   - the left side's rows, in memory up to unionSpillBytes and then in a
//     scratch file (unionHold, through unionMerge, which settles the
//     text/number conversions as for UNION);
//   - the right side's distinct keys with a count each (keyDedupe: a
//     64-bit hash per key in memory, the keys in a scratch file past the
//     budget), the right rows themselves never.
//
// The left rows then go out in their order, each looked up by its key:
// INTERSECT passes a row whose key the right side has, using up one
// right copy for ALL and the key for the distinct form; EXCEPT ALL
// passes a row once the right copies of its key are used up, and EXCEPT
// a row whose key neither side met before (a passed row's key enters the
// set). That is the held pass's result, row for row.

// eachSetOpBatch passes the rows of stmt, an INTERSECT or EXCEPT [ALL], to
// fn a batch at a time with the left side's columns; fn is called at
// least once.
func (c *Catalog) eachSetOpBatch(stmt *query.UnionStmt, args []interface{}, fn batchFunc) error {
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
	err = m.eachLeft(func(row []interface{}) error {
		k, h := keys.rowKey(row)
		i, err := keys.find(k, h)
		if err != nil {
			return err
		}
		keep := false
		switch {
		case stmt.Op == query.SetOpIntersect:
			if i >= 0 && counts[i] > 0 {
				keep = true
				if stmt.All {
					counts[i]--
				} else {
					counts[i] = 0
				}
			}
		case stmt.All:
			if i >= 0 && counts[i] > 0 {
				counts[i]--
			} else {
				keep = true
			}
		case i < 0:
			keep = true
			if _, err := keys.insert(k, h); err != nil {
				return err
			}
			counts = append(counts, 0)
		}
		if !keep {
			return nil
		}
		batch = append(batch, row)
		if len(batch) < rowStreamBatch {
			return nil
		}
		called = true
		err = fn(cols, batch)
		batch = batch[:0]
		return err
	})
	if err != nil {
		return err
	}
	if len(batch) > 0 || !called {
		return fn(cols, batch)
	}
	return nil
}
