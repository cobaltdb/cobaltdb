package catalog

import (
	"errors"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed derived results. A query over a derived table (or a view
// evaluated as one) held the derived table's whole result before the
// outer query read it: the pagination count ORMs send, SELECT COUNT(*)
// FROM (SELECT ...) d, over 1M rows held all of them. When the outer
// query reads each derived row on its own (no HAVING, DISTINCT, ORDER BY,
// windows or joins), the derived statement runs with a row sink bound
// (catalog_row_stream.go) and each batch goes through the outer query as
// it comes:
//
//   - an outer query with plain COUNT/SUM/AVG/MIN/MAX items, grouped or
//     not, folds the batch's rows passing its WHERE into its groups
//     (catalog_derived_aggregate.go);
//   - an outer query without aggregates projects the batch
//     (applyOuterQuery on it), and its rows go to the outer statement's
//     own sink when one is bound (a client's through a scratch-file spool,
//     as joins do, sinkTarget), else are kept detached; OFFSET and LIMIT
//     are applied across batches, and LIMIT stops the derived statement.
//
// A derived statement the sink does not serve (grouped, a set operation)
// returns its rows, which go through the outer query as one batch.

var derivedStreamOff atomic.Bool

// derivedBatches counts the derived batches a row sink passed to an outer
// query (DerivedStreamedBatches, for tests).
var derivedBatches atomic.Int64

// DerivedStreamedBatches returns how many batches of derived rows outer
// queries have read from a row sink so far.
func DerivedStreamedBatches() int64 { return derivedBatches.Load() }

// SetDerivedStreaming turns streamed derived results on (the default) or
// off, for tests comparing them with held results; it returns a function
// restoring the previous setting.
func SetDerivedStreaming(on bool) func() {
	prev := !derivedStreamOff.Swap(!on)
	return func() { derivedStreamOff.Store(!prev) }
}

type outerStreamKind int

const (
	outerHeld      outerStreamKind = iota // the derived rows are held
	outerProject                          // rows projected one by one
	outerAggregate                        // aggregates folded row by row (catalog_derived_aggregate.go)
)

// errDerivedEnough stops a derived statement once the outer LIMIT is met.
var errDerivedEnough = errors.New("outer LIMIT reached")

// outerStreamShape tells how stmt, an outer query over one derived
// result, can read that result.
func outerStreamShape(stmt *query.SelectStmt) outerStreamKind {
	if derivedStreamOff.Load() || len(stmt.Joins) > 0 || stmt.Having != nil ||
		stmt.Distinct || len(stmt.OrderBy) > 0 || stmt.Rollup || len(stmt.Columns) == 0 {
		return outerHeld
	}
	aggregates := false
	for _, col := range stmt.Columns {
		if query.ExprContainsWindow(col) {
			return outerHeld
		}
		if exprHasAggregate(col) {
			if outerFoldCall(col) == nil {
				return outerHeld
			}
			aggregates = true
		} else if _, star := col.(*query.StarExpr); star {
			if aggregates || len(stmt.GroupBy) > 0 {
				return outerHeld
			}
		}
	}
	if !aggregates && len(stmt.GroupBy) == 0 {
		return outerProject
	}
	for _, col := range stmt.Columns {
		if _, star := col.(*query.StarExpr); star {
			return outerHeld
		}
	}
	return outerAggregate
}

// batchFunc takes a derived result's rows a batch at a time, with its
// column names.
type batchFunc func(cols []string, rows [][]interface{}) error

// eachSelectBatch runs sel, nested, passing its rows to fn a batch at a
// time when a row sink serves it, else all at once; fn is called at least
// once.
func (c *Catalog) eachSelectBatch(sel *query.SelectStmt, args []interface{}, fn batchFunc) error {
	called := false
	unbind := BindRowSink(sel, func(cols []string, rows [][]interface{}) error {
		called = true
		derivedBatches.Add(1)
		return fn(cols, rows)
	})
	cols, rows, err := c.selectBlock(sel, args)
	unbind()
	if err != nil || called {
		return err
	}
	return fn(cols, rows)
}

// eachDerivedBatch is eachSelectBatch for ref's derived table, its
// columns named as executeDerivedTable names them.
func (c *Catalog) eachDerivedBatch(ref *query.TableRef, args []interface{}, fn batchFunc) error {
	var named query.Statement = ref.Subquery
	sel := ref.Subquery
	if ref.SubqueryStmt != nil {
		named = ref.SubqueryStmt
		sel, _ = ref.SubqueryStmt.(*query.SelectStmt)
	}
	checked := false
	nameColumns := func(cols []string) ([]string, error) {
		cols = derivedColumnNames(named, cols)
		if !checked {
			checked = true
			if err := duplicateDerivedColumn(ref, cols); err != nil {
				return nil, err
			}
		}
		return cols, nil
	}
	if u, ok := ref.SubqueryStmt.(*query.UnionStmt); ok && unionStreamable(u) {
		return c.eachUnionBatch(u, args, func(cols []string, rows [][]interface{}) error {
			cols, err := nameColumns(cols)
			if err != nil {
				return err
			}
			return fn(cols, rows)
		})
	}
	if sel == nil {
		cols, rows, err := c.executeDerivedTable(ref, args)
		if err != nil {
			return err
		}
		return fn(cols, rows)
	}
	block, done := withoutIgnoredOrder(sel)
	defer done()
	return c.eachSelectBatch(block, args, func(cols []string, rows [][]interface{}) error {
		cols, err := nameColumns(cols)
		if err != nil {
			return err
		}
		return fn(cols, rows)
	})
}

// streamOuterQuery runs stmt, an outer query over the derived result run
// passes in batches, when its shape allows (handled false otherwise:
// nothing ran). b is the sink bound for stmt, if any, and direct tells
// whether it may be called with the catalog lock held. innerErr is the
// derived statement's own error; err is the outer query's.
func (cat *Catalog) streamOuterQuery(stmt *query.SelectStmt, args []interface{}, collations []string, b *rowSinkBinding, direct bool, run func(batchFunc) error) (cols []string, rows [][]interface{}, handled bool, innerErr, err error) {
	kind := outerStreamShape(stmt)
	if kind == outerHeld {
		return nil, nil, false, nil, nil
	}
	var outerErr error
	var fn batchFunc
	var finish func() error
	if kind == outerAggregate {
		var folder *outerFolder
		fn = func(viewCols []string, batch [][]interface{}) error {
			if folder == nil {
				columns, err := outerQueryColumns(stmt, viewCols, collations)
				if err != nil {
					return err
				}
				folder = cat.newOuterFolder(stmt, columns, args)
			}
			for _, row := range batch {
				if stmt.Where != nil {
					matched, err := evaluateWhere(cat, row, folder.columns, stmt.Where, args)
					if err != nil {
						return err
					}
					if !matched {
						continue
					}
				}
				folder.add(row)
			}
			return nil
		}
		finish = func() error {
			cols = outerAggregateColumnNames(stmt)
			if folder != nil {
				rows = folder.rows()
			}
			return nil
		}
	} else {
		bare := *stmt
		bare.Limit, bare.Offset = nil, nil
		var stream *rowStream
		var spool *rowSpool
		defer func() {
			if spool == nil {
				return
			}
			if err != nil || innerErr != nil {
				spool.close()
				return
			}
			b.spool = spool // replayed by Select once the lock is released
		}()
		fn = func(viewCols []string, batch [][]interface{}) error {
			pc, pr, err := cat.applyOuterQuery(&bare, viewCols, batch, args, collations)
			if err != nil {
				return err
			}
			if stream == nil {
				cols = pc
				var target RowSink = func(_ []string, kept [][]interface{}) error {
					for _, r := range kept {
						rows = append(rows, detachRow(r, nil))
					}
					return nil
				}
				if b != nil {
					sink, sp, ok, err := cat.sinkTarget(b, direct, pc)
					if err != nil {
						return err
					}
					if ok {
						target, spool = sink, sp
					}
				}
				stream = cat.newRowStream(target, pc, stmt, args)
			}
			for _, r := range pr {
				stop, err := stream.add(r)
				if err != nil {
					return err
				}
				if stop {
					return errDerivedEnough
				}
			}
			return nil
		}
		finish = func() error {
			if stream == nil {
				return nil
			}
			return stream.flush()
		}
	}
	innerErr = run(func(viewCols []string, batch [][]interface{}) error {
		if e := fn(viewCols, batch); e != nil {
			outerErr = e
			return e
		}
		return nil
	})
	switch {
	case outerErr != nil && !errors.Is(outerErr, errDerivedEnough):
		return nil, nil, true, nil, outerErr
	case outerErr == nil && innerErr != nil:
		return nil, nil, true, innerErr, nil
	}
	innerErr = nil
	if err = finish(); err != nil {
		return nil, nil, true, nil, err
	}
	return cols, rows, true, nil, nil
}
