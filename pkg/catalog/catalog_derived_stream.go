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
// query reads each derived row on its own (no GROUP BY, HAVING, DISTINCT,
// ORDER BY, windows or joins), the derived statement runs with a row
// sink bound (catalog_row_stream.go) and each batch goes through the
// outer query as it comes:
//
//   - an outer query whose items are all COUNT aggregates counts the
//     batch's rows passing its WHERE;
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
	outerHeld    outerStreamKind = iota // the derived rows are held
	outerProject                        // rows projected one by one
	outerCount                          // COUNT aggregates only
)

// errDerivedEnough stops a derived statement once the outer LIMIT is met.
var errDerivedEnough = errors.New("outer LIMIT reached")

// outerStreamShape tells how stmt, an outer query over one derived
// result, can read that result.
func outerStreamShape(stmt *query.SelectStmt) outerStreamKind {
	if derivedStreamOff.Load() || len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil ||
		stmt.Distinct || len(stmt.OrderBy) > 0 || stmt.Rollup || len(stmt.Columns) == 0 {
		return outerHeld
	}
	aggregates := false
	for _, col := range stmt.Columns {
		if query.ExprContainsWindow(col) {
			return outerHeld
		}
		if exprHasAggregate(col) {
			aggregates = true
		}
	}
	if !aggregates {
		return outerProject
	}
	if stmt.Limit != nil || stmt.Offset != nil {
		return outerHeld
	}
	for _, col := range stmt.Columns {
		if countCall(col) == nil {
			return outerHeld
		}
	}
	return outerCount
}

// countCall returns col's COUNT call when col is one (aliased or not),
// without DISTINCT or FILTER and over an argument free of aggregates.
func countCall(col query.Expression) *query.FunctionCall {
	if ae, ok := col.(*query.AliasExpr); ok {
		col = ae.Expr
	}
	fc, ok := col.(*query.FunctionCall)
	if !ok || !isAggregateCall(fc) || toUpperFast(fc.Name) != "COUNT" || fc.Distinct || fc.Filter != nil || len(fc.Args) > 1 {
		return nil
	}
	if len(fc.Args) == 1 && exprHasAggregate(fc.Args[0]) {
		return nil
	}
	return fc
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
	cols, rows, err := c.selectLocked(sel, args)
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
	if u, ok := ref.SubqueryStmt.(*query.UnionStmt); ok && unionStreamable(u) {
		return c.eachUnionBatch(u, args, func(cols []string, rows [][]interface{}) error {
			return fn(derivedColumnNames(named, cols), rows)
		})
	}
	if sel == nil {
		cols, rows, err := c.executeDerivedTable(ref, args)
		if err != nil {
			return err
		}
		return fn(cols, rows)
	}
	return c.eachSelectBatch(sel, args, func(cols []string, rows [][]interface{}) error {
		return fn(derivedColumnNames(named, cols), rows)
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
	if kind == outerCount {
		var columns []ColumnDef
		ready := false
		counts := make([]int64, len(stmt.Columns))
		calls := make([]*query.FunctionCall, len(stmt.Columns))
		for i, col := range stmt.Columns {
			calls[i] = countCall(col)
		}
		fn = func(viewCols []string, batch [][]interface{}) error {
			if !ready {
				var err error
				if columns, err = outerQueryColumns(stmt, viewCols, collations); err != nil {
					return err
				}
				ready = true
			}
			for _, row := range batch {
				if stmt.Where != nil {
					matched, err := evaluateWhere(cat, row, columns, stmt.Where, args)
					if err != nil {
						return err
					}
					if !matched {
						continue
					}
				}
				for i, fc := range calls {
					// As computeViewAggregateValue counts.
					if len(fc.Args) > 0 {
						if _, star := fc.Args[0].(*query.StarExpr); !star {
							if v, err := evaluateExpression(cat, row, columns, fc.Args[0], args); err != nil || v == nil {
								continue
							}
						}
					}
					counts[i]++
				}
			}
			return nil
		}
		finish = func() error {
			cols = make([]string, len(stmt.Columns))
			row := make([]interface{}, len(stmt.Columns))
			for i, col := range stmt.Columns {
				// As applyOuterQueryAggregates names them.
				if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
					cols[i] = ae.Alias
				} else if _, star := firstArg(calls[i]).(*query.StarExpr); len(calls[i].Args) > 0 && !star {
					cols[i] = "COUNT()"
				} else {
					cols[i] = "COUNT(*)"
				}
				row[i] = counts[i]
			}
			rows = [][]interface{}{row}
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
