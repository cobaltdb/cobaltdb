package catalog

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// REPLACE inside a transaction.
//
// The REPLACE conflict handler deletes the conflicting row straight from the
// shared B-tree, so inside an explicit transaction a concurrent reader saw
// the replacement before COMMIT (and the old value again after ROLLBACK).
// REPLACE is defined as "delete every row that conflicts on the primary key
// or a UNIQUE constraint, then insert", so in buffered mode it is executed as
// exactly that: a DELETE and a plain INSERT per row, both of which go
// through the pending-write buffer and stay invisible until COMMIT.

// replaceKeySet is a key a REPLACE row can conflict on: its columns, and
// for a unique index whose keys hold column prefixes the index, whose
// holder is the row with the same key, not the same values.
type replaceKeySet struct {
	cols []string
	idx  *IndexDef
}

// replaceKeySets returns the keys a REPLACE row can conflict on: the
// primary key, each UNIQUE column, and each unique index. Callers hold c.mu.
func (c *Catalog) replaceKeySetsLocked(table *TableDef) []replaceKeySet {
	var sets []replaceKeySet
	if len(table.PrimaryKey) > 0 {
		sets = append(sets, replaceKeySet{cols: table.PrimaryKey})
	}
	for _, col := range table.Columns {
		// Each column of a composite primary key is flagged PrimaryKey
		// too, but it is no key on its own: taking it as one deleted every
		// row sharing its value (REPLACE INTO t (a, b) VALUES (1, 3)
		// removed (1, 1) and (1, 2); PrestaShop's ps_access lost most of
		// its rows).
		if col.Unique || (col.PrimaryKey && len(table.PrimaryKey) <= 1) {
			sets = append(sets, replaceKeySet{cols: []string{col.Name}})
		}
	}
	var unique []*IndexDef
	for _, idx := range c.indexes {
		if idx != nil && idx.Unique && strings.EqualFold(idx.TableName, table.Name) && len(idx.Columns) > 0 {
			unique = append(unique, idx)
		}
	}
	// In MySQL's key order: REPLACE meets the conflicts key by key and
	// deletes each holder in that order (its DELETE triggers fire so).
	sortTableIndexes(table, unique)
	for _, idx := range unique {
		set := replaceKeySet{cols: idx.Columns}
		if idx.prefixKeyed() {
			set.idx = cloneIndexDef(idx)
		}
		sets = append(sets, set)
	}
	return sets
}

// canBufferReplace reports whether stmt can run through insertReplaceBuffered:
// a VALUES or SELECT REPLACE, with or without RETURNING. (The SELECT form
// and RETURNING used to keep the direct path, visible before COMMIT.)
func canBufferReplace(stmt *query.InsertStmt) bool {
	return stmt.ConflictAction == query.ConflictReplace && stmt.OnConflict == nil &&
		(stmt.Select != nil || len(stmt.Values) > 0)
}

// insertReplaceBuffered runs a VALUES REPLACE row by row as a buffered DELETE
// of the conflicting rows followed by a buffered INSERT. Row by row, so a later
// row replaces an earlier row of the same statement, as in MySQL. The caller
// must not hold c.mu. Returns (lastInsertID, rows affected): deleted plus
// inserted rows, as MySQL counts a REPLACE. reservation follows the
// AUTO_INCREMENT values the statement reserves (its rows are inserted one
// at a time).
//
// With BEFORE INSERT triggers (afterTriggers) a row's conflicts are those
// of the row its triggers leave, as MySQL's REPLACE fires them before it
// tries the insert: the holders are deleted from the INSERT once its
// triggers ran (withReplaceConflicts), not before from the written values.
func (c *Catalog) insertReplaceBuffered(ctx context.Context, stmt *query.InsertStmt, args []interface{}, table *TableDef, keySets []replaceKeySet, reservation *ignoredAutoIncrements, afterTriggers bool) (_, _ int64, retErr error) {
	defer func() { reservation.finish(retErr) }()
	if records := claimInsertRecords(ctx, stmt); records != nil {
		records.N = int64(len(stmt.Values)) // its rows' INSERTs do not count
	}
	columns := stmt.Columns
	if len(columns) == 0 {
		columns = make([]string, len(table.Columns))
		for i, col := range table.Columns {
			columns[i] = col.Name
		}
	}
	pos := make(map[string]int, len(columns))
	for i, name := range columns {
		pos[strings.ToLower(name)] = i
	}

	// Each row's DELETE and INSERT report into a private capture; the
	// statement's RETURNING result is every inserted row's, stored once.
	var returningRows [][]interface{}
	var returningCols []string
	var lastID, inserted int64
	for _, row := range stmt.Values {
		rowCapture := &ReturningCapture{}
		rowCtx := WithReturningCapture(ctx, rowCapture)
		deleteHolders := func(dctx context.Context, pos map[string]int, row []query.Expression) error {
			// The holders are deleted key by key, PRIMARY first, as MySQL's
			// REPLACE meets them (one DELETE of all of them went in row
			// order, so DELETE triggers fired in another order).
			for _, set := range keySets {
				var where query.Expression
				if set.idx != nil {
					where = c.replacePrefixConflict(table, set.idx, pos, row, args)
				} else {
					where = replaceConflictPredicate([][]string{set.cols}, pos, row)
				}
				if where == nil {
					continue
				}
				_, deleted, err := c.Delete(dctx, &query.DeleteStmt{Table: stmt.Table, Where: where}, args)
				if err != nil {
					return err
				}
				inserted += deleted
			}
			return nil
		}
		if afterTriggers {
			rowCtx = withReplaceConflicts(rowCtx, table.Name, func(ictx context.Context, values []interface{}) error {
				full := make(map[string]int, len(table.Columns))
				exprs := make([]query.Expression, len(table.Columns))
				for i, col := range table.Columns {
					full[strings.ToLower(col.Name)] = i
					exprs[i] = replaceValueLiteral(values[i])
				}
				return deleteHolders(ictx, full, exprs)
			})
		} else if err := deleteHolders(rowCtx, pos, row); err != nil {
			c.replaceAttemptAutoIncrement(table, pos, row, args, reservation)
			return lastID, inserted, err
		}
		single := *stmt
		single.ConflictAction = query.ConflictAbort
		single.Values = [][]query.Expression{row}
		before := atomic.LoadInt64(&table.AutoIncSeq)
		id, n, err := c.Insert(rowCtx, &single, args)
		if gen := NextAutoIncrementAfter(before); atomic.LoadInt64(&table.AutoIncSeq) == autoIncrementCounterAfter(gen, AutoIncrementIncrement()) && gen != before {
			reservation.generated(gen)
		}
		if err != nil {
			return lastID, inserted, err
		}
		if n > 0 && lastID == 0 { // the first generated id, as in MySQL
			lastID = id
		}
		inserted += n
		if len(stmt.Returning) > 0 {
			rows, cols := rowCapture.Results()
			returningRows = append(returningRows, rows...)
			if cols != nil {
				returningCols = cols
			}
		}
	}
	if len(stmt.Returning) > 0 {
		c.storeReturning(ctx, returningRows, returningCols)
	}
	return lastID, inserted, nil
}

// replaceAttemptAutoIncrement uses up the AUTO_INCREMENT value of a row
// whose holders could not be deleted (a DELETE trigger refused): InnoDB's
// REPLACE tries the insert first, which takes a generated value or raises
// the counter past an explicit one, and meets the holder only then. A
// REPLACE (10, dup) failing so made the next generated id 3, not 11.
func (c *Catalog) replaceAttemptAutoIncrement(table *TableDef, pos map[string]int, row []query.Expression, args []interface{}, reservation *ignoredAutoIncrements) {
	if len(table.PrimaryKey) != 1 || nonKeyAutoIncrement(table) {
		return
	}
	col := table.GetColumnIndex(table.PrimaryKey[0])
	if col < 0 || !table.Columns[col].AutoIncrement {
		return
	}
	var given interface{}
	if i, ok := pos[strings.ToLower(table.Columns[col].Name)]; ok && i < len(row) {
		if _, isNull := row[i].(*query.NullLiteral); !isNull && !c.generatesAutoIncrement(table, table.Columns[col].Name, row[i], args) {
			v, err := evaluateExpression(c, nil, nil, row[i], args)
			if err != nil {
				return
			}
			given = v
		}
	}
	if given == nil {
		if v, err := nextAutoIncrement(table); err == nil {
			reservation.generated(v)
		}
		return
	}
	var v int64
	switch n := given.(type) {
	case int64:
		v = n
	case float64:
		v = int64(math.Round(n))
	default:
		return
	}
	v = autoIncrementRaiseTarget(v)
	for {
		cur := atomic.LoadInt64(&table.AutoIncSeq)
		if v <= cur || atomic.CompareAndSwapInt64(&table.AutoIncSeq, cur, cappedAutoIncrement(table, v)) {
			return
		}
	}
}

// replacePrefixConflict matches the row holding the key a REPLACE row
// takes in a prefix-keyed unique index (uniqueKeyMatch): the row's values
// as the INSERT stores them. nil when a key column is not given, is NULL
// or cannot be evaluated alone (the INSERT then reports it).
func (c *Catalog) replacePrefixConflict(table *TableDef, idx *IndexDef, pos map[string]int, row []query.Expression, args []interface{}) query.Expression {
	values := make(map[string]interface{}, len(idx.Columns))
	for _, name := range idx.Columns {
		i, ok := pos[strings.ToLower(name)]
		ci := table.GetColumnIndex(name)
		if !ok || i >= len(row) || ci < 0 {
			return nil
		}
		v, err := evaluateExpression(c, nil, nil, row[i], args)
		if err != nil || v == nil {
			return nil
		}
		if v, err = ColumnStoredValue(&table.Columns[ci], v); err != nil || v == nil {
			return nil
		}
		values[strings.ToLower(name)] = v
	}
	where, ok := uniqueKeyMatch(table, idx, values)
	if !ok {
		return nil
	}
	return where
}

// replaceConflictPredicate builds (k1 = v1 AND k2 = v2) OR ... over every key
// set fully supplied by row with non-NULL values (NULL never conflicts). It
// returns nil when no key set applies.
func replaceConflictPredicate(keySets [][]string, pos map[string]int, row []query.Expression) query.Expression {
	var disjuncts []query.Expression
	for _, set := range keySets {
		var conj query.Expression
		applies := true
		for _, col := range set {
			i, ok := pos[strings.ToLower(col)]
			if !ok || i >= len(row) {
				applies = false
				break
			}
			if _, isNull := row[i].(*query.NullLiteral); isNull {
				applies = false
				break
			}
			eq := &query.BinaryExpr{
				Left:     &query.Identifier{Name: col},
				Operator: query.TokenEq,
				Right:    query.CloneExpression(row[i]),
			}
			if conj == nil {
				conj = eq
			} else {
				conj = &query.BinaryExpr{Left: conj, Operator: query.TokenAnd, Right: eq}
			}
		}
		if applies && conj != nil {
			disjuncts = append(disjuncts, conj)
		}
	}
	if len(disjuncts) == 0 {
		return nil
	}
	where := disjuncts[0]
	for _, d := range disjuncts[1:] {
		where = &query.BinaryExpr{Left: where, Operator: query.TokenOr, Right: d}
	}
	return where
}

// countReplaceEvictions starts counting the rows the direct-path REPLACE on
// this goroutine removes (noteReplaceEviction); the returned function stops
// and returns the count. MySQL reports a REPLACE's affected rows as deleted
// plus inserted, so a replaced row counts twice.
func (c *Catalog) countReplaceEvictions() func() int64 {
	gid := goroutineID()
	n := new(int64)
	prev, hadPrev := c.replaceEvictions.Load(gid)
	c.replaceEvictions.Store(gid, n)
	return func() int64 {
		if hadPrev {
			c.replaceEvictions.Store(gid, prev)
		} else {
			c.replaceEvictions.Delete(gid)
		}
		return *n
	}
}

func (c *Catalog) noteReplaceEviction() {
	if p, ok := c.replaceEvictions.Load(goroutineID()); ok {
		*(p.(*int64))++
	}
}

type triggeredRowKey struct{}

// triggeredRow is an INSERT's pending observer of the row its BEFORE INSERT
// triggers leave: fn runs once, for the INSERT into table (a trigger body's
// INSERT into another table inherits the context and must not run it).
type triggeredRow struct {
	table string
	fn    func(context.Context, []interface{}) error
	done  bool
}

// WithTriggeredRow gives a one-row INSERT into table a function called
// with the row's values once its BEFORE INSERT triggers ran, before the
// row is checked and written: REPLACE deletes the rows those values
// conflict with (withReplaceConflicts), ON DUPLICATE KEY UPDATE looks the
// conflicting row up by them, as MySQL meets the conflict after the
// triggers. An error fails the INSERT.
func WithTriggeredRow(ctx context.Context, table string, fn func(context.Context, []interface{}) error) context.Context {
	return context.WithValue(ctx, triggeredRowKey{}, &triggeredRow{table: table, fn: fn})
}

// withReplaceConflicts is WithTriggeredRow for a REPLACE row.
func withReplaceConflicts(ctx context.Context, table string, fn func(context.Context, []interface{}) error) context.Context {
	return WithTriggeredRow(ctx, table, fn)
}

// replaceConflictsAfterTriggers runs ctx's WithTriggeredRow function for
// the values a BEFORE INSERT trigger left in a row of table, if any.
func replaceConflictsAfterTriggers(ctx context.Context, table string, values []interface{}) error {
	if ctx == nil {
		return nil
	}
	rc, _ := ctx.Value(triggeredRowKey{}).(*triggeredRow)
	if rc == nil || rc.done || !strings.EqualFold(rc.table, table) {
		return nil
	}
	rc.done = true
	return rc.fn(ctx, values)
}

// replaceValueLiteral is a row value as a literal of a conflict predicate.
func replaceValueLiteral(v interface{}) query.Expression {
	switch x := v.(type) {
	case StringBox:
		return &query.StringLiteral{Value: x.String()}
	case []byte:
		return &query.StringLiteral{Value: string(x)}
	case float64:
		return &query.NumberLiteral{Value: x}
	case uint64:
		return &query.NumberLiteral{Value: float64(x), Raw: strconv.FormatUint(x, 10)}
	}
	return valueToLiteral(v)
}
