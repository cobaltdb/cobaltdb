package engine

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed UNION ALL. A top-level set operation read every branch whole
// and combined them before returning: SELECT * FROM t UNION ALL SELECT *
// FROM t over 1M rows peaked at 1.77 GB. A UNION ALL chain (no DISTINCT,
// INTERSECT or EXCEPT, no ORDER BY; LIMIT/OFFSET at the top only) given a
// RowStreamer now runs in two steps, like a streamed SELECT (row_stream.go):
//
//   - a probe reads each branch's first streamFirstRows rows; when every
//     branch fits, the result is combined from them as before;
//   - otherwise, when the result's column types follow from the branches'
//     declared types alone (not from their values: an untyped side, which
//     the combination types by its values, keeps the rows held), the
//     branches run again one after the other on one read snapshot of
//     their tables, each row converted as the combination converts it
//     (number sides of text columns to text, DATE values of DATETIME
//     columns widened) and sent as it is read, LIMIT/OFFSET counted on
//     the way. The probes' rows give the metadata (StartRows).
//
// A UNION (distinct) in the chain is streamed the same way: the rows of
// the branches below it pass a key set (catalog.RowKeySet, the held
// result's normalizeRowKey of the folded row, taken where the held
// result de-duplicates: after the node's text conversions and DATE
// widening), which keeps a hash per key in memory and the keys in a
// scratch file past the union spill budget. SELECT id FROM t UNION SELECT
// id FROM t LIMIT 3 over 1M rows held both sides (382 MB).
//
// An INTERSECT or EXCEPT [ALL] at the top of the chain (its sides SELECTs
// or UNION [ALL] chains) is streamed too (streamSetOp): the right side's
// branches run first and leave only a key set with a count per key
// (RowKeySet), then the left side's rows are looked up as they are read.
// INTERSECT and EXCEPT send a row as it passes; the ALL forms hold each
// distinct left row once (RowHold) with its count and send them at the
// end in MySQL's order (allSetOpRows). SELECT k FROM t INTERSECT SELECT
// id FROM t over 1M rows held both sides (442 MB).

var unionStreamOff atomic.Bool

// SetUnionAllStreaming turns streamed top-level UNION ALL results on (the
// default) or off, for tests comparing them with the combined result; it
// returns a function restoring the previous setting.
func SetUnionAllStreaming(on bool) func() {
	prev := !unionStreamOff.Swap(!on)
	return func() { unionStreamOff.Store(!prev) }
}

// unionChainStreamable reports whether stmt is a UNION [ALL] chain of
// SELECTs, or an INTERSECT or EXCEPT [ALL] of such chains, that can be
// sent as read: no ORDER BY, LIMIT or OFFSET below the top, no locking or
// INTO branches. An ORDER BY at the top needs a LIMIT (unionTopNPage).
func unionChainStreamable(stmt *query.UnionStmt, top bool) bool {
	if stmt.Op != query.SetOpUnion && !top {
		return false
	}
	if !top && (stmt.Limit != nil || stmt.Offset != nil || len(stmt.OrderBy) > 0) {
		return false
	}
	for _, side := range []query.Statement{stmt.Left, stmt.Right} {
		switch s := side.(type) {
		case *query.SelectStmt:
			if s.CalcFoundRows || isForUpdateStatement(s) || len(s.Into) > 0 || s.Outfile != nil {
				return false
			}
		case *query.UnionStmt:
			if !unionChainStreamable(s, false) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// claimUnionStreamer is claimRowStreamer for a set operation.
func (db *DB) claimUnionStreamer(ctx context.Context, stmt *query.UnionStmt, args []interface{}) RowStreamer {
	if ctx == nil {
		return nil
	}
	slot, _ := ctx.Value(rowStreamerKey{}).(*rowStreamerSlot)
	if slot == nil || slot.claimed {
		return nil
	}
	slot.claimed = true
	if unionStreamOff.Load() || !unionChainStreamable(stmt, true) {
		return nil
	}
	if len(stmt.OrderBy) > 0 {
		if _, ok := unionTopNPage(stmt, args); !ok {
			return nil
		}
	}
	if sess := sessionFrom(ctx); sess != nil {
		if _, limited := sess.sqlSelectLimit(); limited && stmt.Limit == nil {
			return nil // sql_select_limit cuts the materialized rows
		}
	}
	return slot.streamer
}

// unionNode is how one set operation of the chain converts its rows.
type unionNode struct {
	convs     []setOpConv
	declTypes []string
	widen     []string // declTypes without the tree's text columns (withoutTextColumns)
	stmt      *query.UnionStmt
	set       *catalog.RowKeySet // UNION (distinct): the keys of the rows passed
}

// unionStep is a node on a branch's way to the top, and the side the
// branch is on.
type unionStep struct {
	node  *unionNode
	right bool
}

// unionBranch is a SELECT of the chain.
type unionBranch struct {
	stmt      *query.SelectStmt
	declTypes []string    // its own result types (selectResult's)
	path      []unionStep // its nodes, bottom up
	dedupeAt  int         // the path's topmost UNION (distinct), -1 for none
}

// convert converts one of the branch's rows in place as the combination
// does; keep is false for a row a UNION (distinct) drops as a repeat,
// keyed after the node's conversions and DATE widening, as unionOf keys
// it. At an INTERSECT or EXCEPT (the top of the chain) it stops there:
// setOpStream looks the row up.
func (b *unionBranch) convert(row []interface{}) (keep bool, err error) {
	if len(b.declTypes) > 0 {
		widenSetOpDates([][]interface{}{row}, b.declTypes)
	}
	for i, step := range b.path {
		for _, cv := range step.node.convs {
			if cv.right == step.right {
				cv.convertRow(row)
			}
		}
		widenSetOpDates([][]interface{}{row}, step.node.widen)
		if step.node.stmt.Op != query.SetOpUnion {
			return true, nil
		}
		if i == b.dedupeAt {
			if fresh, err := step.node.set.Add(row); err != nil || !fresh {
				return false, err
			}
		}
	}
	return true, nil
}

var errUnionStreamDone = errors.New("union stream reached its limit")

// executeUnionStreamed is executeUnion for a UNION [ALL] chain whose
// result may go to a streamer.
func (db *DB) executeUnionStreamed(ctx context.Context, stmt *query.UnionStmt, args []interface{}, streamer RowStreamer) (*Rows, error) {
	// The branches, left to right, with DEFAULT(col) resolved.
	var branches []*unionBranch
	nodeOf := map[*query.UnionStmt]*unionNode{}
	var flatten func(s query.Statement, path []unionStep) (query.Statement, error)
	flatten = func(s query.Statement, path []unionStep) (query.Statement, error) {
		switch x := s.(type) {
		case *query.SelectStmt:
			if inner := inlinedSetOpBranch(x); inner != nil {
				return flatten(inner, path) // as unionOfIn combines it
			}
			resolved, err := db.resolveSelectDefaults(x)
			if err != nil {
				return nil, err
			}
			branches = append(branches, &unionBranch{stmt: resolved, path: append([]unionStep(nil), path...)})
			return resolved, nil
		case *query.UnionStmt:
			cp := *x
			node := &unionNode{stmt: &cp}
			nodeOf[&cp] = node
			var err error
			if cp.Left, err = flatten(x.Left, append([]unionStep{{node: node}}, path...)); err != nil {
				return nil, err
			}
			if cp.Right, err = flatten(x.Right, append([]unionStep{{node: node, right: true}}, path...)); err != nil {
				return nil, err
			}
			return &cp, nil
		}
		return s, nil
	}
	resolved, err := flatten(stmt, nil)
	if err != nil {
		return nil, err
	}
	stmt = resolved.(*query.UnionStmt)

	// Probe each branch's first rows.
	samples := map[*query.SelectStmt]*Rows{}
	large := false
	err = db.consistentRead(ctx, stmt, func(ctx context.Context) error {
		large = false
		for _, b := range branches {
			probe := &streamSink{db: db, stmt: b.stmt, args: args}
			rows, err := probe.read(ctx)
			if errors.Is(err, errStreamLarge) {
				large = true
				rows = db.selectResult(b.stmt, probe.columns, probe.first, args)
			} else if err != nil {
				return err
			}
			samples[b.stmt] = rows
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	fromSamples := func(s *query.SelectStmt) (*Rows, error) { return samples[s], nil }
	if !large {
		rows, err := db.unionOf(stmt, args, fromSamples)
		db.withSetOpOrigins(rows, stmt)
		return rows, err
	}
	for _, b := range branches {
		b.declTypes = samples[b.stmt].declTypes
		b.dedupeAt = -1
		for i, step := range b.path {
			if step.node.stmt.Op == query.SetOpUnion && !step.node.stmt.All {
				b.dedupeAt = i
			}
		}
	}
	meta, ok, err := db.unionStreamMeta(stmt, samples, nodeOf)
	if err != nil {
		return nil, err
	}
	if !ok {
		return db.executeUnion(ctx, stmt, args) // typed by values: held
	}
	var top *unionTopN
	if len(stmt.OrderBy) > 0 {
		order, err := db.newUnionOrder(meta.columns, stmt.OrderBy, db.catalog.SetOperationFolds(stmt), meta.declTypes)
		if err != nil {
			return nil, err
		}
		page, _ := unionTopNPage(stmt, args)
		top = newUnionTopN(order, page)
	}

	// Stream every branch from one snapshot of the tables.
	plain := ctx
	ctx = context.WithValue(ctx, consistentReadKey{}, true)
	if snap, err := db.transactionReadSnapshot(plain, stmt); err != nil {
		return nil, err
	} else if snap != nil {
		defer snap.Bind()()
	} else {
		snap, ok := db.catalog.BeginReadSnapshot(db.catalog.ReadTables(stmt))
		if !ok { // no snapshot (trees with a memory limit): the rows are held
			return db.executeUnion(plain, stmt, args)
		}
		defer snap.Release()
		defer snap.Bind()()
	}
	db.withSetOpOrigins(meta, stmt)
	if err := streamer.StartRows(meta); err != nil {
		if errors.Is(err, ErrStreamDeclined) {
			return db.executeUnion(ctx, stmt, args)
		}
		return nil, err
	}
	for _, b := range branches {
		if b.dedupeAt < 0 {
			continue
		}
		node := b.path[b.dedupeAt].node
		if node.set == nil {
			folds := db.catalog.SetOperationFolds(node.stmt)
			node.set = db.catalog.NewRowKeySet(func(row []interface{}) string {
				return normalizeRowKey(catalog.FoldRowForCompare(row, folds))
			})
			defer node.set.Close()
		}
	}
	offset, limit := int64(0), int64(-1)
	if stmt.Offset != nil {
		if n, ok := evalSetOpNumeric(stmt.Offset, args); ok && n > 0 {
			offset = int64(n)
		}
	}
	if stmt.Limit != nil {
		if n, ok := evalSetOpNumeric(stmt.Limit, args); ok && n >= 0 {
			limit = int64(n)
		}
	}
	var skipped, sent int64
	out := func(row []interface{}) error {
		if limit >= 0 && sent >= limit {
			return errUnionStreamDone
		}
		if top != nil {
			top.offer(row)
			return nil
		}
		if skipped < offset {
			skipped++
			return nil
		}
		if err := streamer.SendRow(row); err != nil {
			return err
		}
		sent++
		return nil
	}
	send := func(b *unionBranch, row []interface{}) error {
		if limit >= 0 && sent >= limit {
			return errUnionStreamDone
		}
		if keep, err := b.convert(row); err != nil || !keep {
			return err
		}
		return out(row)
	}
	var setOp *setOpStream
	if stmt.Op != query.SetOpUnion {
		setOp = db.newSetOpStream(nodeOf[stmt], out)
		defer setOp.close()
		send = setOp.take
		// The right side's keys first: the left rows are looked up in them.
		slices.SortStableFunc(branches, func(a, b *unionBranch) int {
			return boolOrder(!a.path[len(a.path)-1].right, !b.path[len(b.path)-1].right)
		})
	}
	for _, b := range branches {
		if limit >= 0 && sent >= limit {
			break
		}
		called := false
		take := func(_ []string, rows [][]interface{}) error {
			called = true
			for _, row := range rows {
				if err := send(b, row); err != nil {
					return err
				}
			}
			return nil
		}
		unbind := catalog.BindClientRowSink(b.stmt, take)
		rows, err := db.executeSelectOnce(ctx, b.stmt, args)
		unbind()
		if errors.Is(err, errUnionStreamDone) {
			break
		}
		if err != nil {
			return nil, err
		}
		if !called { // a branch the catalog does not stream: its rows came whole
			for _, row := range rows.rows {
				if err := send(b, row); err != nil {
					if errors.Is(err, errUnionStreamDone) {
						break
					}
					return nil, err
				}
			}
		}
	}
	if setOp != nil {
		if err := setOp.finish(); err != nil && !errors.Is(err, errUnionStreamDone) {
			return nil, err
		}
	}
	if top != nil {
		kept := top.rows()
		for k := int(offset); k < len(kept) && (limit < 0 || sent < limit); k++ {
			if err := streamer.SendRow(kept[k]); err != nil {
				return nil, err
			}
			sent++
		}
	}
	return &Rows{columns: meta.columns, declTypes: meta.declTypes, streamed: true, count: sent}, nil
}

// boolOrder orders false before true.
func boolOrder(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	}
	return 1
}

// setOpStream is the INTERSECT or EXCEPT [ALL] at the top of a streamed
// chain (see the comment at the top of the file).
type setOpStream struct {
	node   *unionNode
	all    bool
	inter  bool
	out    func([]interface{}) error
	right  *catalog.RowKeySet
	counts []int64 // per right key: its right copies (distinct forms: 1, or 0 once used)

	// The ALL forms: per distinct left row, its count and its right key
	// (-1 none, -2 an INTERSECT row not held), the rows held in order.
	left      *catalog.RowKeySet
	leftCount []int64
	rightAt   []int
	held      *catalog.RowHold
}

func (db *DB) newSetOpStream(node *unionNode, out func([]interface{}) error) *setOpStream {
	folds := db.catalog.SetOperationFolds(node.stmt)
	key := func(row []interface{}) string { return normalizeRowKey(catalog.FoldRowForCompare(row, folds)) }
	s := &setOpStream{
		node:  node,
		all:   node.stmt.All,
		inter: node.stmt.Op == query.SetOpIntersect,
		out:   out,
		right: db.catalog.NewRowKeySet(key),
	}
	if s.all {
		s.left = db.catalog.NewRowKeySet(key)
		s.held = db.catalog.NewRowHold()
	}
	return s
}

// take is a branch's row: a right one's key is counted, a left one is
// looked up and sent or held.
func (s *setOpStream) take(b *unionBranch, row []interface{}) error {
	if keep, err := b.convert(row); err != nil || !keep {
		return err
	}
	if b.path[len(b.path)-1].right {
		i, fresh, err := s.right.Index(row)
		switch {
		case err != nil:
			return err
		case fresh:
			s.counts = append(s.counts, 1)
		case s.all:
			s.counts[i]++
		}
		return nil
	}
	switch {
	case s.all:
		i, fresh, err := s.left.Index(row)
		if err != nil || !fresh {
			if err == nil {
				s.leftCount[i]++
			}
			return err
		}
		r, err := s.right.Find(row)
		if err != nil {
			return err
		}
		if s.inter && r < 0 {
			r = -2
		}
		s.leftCount = append(s.leftCount, 1)
		s.rightAt = append(s.rightAt, r)
		if r == -2 {
			return nil
		}
		return s.held.Add(row)
	case s.inter:
		i, err := s.right.Find(row)
		if err != nil || i < 0 || s.counts[i] == 0 {
			return err
		}
		s.counts[i] = 0
	default:
		_, fresh, err := s.right.Index(row)
		if err != nil || !fresh {
			return err
		}
		s.counts = append(s.counts, 0)
	}
	return s.out(row)
}

// finish sends the ALL forms' rows: each distinct left row, in the order
// the rows first appeared, min(left, right) or left - right times.
func (s *setOpStream) finish() error {
	if !s.all {
		return nil
	}
	i := 0
	return s.held.Each(func(row []interface{}) error {
		for s.rightAt[i] == -2 {
			i++
		}
		n := s.leftCount[i]
		if r := s.rightAt[i]; r >= 0 {
			if s.inter {
				n = min(n, s.counts[r])
			} else {
				n -= s.counts[r]
			}
		}
		i++
		for j := int64(0); j < n; j++ {
			if j > 0 {
				row = slices.Clone(row)
			}
			if err := s.out(row); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *setOpStream) close() {
	s.right.Close()
	if s.all {
		s.left.Close()
		s.held.Close()
	}
}

// unionStreamMeta combines the branches' sample rows into the result's
// metadata, filling each node's conversions and types; ok is false when a
// node's types depend on the values (an untyped side that is not NULL).
func (db *DB) unionStreamMeta(stmt *query.UnionStmt, samples map[*query.SelectStmt]*Rows, nodeOf map[*query.UnionStmt]*unionNode) (*Rows, bool, error) {
	noWiden, str := db.catalog.SetOpTreeColumns(stmt)
	var walk func(s query.Statement) (*Rows, bool, error)
	walk = func(s query.Statement) (*Rows, bool, error) {
		switch x := s.(type) {
		case *query.SelectStmt:
			r := samples[x]
			copied := &Rows{columns: r.columns, declTypes: r.declTypes, rows: make([][]interface{}, len(r.rows))}
			if inner := parenthesizedBranch(x); inner != nil && isSetOpOperand(inner) {
				copied.setOpLeaves = db.staticSetOpLeaves(inner)
			}
			for i, row := range r.rows {
				copied.rows[i] = append([]interface{}(nil), row...)
			}
			return copied, true, nil
		case *query.UnionStmt:
			left, ok, err := walk(x.Left)
			if err != nil || !ok {
				return nil, ok, err
			}
			right, ok, err := walk(x.Right)
			if err != nil || !ok {
				return nil, ok, err
			}
			if len(left.columns) != len(right.columns) {
				return nil, false, catalog.ErrSetOpColumnCount
			}
			for i := range left.columns {
				if (typeAtCol(left, i) == "" && !setOpColumnIsNull(x.Left, i)) ||
					(typeAtCol(right, i) == "" && !setOpColumnIsNull(x.Right, i)) {
					return nil, false, nil
				}
			}
			node := nodeOf[x]
			node.convs = db.textSetOpConversions(x, left, right, str)
			left, right = db.textSetOpColumns(x, left, right, str)
			// An untyped column of this node is typed by its values for
			// the client (as a streamed SELECT's are, from the first rows);
			// a node above it would decide by them, which the check of its
			// sides refuses.
			node.declTypes = setOpDeclTypes(x, left.columns, left, right)
			rows := append(append([][]interface{}(nil), left.rows...), right.rows...)
			node.widen = withoutTextColumns(node.declTypes, noWiden)
			widenSetOpDates(rows, node.widen)
			return &Rows{columns: left.columns, declTypes: node.declTypes, setOpLeaves: setOpLeavesOf(left, right), rows: rows}, true, nil
		}
		return nil, false, nil
	}
	return walk(stmt)
}

// typeAtCol is r's declared type of column i ("" when none).
func typeAtCol(r *Rows, i int) string {
	if i < len(r.declTypes) {
		return r.declTypes[i]
	}
	return ""
}
