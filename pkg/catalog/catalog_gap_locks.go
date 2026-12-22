package catalog

import (
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Gap locks: REPEATABLE READ and SERIALIZABLE statements hold back
// inserts into what they read, as InnoDB's next-key locks do.
//
// Row locks (catalog_row_locks.go) lock the rows a statement finds; a row
// another transaction inserts into the range read afterwards was not
// held back, so a locking read run twice in one transaction could see a
// new row (a phantom), and SERIALIZABLE transactions were not
// serializable. In a statement the engine marked for gap locks
// (MarkStatementGapLocks: a REPEATABLE READ or SERIALIZABLE session), a
// locking read, UPDATE or DELETE locks what it reads of each table
// (lockReadGaps) as InnoDB's access path would:
//
//   - through a single INTEGER primary key (equalities, IN lists,
//     ranges and their intersections, pkKeyRanges): every row in the
//     ranges (also rows the rest of the WHERE rejects), and the gaps
//     around them as gap intervals of the table's key order
//     (lockKeyRanges). A range whose bound is an existing row starts or
//     ends at that row; one whose bound is missing extends to the
//     neighbouring row, and past the last row to the end. An equality
//     that finds its row locks the row only; one that does not locks the
//     gap between its neighbours (MySQL 8.4's choices, probed:
//     integration/testdata/gap_locks.txt);
//     A key compared with an uncorrelated scalar subquery takes the
//     subquery's value (scalarSubqueryInt);
//   - through a secondary index, or a primary key of another type, on an
//     INTEGER or character column (valuePredicate): a value lock, the
//     rows whose column holds a value the conjuncts on it allow (folded
//     by the column's collation). A write storing such a row - an insert,
//     or an update moving a row into the values - waits (gapWriteWait),
//     and taking the lock waits for other transactions' rows stored
//     there (registerPredicate, by the row each exclusive lock's latest
//     write stores, rowLock.val). InnoDB also locks the gaps to the
//     neighbouring index entries; a value lock holds back only the
//     phantoms of the read itself;
//   - otherwise (a full scan, a partitioned table, negative keys) the
//     table whole, shared or exclusive (lockSpace, a lock space held
//     whole as an escalation holds one): other transactions' writes to
//     it wait, and so do their FOR UPDATE reads of it, and their FOR
//     SHARE reads too when it is held exclusively, as InnoDB locks every
//     row and gap a full scan reads.
//
// Gap intervals and value locks of different transactions never conflict
// with each other, nor with row locks: only a write storing a row inside
// another transaction's interval (a new key) or value lock waits
// (gapWriteWait, from lockRowForWrite), as InnoDB's insert intention waits
// for a gap lock. Taking an interval waits for other transactions' row
// locks inside it, rows they inserted included (registerGaps). Both
// checks are made under the lock space's mutex, and a write looks again
// after taking its row lock, so neither can slip past the other (see
// registerGaps). Gap locks are held until the transaction ends
// (releaseGapLocks), also when a statement or savepoint is rolled back,
// as InnoDB keeps its locks then.

// gapInterval is a gap lock: the keys strictly between lo and hi in the
// tree's key order (loInf, hiInf: unbounded on that side).
type gapInterval struct {
	lo, hi       string
	loInf, hiInf bool
}

func (g gapInterval) contains(k string) bool {
	return (g.loInf || k > g.lo) && (g.hiInf || k < g.hi)
}

// gapHold is what one transaction holds in one lock space.
type gapHold struct {
	intervals []gapInterval
	preds     []valuePred   // value locks (registerPredicate)
	done      chan struct{} // made by the first waiter, closed on release
}

func (h *gapHold) has(iv gapInterval) bool {
	for _, x := range h.intervals {
		if x == iv {
			return true
		}
	}
	return false
}

// gapSpace holds the gap locks of one lock space (a table tree).
type gapSpace struct {
	mu    sync.Mutex
	holds map[uint64]*gapHold // by lock owner
	// The table's column count and tree, recorded by each registration
	// (which runs under c.mu): writes check the space on lock-free paths
	// (buffered INSERT), which must not read c.tables or c.tableTrees.
	ncols int
	tree  btree.TreeStore
}

// setTable records the space's table; gs.mu held, c.mu held shared.
func (gs *gapSpace) setTable(ncols int, tree btree.TreeStore) {
	gs.ncols = ncols
	if tree != nil {
		gs.tree = tree
	}
}

// gapTable is the catalog's gap lock state.
type gapTable struct {
	mu     sync.RWMutex
	spaces map[string]*gapSpace
	// total counts the intervals held, plus one for each registration
	// under way: while it is 0 a write takes no look at gap locks.
	total atomic.Int64
}

// space returns the gap state of tree, made when create is set.
func (g *gapTable) space(tree string, create bool) *gapSpace {
	g.mu.RLock()
	s := g.spaces[tree]
	g.mu.RUnlock()
	if s != nil || !create {
		return s
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if s = g.spaces[tree]; s == nil {
		if g.spaces == nil {
			g.spaces = make(map[string]*gapSpace)
		}
		s = &gapSpace{holds: make(map[uint64]*gapHold)}
		g.spaces[tree] = s
	}
	return s
}

// MarkStatementGapLocks makes the statement MarkStatement started take gap
// locks: the engine calls it for statements of REPEATABLE READ and
// SERIALIZABLE sessions.
func (c *Catalog) MarkStatementGapLocks() {
	if ts := c.getCurrentTxn(); ts != nil && ts.stmt.active {
		ts.stmt.gaps = true
	}
}

// SetTransactionGapLocks makes every statement of the calling goroutine's
// transaction that takes row locks take gap locks too.
func (c *Catalog) SetTransactionGapLocks() {
	if ts := c.getCurrentTxn(); ts != nil && ts.txnActive {
		ts.gapTxn = true
	}
}

// gapLocking reports whether ts runs a statement that takes gap locks.
func gapLocking(ts *catalogTxnState) bool {
	return ts != nil && ts.txnActive && ts.stmt.active && ts.stmt.gaps
}

// lockOwnerOf is ts's lock owner ID, assigned at its first lock.
func (c *Catalog) lockOwnerOf(ts *catalogTxnState) uint64 {
	if ts.lockOwner == 0 {
		ts.lockOwner = c.rowLocks.ownerSeq.Add(1)
	}
	return ts.lockOwner
}

// lockReadGaps takes the locks a gap-locking statement holds on what it
// reads of table through where (see the file comment). names are the
// qualifiers naming the table in where (its alias, else its name); bare
// accepts unqualified column names as the table's (a single-table
// statement). Must be called with c.mu held.
func (c *Catalog) lockReadGaps(ts *catalogTxnState, table *TableDef, where query.Expression, args []interface{}, names []string, bare, shared bool) error {
	if !gapLocking(ts) || table == nil || table.Temporary || table.Type == "foreign" {
		return nil
	}
	if table.Partition != nil {
		for _, name := range table.getPartitionTreeNames() {
			if err := c.lockSpace(ts, name, shared); err != nil {
				return err
			}
		}
		return nil
	}
	if ranges, ok := c.pkKeyRanges(table, where, args, names, bare, false); ok {
		if done, err := c.lockKeyRanges(ts, table, ranges, shared); done || err != nil {
			return err
		}
	}
	if p, ok := c.valuePredicate(table, where, args, names, bare); ok {
		return c.registerPredicate(ts, table, p)
	}
	return c.lockSpace(ts, table.Name, shared)
}

// dmlTableNames are the qualifiers naming an UPDATE's or DELETE's table.
func dmlTableNames(table, alias string) []string {
	if alias != "" {
		return []string{alias}
	}
	return []string{table}
}

// pkRange is a range of a single INTEGER primary key's values, bounds
// included.
type pkRange struct {
	lo, hi       int64
	loInf, hiInf bool
	// loGap locks the gap before lo even when lo is a row: a backward
	// scan locks the gap before the last row it reads.
	loGap bool
}

// maxGapRanges bounds the ranges lockKeyRanges locks one by one; a WHERE
// listing more locks the table whole.
const maxGapRanges = 1024

// pkKeyRanges returns the ranges of table's single INTEGER primary key
// the top-level conjuncts of where on it allow, sorted; ok is false when
// no conjunct bounds the key, or the ranges cannot be expressed in the
// key order (negative values, whose keys do not sort as numbers). An
// empty result is an impossible WHERE: nothing to lock.
func (c *Catalog) pkKeyRanges(table *TableDef, where query.Expression, args []interface{}, names []string, bare, all bool) ([]pkRange, bool) {
	if (where == nil && !all) || len(table.PrimaryKey) != 1 {
		return nil, false
	}
	pk := table.PrimaryKey[0]
	if col := columnByName(table, pk); col == nil || col.Type != "INTEGER" {
		return nil, false
	}
	isPK := pkReference(pk, names, bare)
	value := func(e query.Expression) (int64, bool) {
		switch x := e.(type) {
		case *query.NumberLiteral, *query.PlaceholderExpr:
			return exactIntLiteral(c.extractLiteralValue(e, args))
		case *query.SubqueryExpr:
			return c.scalarSubqueryInt(x, args)
		}
		return 0, false
	}
	cur := []pkRange{{loInf: true, hiInf: true}}
	found := false
	for _, cj := range andConjuncts(where) {
		r, ok := pkConjunctRange(cj, isPK, value)
		if !ok {
			continue // a condition on something else: the key ranges stand
		}
		found = true
		if cur = intersectPKRanges(cur, r); len(cur) > maxGapRanges {
			return nil, false
		}
	}
	if !found && !all {
		return nil, false
	}
	for _, r := range cur {
		if (!r.loInf && r.lo < 0) || (!r.hiInf && r.hi < 0) {
			return nil, false
		}
	}
	sort.Slice(cur, func(i, j int) bool {
		a, b := cur[i], cur[j]
		if a.loInf != b.loInf {
			return a.loInf
		}
		return a.lo < b.lo
	})
	return cur, true
}

// scalarSubqueryInt returns the integer a scalar subquery that reads no
// column of the enclosing query gives, as the key it compares with: one
// that does fails to run alone (an unknown column), and the key's range is
// then not known.
func (c *Catalog) scalarSubqueryInt(sq *query.SubqueryExpr, args []interface{}) (int64, bool) {
	if sq.Query == nil {
		return 0, false
	}
	_, rows, err := c.runSubquery(sq.Query, sq.Query, args)
	if err != nil || len(rows) != 1 || len(rows[0]) != 1 {
		return 0, false
	}
	return exactIntLiteral(rows[0][0])
}

// pkReference matches a reference to primary key column pk: qualified by
// one of names, or bare when bare is set.
func pkReference(pk string, names []string, bare bool) func(query.Expression) bool {
	return columnReference(pk, names, bare)
}

// columnReference matches a reference to column col: qualified by one of
// names, or bare when bare is set.
func columnReference(pk string, names []string, bare bool) func(query.Expression) bool {
	return func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.Identifier:
			return bare && strings.EqualFold(x.Name, pk)
		case *query.QualifiedIdentifier:
			if !strings.EqualFold(x.Column, pk) {
				return false
			}
			for _, n := range names {
				if strings.EqualFold(x.Table, n) {
					return true
				}
			}
		}
		return false
	}
}

// lockOrderedGaps takes the gap locks of a FOR UPDATE / FOR SHARE with
// ORDER BY ... LIMIT (lockForUpdateOrdered): ordered by its single
// INTEGER primary key, InnoDB reads the key in order and stops after the
// rows it returns, so the ranges of the WHERE are cut at the last row
// locked (last; truncated when the LIMIT stopped the walk), a backward
// walk also locking the gap before that row. Another order reads every
// row (a sort), so the WHERE is locked as by any read.
func (c *Catalog) lockOrderedGaps(ts *catalogTxnState, table *TableDef, stmt *query.SelectStmt, args []interface{}, name string, last interface{}, truncated bool) error {
	names := []string{name}
	shared := ts.shareLocking
	desc, ordered := false, false
	if len(stmt.OrderBy) == 1 && len(table.PrimaryKey) == 1 && pkReference(table.PrimaryKey[0], names, true)(stmt.OrderBy[0].Expr) {
		desc, ordered = stmt.OrderBy[0].Desc, true
	}
	if !ordered {
		return c.lockReadGaps(ts, table, stmt.Where, args, names, true, shared)
	}
	ranges, ok := c.pkKeyRanges(table, stmt.Where, args, names, true, true)
	if ok && truncated {
		v, isInt := exactIntLiteral(last)
		switch {
		case !isInt || v < 0:
			ok = false
		case desc:
			ranges = intersectPKRanges(ranges, []pkRange{{lo: v, hiInf: true, loGap: true}})
		default:
			ranges = intersectPKRanges(ranges, []pkRange{{loInf: true, hi: v}})
		}
	}
	if ok && table.Partition == nil && !table.Temporary {
		if done, err := c.lockKeyRanges(ts, table, ranges, shared); done || err != nil {
			return err
		}
	}
	return c.lockReadGaps(ts, table, nil, args, names, true, shared)
}

// pkConjunctRange returns the key ranges one conjunct allows, or ok
// false when it is no comparison of the key with an integer.
func pkConjunctRange(cj query.Expression, isPK func(query.Expression) bool, value func(query.Expression) (int64, bool)) ([]pkRange, bool) {
	switch e := cj.(type) {
	case *query.BinaryExpr:
		op, other := e.Operator, e.Right
		if !isPK(e.Left) {
			if !isPK(e.Right) {
				return nil, false
			}
			other = e.Left
			switch op { // v < pk is pk > v
			case query.TokenLt:
				op = query.TokenGt
			case query.TokenLte:
				op = query.TokenGte
			case query.TokenGt:
				op = query.TokenLt
			case query.TokenGte:
				op = query.TokenLte
			}
		}
		v, ok := value(other)
		if !ok {
			return nil, false
		}
		switch op {
		case query.TokenEq:
			return []pkRange{{lo: v, hi: v}}, true
		case query.TokenGte:
			return []pkRange{{lo: v, hiInf: true}}, true
		case query.TokenGt:
			if v == math.MaxInt64 {
				return []pkRange{}, true
			}
			return []pkRange{{lo: v + 1, hiInf: true}}, true
		case query.TokenLte:
			return []pkRange{{loInf: true, hi: v}}, true
		case query.TokenLt:
			if v == math.MinInt64 {
				return []pkRange{}, true
			}
			return []pkRange{{loInf: true, hi: v - 1}}, true
		}
	case *query.InExpr:
		if e.Not || e.Subquery != nil || e.Compare != 0 || !isPK(e.Expr) || len(e.List) == 0 {
			return nil, false
		}
		out := make([]pkRange, 0, len(e.List))
		seen := make(map[int64]bool, len(e.List))
		for _, item := range e.List {
			v, ok := value(item)
			if !ok {
				return nil, false
			}
			if !seen[v] {
				seen[v] = true
				out = append(out, pkRange{lo: v, hi: v})
			}
		}
		return out, true
	case *query.BetweenExpr:
		if e.Not || !isPK(e.Expr) {
			return nil, false
		}
		lo, ok1 := value(e.Lower)
		hi, ok2 := value(e.Upper)
		if !ok1 || !ok2 {
			return nil, false
		}
		if lo > hi {
			return []pkRange{}, true
		}
		return []pkRange{{lo: lo, hi: hi}}, true
	}
	return nil, false
}

// intersectPKRanges is the ranges in both a and b.
func intersectPKRanges(a, b []pkRange) []pkRange {
	var out []pkRange
	for _, x := range a {
		for _, y := range b {
			r := x
			if !y.loInf && (r.loInf || y.lo > r.lo) {
				r.lo, r.loInf, r.loGap = y.lo, false, y.loGap
			}
			if !y.hiInf && (r.hiInf || y.hi < r.hi) {
				r.hi, r.hiInf = y.hi, false
			}
			if !r.loInf && !r.hiInf && r.lo > r.hi {
				continue
			}
			out = append(out, r)
		}
	}
	if out == nil {
		out = []pkRange{}
	}
	return out
}

// gapKeyTree is the key-order access lockKeyRanges needs.
type gapKeyTree interface {
	btree.TreeStore
	KeysInRange(start, end []byte, limit int) ([]string, bool, error)
	KeysPage(from string, n int, desc bool) ([]string, error)
}

// lockKeyRanges locks the rows of table in ranges and the gaps around
// them (see the file comment); done is false when the table's tree
// cannot list its keys in order or holds negative keys, and the caller
// locks the table whole instead.
func (c *Catalog) lockKeyRanges(ts *catalogTxnState, table *TableDef, ranges []pkRange, shared bool) (done bool, err error) {
	tree, ok := c.tableTrees[table.Name].(gapKeyTree)
	if !ok {
		return false, nil
	}
	if first, err := tree.KeysPage("", 1, false); err != nil {
		return false, err
	} else if len(first) > 0 && strings.Contains(first[0], "-") {
		return false, nil // negative keys sort before 0, not as numbers
	}
	ncols := len(table.Columns)
	live := func(k string) (bool, error) {
		v, err := tree.Get([]byte(k))
		if err != nil || v == nil {
			return false, nil
		}
		return storedRowLive(v, ncols), nil
	}
	// The live row before or after k. Deleted rows stay in the tree until
	// VACUUM, while InnoDB purges them soon after their commit: they bound
	// no gap.
	neighbour := func(k string, desc bool) (string, bool, error) {
		for {
			keys, err := tree.KeysPage(k, 16, desc)
			if err != nil || len(keys) == 0 {
				return "", false, err
			}
			for _, nk := range keys {
				ok, err := live(nk)
				if err != nil {
					return "", false, err
				}
				if ok {
					return nk, true, nil
				}
			}
			k = keys[len(keys)-1]
		}
	}
	var gaps []gapInterval
	var rows []string
	for _, r := range ranges {
		var start, end []byte
		if !r.loInf {
			start = []byte(formatKey(r.lo))
		}
		if !r.hiInf {
			end = []byte(formatKey(r.hi))
		}
		keys, _, err := tree.KeysInRange(start, end, -1)
		if err != nil {
			return true, err
		}
		var liveKeys []string
		for _, k := range keys {
			ok, err := live(k)
			if err != nil {
				return true, err
			}
			if ok {
				liveKeys = append(liveKeys, k)
			}
		}
		rows = append(rows, liveKeys...)
		if !r.loInf && !r.hiInf && r.lo == r.hi && len(liveKeys) == 1 {
			continue // an equality finding its row locks the row only
		}
		iv := gapInterval{loInf: r.loInf, hiInf: r.hiInf}
		if !r.loInf {
			a := string(start)
			if !r.loGap && len(liveKeys) > 0 && liveKeys[0] == a {
				iv.lo = a // the range starts at a row: no gap before it
			} else if prev, ok, err := neighbour(a, true); err != nil {
				return true, err
			} else if ok {
				iv.lo = prev
			} else {
				iv.loInf = true
			}
		}
		if !r.hiInf {
			b := string(end)
			if len(liveKeys) > 0 && liveKeys[len(liveKeys)-1] == b {
				iv.hi = b // the range ends at a row: no gap after it
			} else if next, ok, err := neighbour(b, false); err != nil {
				return true, err
			} else if ok {
				iv.hi = next
			} else {
				iv.hiInf = true
			}
		}
		gaps = append(gaps, iv)
	}
	if err := c.registerGaps(ts, table, tree, gaps); err != nil {
		return true, err
	}
	for _, k := range rows {
		if _, err := c.lockRowMode(ts, table.Name, k, shared); err != nil {
			return true, err
		}
	}
	return true, nil
}

// registerGaps gives ts the gap intervals ivs of tree, after waiting for
// other transactions' exclusive row locks inside them (rows they wrote
// or inserted and have not committed) and for a transaction holding the
// tree whole exclusively (whose own writes there leave no row locks).
//
// The space's mutex is held while the row locks are scanned and the
// intervals registered; an insert checks the intervals under it too
// (gapWriteWait) and once more after taking its row lock, which total,
// raised before the scan, makes it do: either the scan sees the insert's
// row lock, or the insert sees the interval.
func (c *Catalog) registerGaps(ts *catalogTxnState, table *TableDef, treeStore btree.TreeStore, ivs []gapInterval) error {
	if len(ivs) == 0 {
		return nil
	}
	tree := table.Name
	me := c.lockOwnerOf(ts)
	if w := c.spaceWait(tree, me, true); w != nil {
		return w
	}
	g := &c.rowLocks.gaps
	gs := g.space(tree, true)
	gs.mu.Lock()
	defer gs.mu.Unlock()
	gs.setTable(len(table.Columns), treeStore)
	h := gs.holds[me]
	var add []gapInterval
	for _, iv := range ivs {
		if h == nil || !h.has(iv) {
			add = append(add, iv)
		}
	}
	if len(add) == 0 {
		return nil
	}
	g.total.Add(1)
	if w := c.scanRowLocks(tree, me, func(key string, l rowLock) uint64 {
		if l.owner == 0 || l.owner == me {
			return 0
		}
		for _, iv := range add {
			if iv.contains(key) {
				return l.owner
			}
		}
		return 0
	}); w != nil {
		g.total.Add(-1)
		return w
	}
	g.total.Add(int64(len(add)) - 1)
	if h == nil {
		h = &gapHold{}
		gs.holds[me] = h
	}
	h.intervals = append(h.intervals, add...)
	if ts.gapSpaces == nil {
		ts.gapSpaces = make(map[string]struct{})
	}
	ts.gapSpaces[tree] = struct{}{}
	return nil
}

// scanRowLocks returns a wait for the first row lock of space for which
// blocker names another holder, or nil. It reads every lock shard: only
// taking a gap or space lock pays for it.
func (c *Catalog) scanRowLocks(space string, me uint64, blocker func(key string, l rowLock) uint64) *RowLockWait {
	prefix := space + "\x00"
	for i := range c.rowLocks.shards {
		sh := &c.rowLocks.shards[i]
		sh.mu.Lock()
		for k, l := range sh.locks {
			if !strings.HasPrefix(k, prefix) {
				continue
			}
			if owner := blocker(k[len(prefix):], l); owner != 0 {
				if l.done == nil {
					l.done = make(chan struct{})
					sh.locks[k] = l
				}
				sh.mu.Unlock()
				return &RowLockWait{owner: owner, waiter: me, done: l.done, table: lockSpaceName(space)}
			}
		}
		sh.mu.Unlock()
	}
	return nil
}

// gapWriteWait returns the wait of pw, a write by owner me, for another
// transaction's gap interval holding its key (when it inserts a live row
// under a key that held none) or value lock holding the row it stores,
// or nil. It reads the table through the space (gapSpace.setTable), as
// it runs on lock-free write paths.
func (c *Catalog) gapWriteWait(ts *catalogTxnState, me uint64, pw *PendingWrite) *RowLockWait {
	gs := c.rowLocks.gaps.space(pw.TreeName, false)
	if gs == nil || pw.Value == nil {
		return nil
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	live := -1
	isLive := func() bool {
		if live < 0 {
			live = 0
			if storedRowLive(pw.Value, gs.ncols) {
				live = 1
			}
		}
		return live == 1
	}
	insert := -1
	isInsert := func() bool {
		if insert < 0 {
			insert = 0
			if gapInsertWrite(ts, pw, gs) {
				insert = 1
			}
		}
		return insert == 1
	}
	var row []interface{}
	decoded := false
	for owner, h := range gs.holds {
		if owner == me || (len(h.intervals) == 0 && len(h.preds) == 0) || !isLive() {
			continue
		}
		hit := false
		if len(h.intervals) > 0 && isInsert() {
			for _, iv := range h.intervals {
				if iv.contains(pw.Key) {
					hit = true
					break
				}
			}
		}
		for i := 0; !hit && i < len(h.preds); i++ {
			if !decoded {
				decoded = true
				if vrow, err := decodeVersionedRow(pw.Value, gs.ncols); err == nil {
					row = vrow.Data
				}
			}
			hit = row == nil || h.preds[i].holdsRow(row)
		}
		if hit {
			if h.done == nil {
				h.done = make(chan struct{})
			}
			return &RowLockWait{owner: owner, waiter: me, done: h.done, table: logicalTreeName(pw.TreeName)}
		}
	}
	return nil
}

// gapInsertWrite reports whether pw, a write of a live row, stores it
// under a key that holds no committed live row: an insert, which gap
// intervals hold back. gs.mu held.
func gapInsertWrite(ts *catalogTxnState, pw *PendingWrite, gs *gapSpace) bool {
	if pw.readAbsent {
		return true
	}
	tree := ts.treeCache[pw.TreeName]
	if tree == nil {
		tree = gs.tree
	}
	if tree == nil {
		return true
	}
	v, err := tree.Get([]byte(pw.Key))
	if err != nil || v == nil {
		return true
	}
	return !storedRowLive(v, gs.ncols)
}

// lockGapWrite is lockRow for a buffered write. A write waits for other
// transactions' gap locks holding it, before and after the row lock is
// taken (see registerGaps), and leaves the row it stores on its lock for
// value locks taken later (registerPredicate).
func (c *Catalog) lockGapWrite(ts *catalogTxnState, pw *PendingWrite) (bool, error) {
	if ts == nil || !ts.stmt.active || !ts.txnActive {
		return c.lockRow(ts, pw.TreeName, pw.Key)
	}
	me := c.lockOwnerOf(ts)
	if c.rowLocks.gaps.total.Load() > 0 {
		if w := c.gapWriteWait(ts, me, pw); w != nil {
			return false, w
		}
	}
	acquired, err := c.lockRow(ts, pw.TreeName, pw.Key)
	if err != nil {
		return false, err
	}
	k := rowLockKey(pw.TreeName, pw.Key)
	if _, held := ts.rowLockSet[k]; !held {
		return acquired, nil // the space is held whole: no row lock
	}
	c.setRowLockValue(k, me, pw.Value)
	if acquired && c.rowLocks.gaps.total.Load() > 0 {
		if w := c.gapWriteWait(ts, me, pw); w != nil {
			c.undoRowLock(ts, pw.TreeName, k, false)
			return false, w
		}
	}
	return acquired, nil
}

// setRowLockValue records on the exclusive lock of k, held by me, the
// row the holder's latest write stores.
func (c *Catalog) setRowLockValue(k string, me uint64, val []byte) {
	sh := c.rowLocks.shard(k)
	sh.mu.Lock()
	if l, ok := sh.locks[k]; ok && l.owner == me {
		l.val = val
		sh.locks[k] = l
	}
	sh.mu.Unlock()
}

// valuePred is a value lock: the rows whose column col holds a value in
// one of its ranges (ints for an INTEGER column, strs for a text one,
// folded by fold).
type valuePred struct {
	col  int
	text bool
	fold foldKind
	ints []pkRange
	strs []strRange
}

// strRange is a range of text values.
type strRange struct {
	lo, hi         string
	loInf, hiInf   bool
	loExcl, hiExcl bool
}

// holdsRow reports whether row is one p locks; a value of another type
// than the column's counts as held.
func (p *valuePred) holdsRow(row []interface{}) bool {
	if p.col >= len(row) {
		return true
	}
	v := row[p.col]
	if v == nil {
		return false
	}
	if p.text {
		var s string
		switch x := v.(type) {
		case string:
			s = x
		case []byte:
			s = string(x)
		default:
			return true
		}
		if p.fold.on() {
			s = p.fold.foldString(s)
		}
		for _, r := range p.strs {
			if (r.loInf || s > r.lo || (!r.loExcl && s == r.lo)) && (r.hiInf || s < r.hi || (!r.hiExcl && s == r.hi)) {
				return true
			}
		}
		return false
	}
	n, ok := exactIntLiteral(v)
	if !ok {
		return true
	}
	for _, r := range p.ints {
		if (r.loInf || n >= r.lo) && (r.hiInf || n <= r.hi) {
			return true
		}
	}
	return false
}

// valuePredicate returns the value lock of a read of table through where
// that an index (or a primary key other than a single INTEGER one) serves:
// the ranges the conjuncts on the first indexed INTEGER or text column
// allow. ok is false when no conjunct is on such a column: the read is a
// full scan.
func (c *Catalog) valuePredicate(table *TableDef, where query.Expression, args []interface{}, names []string, bare bool) (valuePred, bool) {
	for _, cj := range andConjuncts(where) {
		col := conjunctColumn(cj, names, bare)
		if col == "" {
			continue
		}
		idx := table.GetColumnIndex(col)
		if idx < 0 {
			continue
		}
		def := &table.Columns[idx]
		if !c.lockableValueColumn(table, def) {
			continue
		}
		isCol := columnReference(def.Name, names, bare)
		p := valuePred{col: idx}
		if def.Type == "TEXT" {
			p.text, p.fold = true, columnFoldKind(def)
			for _, cj2 := range andConjuncts(where) {
				if r, ok := c.textConjunctRanges(cj2, isCol, args, p.fold); ok {
					p.strs = r
					return p, true
				}
			}
			continue
		}
		value := func(e query.Expression) (int64, bool) {
			switch e.(type) {
			case *query.NumberLiteral, *query.PlaceholderExpr:
				return exactIntLiteral(c.extractLiteralValue(e, args))
			}
			return 0, false
		}
		cur := []pkRange{{loInf: true, hiInf: true}}
		found := false
		for _, cj2 := range andConjuncts(where) {
			if r, ok := pkConjunctRange(cj2, isCol, value); ok {
				found = true
				cur = intersectPKRanges(cur, r)
			}
		}
		if found {
			p.ints = cur
			return p, true
		}
	}
	return valuePred{}, false
}

// lockableValueColumn reports whether a value lock may stand for a read
// of column def: an INTEGER or character column (whose stored values
// compare as written) that an index, or the primary key, serves.
func (c *Catalog) lockableValueColumn(table *TableDef, def *ColumnDef) bool {
	switch def.Type {
	case "INTEGER":
	case "TEXT":
		t := strings.ToUpper(def.SQLType)
		ok := t == ""
		for _, p := range []string{"CHAR", "VARCHAR", "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "NCHAR", "NVARCHAR", "NATIONAL"} {
			if strings.HasPrefix(t, p) {
				ok = true
			}
		}
		if !ok {
			return false
		}
	default:
		return false
	}
	if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], def.Name) {
		return true
	}
	return c.lookupIndexFor(table.Name, def.Name) != ""
}

// conjunctColumn names the column a comparison, IN list or BETWEEN
// compares, when it is one of the table's (qualified by names, or bare).
func conjunctColumn(cj query.Expression, names []string, bare bool) string {
	name := func(e query.Expression) string {
		switch x := e.(type) {
		case *query.Identifier:
			if bare {
				return x.Name
			}
		case *query.QualifiedIdentifier:
			for _, n := range names {
				if strings.EqualFold(x.Table, n) {
					return x.Column
				}
			}
		}
		return ""
	}
	switch e := cj.(type) {
	case *query.BinaryExpr:
		if n := name(e.Left); n != "" {
			return n
		}
		return name(e.Right)
	case *query.InExpr:
		return name(e.Expr)
	case *query.BetweenExpr:
		return name(e.Expr)
	}
	return ""
}

// textConjunctRanges returns the text ranges a conjunct on a text column
// allows (bounds folded by fold), or ok false.
func (c *Catalog) textConjunctRanges(cj query.Expression, isCol func(query.Expression) bool, args []interface{}, fold foldKind) ([]strRange, bool) {
	value := func(e query.Expression) (string, bool) {
		switch x := e.(type) {
		case *query.StringLiteral:
			if x.Hex {
				return "", false
			}
		case *query.PlaceholderExpr:
		default:
			return "", false
		}
		s, ok := c.extractLiteralValue(e, args).(string)
		if ok && fold.on() {
			s = fold.foldString(s)
		}
		return s, ok
	}
	switch e := cj.(type) {
	case *query.BinaryExpr:
		op, other := e.Operator, e.Right
		if !isCol(e.Left) {
			if !isCol(e.Right) {
				return nil, false
			}
			other = e.Left
			switch op {
			case query.TokenLt:
				op = query.TokenGt
			case query.TokenLte:
				op = query.TokenGte
			case query.TokenGt:
				op = query.TokenLt
			case query.TokenGte:
				op = query.TokenLte
			}
		}
		v, ok := value(other)
		if !ok {
			return nil, false
		}
		switch op {
		case query.TokenEq:
			return []strRange{{lo: v, hi: v}}, true
		case query.TokenGte:
			return []strRange{{lo: v, hiInf: true}}, true
		case query.TokenGt:
			return []strRange{{lo: v, hiInf: true, loExcl: true}}, true
		case query.TokenLte:
			return []strRange{{loInf: true, hi: v}}, true
		case query.TokenLt:
			return []strRange{{loInf: true, hi: v, hiExcl: true}}, true
		}
	case *query.InExpr:
		if e.Not || e.Subquery != nil || e.Compare != 0 || !isCol(e.Expr) || len(e.List) == 0 {
			return nil, false
		}
		out := make([]strRange, 0, len(e.List))
		for _, item := range e.List {
			v, ok := value(item)
			if !ok {
				return nil, false
			}
			out = append(out, strRange{lo: v, hi: v})
		}
		return out, true
	case *query.BetweenExpr:
		if e.Not || !isCol(e.Expr) {
			return nil, false
		}
		lo, ok1 := value(e.Lower)
		hi, ok2 := value(e.Upper)
		if !ok1 || !ok2 {
			return nil, false
		}
		return []strRange{{lo: lo, hi: hi}}, true
	}
	return nil, false
}

// registerPredicate gives ts the value lock p on tree, after waiting for
// a transaction holding tree whole exclusively and for other
// transactions' writes whose rows p holds (the row each lock's latest
// write stores, rowLock.val). As registerGaps, it holds the space's
// mutex while it scans and registers, and a write looks again after
// taking its lock and recording its row, so one of the two waits.
func (c *Catalog) registerPredicate(ts *catalogTxnState, table *TableDef, p valuePred) error {
	tree := table.Name
	me := c.lockOwnerOf(ts)
	if w := c.spaceWait(tree, me, true); w != nil {
		return w
	}
	g := &c.rowLocks.gaps
	gs := g.space(tree, true)
	gs.mu.Lock()
	defer gs.mu.Unlock()
	gs.setTable(len(table.Columns), c.tableTrees[tree])
	g.total.Add(1)
	ncols := len(table.Columns)
	if w := c.scanRowLocks(tree, me, func(_ string, l rowLock) uint64 {
		if l.owner == 0 || l.owner == me || l.val == nil {
			return 0
		}
		if !storedRowLive(l.val, ncols) {
			return 0 // a delete: the row lock itself covers it
		}
		vrow, err := decodeVersionedRow(l.val, ncols)
		if err != nil || p.holdsRow(vrow.Data) {
			return l.owner
		}
		return 0
	}); w != nil {
		g.total.Add(-1)
		return w
	}
	h := gs.holds[me]
	if h == nil {
		h = &gapHold{}
		gs.holds[me] = h
	}
	h.preds = append(h.preds, p)
	if ts.gapSpaces == nil {
		ts.gapSpaces = make(map[string]struct{})
	}
	ts.gapSpaces[tree] = struct{}{}
	return nil
}

// lockSpace locks space (a table tree) whole for ts, shared or
// exclusive, after waiting for a transaction holding it in a conflicting
// mode and for other transactions' conflicting row locks in it. Rows
// locked before by another transaction are found by scanning the row
// locks after the space is registered; a row lock taken meanwhile looks
// for the space again once taken (recheckSpace), so one of the two waits.
func (c *Catalog) lockSpace(ts *catalogTxnState, space string, shared bool) error {
	me := c.lockOwnerOf(ts)
	prevExcl, prevHeld := ts.spaceLocks[space]
	if prevHeld && (prevExcl || shared) {
		return nil
	}
	s := &c.rowLocks.spaces
	s.mu.Lock()
	l := s.held[space]
	if l != nil {
		blocker := uint64(0)
		switch {
		case l.owner != 0 && l.owner != me:
			blocker = l.owner
		case !shared:
			blocker = otherSharer(l.shared, me)
		}
		if blocker != 0 {
			if l.done == nil {
				l.done = make(chan struct{})
			}
			w := &RowLockWait{owner: blocker, waiter: me, done: l.done, table: lockSpaceName(space)}
			s.mu.Unlock()
			return w
		}
	} else {
		if s.held == nil {
			s.held = make(map[string]*spaceLock)
		}
		l = &spaceLock{}
		s.held[space] = l
		s.count.Add(1)
	}
	if shared {
		l.shared = append(l.shared, me)
	} else {
		l.owner = me
	}
	s.mu.Unlock()
	if w := c.scanRowLocks(space, me, func(_ string, rl rowLock) uint64 {
		if rl.owner != 0 && rl.owner != me {
			return rl.owner
		}
		if !shared {
			return otherSharer(rl.shared, me)
		}
		return 0
	}); w != nil {
		s.mu.Lock()
		if prevHeld { // an upgrade of a shared hold: keep that
			if l.owner == me {
				l.owner = 0
			}
			if l.done != nil {
				close(l.done)
				l.done = nil
			}
		} else {
			s.releaseSpace(space, me)
		}
		s.mu.Unlock()
		return w
	}
	if ts.spaceLocks == nil {
		ts.spaceLocks = make(map[string]bool)
	}
	ts.spaceLocks[space] = !shared || prevExcl
	return nil
}

// releaseGapLocks releases the gap locks ts holds and wakes the inserts
// waiting for them.
func (c *Catalog) releaseGapLocks(ts *catalogTxnState) {
	if len(ts.gapSpaces) == 0 {
		return
	}
	g := &c.rowLocks.gaps
	for tree := range ts.gapSpaces {
		gs := g.space(tree, false)
		if gs == nil {
			continue
		}
		gs.mu.Lock()
		if h := gs.holds[ts.lockOwner]; h != nil {
			g.total.Add(-int64(len(h.intervals) + len(h.preds)))
			if h.done != nil {
				close(h.done)
			}
			delete(gs.holds, ts.lockOwner)
		}
		gs.mu.Unlock()
	}
	clear(ts.gapSpaces)
}
