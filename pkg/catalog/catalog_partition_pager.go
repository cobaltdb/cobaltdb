package catalog

import (
	"sort"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// partitionPager reads a partitioned table's partition trees as one tree
// of the table's row keys, for the ordered walks (ORDER BY <key> LIMIT n
// read every partition and sorted all rows: 96 ms for ORDER BY id DESC
// LIMIT 5 of 200,000 rows). A key may sit in two partition trees (a row
// an UPDATE moved leaves a tombstone where it was): Get prefers the live
// row, and KeysPage lists such a key once.
type partitionPager struct {
	trees   []btree.TreeStore
	pagers  []keyPager
	columns int
}

// tableKeyPager returns the table's rows as one keyPager: the table tree,
// or a partitionPager over a partitioned table's trees (nil, false when a
// tree lists no keys in order).
func (c *Catalog) tableKeyPager(table *TableDef) (keyPager, bool) {
	if table.Partition == nil {
		tree, ok := c.tableTreeForRead(table.Name, c.tableTrees[table.Name]).(keyPager)
		return tree, ok
	}
	p := &partitionPager{columns: len(table.Columns)}
	for _, name := range table.getPartitionTreeNames() {
		tree, exists := c.tableTrees[name]
		if !exists {
			continue
		}
		tree = c.tableTreeForRead(name, tree)
		kp, ok := tree.(keyPager)
		if !ok {
			return nil, false
		}
		p.trees = append(p.trees, tree)
		p.pagers = append(p.pagers, kp)
	}
	if len(p.pagers) == 0 {
		return nil, false
	}
	return p, true
}

// tableRowCount is the number of keys in the table's trees.
func (c *Catalog) tableRowCount(table *TableDef) int {
	if table.Partition == nil {
		if tree, ok := c.tableTrees[table.Name]; ok {
			return tree.Size()
		}
		return 0
	}
	n := 0
	for _, name := range table.getPartitionTreeNames() {
		if tree, ok := c.tableTrees[name]; ok {
			n += tree.Size()
		}
	}
	return n
}

// KeysPage lists the next n keys of every tree after from, merged.
func (p *partitionPager) KeysPage(from string, n int, desc bool) ([]string, error) {
	var all []string
	for _, kp := range p.pagers {
		keys, err := kp.KeysPage(from, n, desc)
		if err != nil {
			return nil, err
		}
		all = append(all, keys...)
	}
	if desc {
		sort.Sort(sort.Reverse(sort.StringSlice(all)))
	} else {
		sort.Strings(all)
	}
	out := all[:0]
	for i, k := range all {
		if i > 0 && k == all[i-1] {
			continue
		}
		out = append(out, k)
	}
	if len(out) > n {
		out = out[:n]
	}
	return out, nil
}

// Get returns the key's live row, else its tombstone.
func (p *partitionPager) Get(key []byte) ([]byte, error) {
	var found []byte
	var firstErr error
	for _, tree := range p.trees {
		v, err := tree.Get(key)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if storedRowLive(v, p.columns) {
			return v, nil
		}
		if found == nil {
			found = v
		}
	}
	if found != nil {
		return found, nil
	}
	return nil, firstErr
}

// Size is the number of keys in the trees.
func (p *partitionPager) Size() int {
	n := 0
	for _, tree := range p.trees {
		n += tree.Size()
	}
	return n
}

// orderPartitionCandidates puts a partitioned table's index candidates in
// the order MySQL's lookups through its partitions read them: range by
// range of the lookup (an IN list's values each a range, in value order),
// within a range partition by partition, within a partition in index
// order. `WHERE s = 'x'` and `WHERE id BETWEEN 10 AND 30` came back in
// key order across the partitions instead. The column served is guessed
// from the WHERE (the primary key first, else the first indexed column
// it bounds); without one the candidates go partition by partition.
func (c *Catalog) orderPartitionCandidates(table *TableDef, stmt *query.SelectStmt, args []interface{}, keys []string) []string {
	if len(keys) < 2 {
		return keys
	}
	names := table.getPartitionTreeNames()
	var pending map[string]*pendingTreeWrites
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		pending = ts.getPendingWriteMap()
	}
	colIdx, ranges := c.lookupRanges(table, stmt, args)
	// Bound ordered reads take a range in index order; points (=, IN)
	// still come partition by partition, as MySQL reads them.
	_, ordered := orderedPartitionReads.Load(goroutineID())
	if ordered {
		ordered = false
		for _, r := range ranges {
			if r.lo == nil || r.hi == nil || compareValues(r.lo, r.hi) != 0 {
				ordered = true
				break
			}
		}
	}
	type placed struct {
		key   string
		group int
		part  int
		value interface{}
	}
	out := make([]placed, 0, len(keys))
	for _, k := range keys {
		p := placed{key: k, part: len(names)}
		var value []byte
		for i, name := range names {
			var v []byte
			if pw, ok := pending[name].get(k); ok {
				v = pw.Value
			} else if tree, exists := c.tableTrees[name]; exists {
				if got, err := c.tableTreeForRead(name, tree).Get([]byte(k)); err == nil {
					v = got
				}
			}
			if v == nil {
				continue
			}
			if value == nil || storedRowLive(v, len(table.Columns)) {
				p.part, value = i, v
			}
			if storedRowLive(v, len(table.Columns)) {
				break
			}
		}
		if colIdx >= 0 && value != nil {
			if row, live, err := decodeLiveRow(value, len(table.Columns)); err == nil && live && colIdx < len(row) {
				p.value = row[colIdx]
				p.group = rangeOf(ranges, p.value)
			}
		}
		out = append(out, p)
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.group != b.group {
			return a.group < b.group
		}
		if a.part != b.part && !ordered {
			return a.part < b.part
		}
		if colIdx >= 0 {
			if cmp := compareValues(a.value, b.value); cmp != 0 {
				return cmp < 0
			}
		}
		return a.key < b.key
	})
	for i := range out {
		keys[i] = out[i].key
	}
	return keys
}

// lookupRange is one range of a lookup: [lo, hi], nil for no bound.
type lookupRange struct{ lo, hi interface{} }

// rangeOf is the position of the range holding v.
func rangeOf(ranges []lookupRange, v interface{}) int {
	for i, r := range ranges {
		if (r.lo == nil || compareValues(v, r.lo) >= 0) && (r.hi == nil || compareValues(v, r.hi) <= 0) {
			return i
		}
	}
	return len(ranges)
}

// lookupRanges finds the column a lookup of stmt's WHERE serves (its
// position, -1 for none) and its ranges in order.
func (c *Catalog) lookupRanges(table *TableDef, stmt *query.SelectStmt, args []interface{}) (int, []lookupRange) {
	if stmt.Where == nil {
		return -1, nil
	}
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	return c.whereLookupRanges(table, unqualifyIndexExpr(stmt.Where, table.Name, []string{alias}), args)
}

// whereLookupRanges is lookupRanges of a WHERE whose references to the
// table are unqualified.
func (c *Catalog) whereLookupRanges(table *TableDef, where query.Expression, args []interface{}) (int, []lookupRange) {
	// Point lookups (=, IN) before ranges, the primary key first in each
	// (MySQL read `a IN (3, 4) AND id < 60` through a's index).
	best, bestRanges, bestRank := -1, []lookupRange(nil), 4
	for _, cj := range andConjuncts(where) {
		name, ranges, ok := c.conjunctRanges(cj, args)
		if !ok {
			continue
		}
		idx := table.GetColumnIndex(name)
		if idx < 0 {
			continue
		}
		pk := len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], table.Columns[idx].Name)
		if !pk && c.lookupIndexFor(table.Name, table.Columns[idx].Name) == "" {
			continue
		}
		rank := 0
		for _, r := range ranges {
			if r.lo == nil || r.hi == nil || compareValues(r.lo, r.hi) != 0 {
				rank = 2 // a range
				break
			}
		}
		if !pk {
			rank++
		}
		if rank < bestRank {
			best, bestRanges, bestRank = idx, ranges, rank
		}
	}
	sort.SliceStable(bestRanges, func(i, j int) bool {
		a, b := bestRanges[i].lo, bestRanges[j].lo
		if a == nil || b == nil {
			return a == nil && b != nil
		}
		return compareValues(a, b) < 0
	})
	return best, bestRanges
}

// conjunctRanges reads a condition on one column as its ranges: col op
// constant, BETWEEN, IN (constants) and ORs of them.
func (c *Catalog) conjunctRanges(e query.Expression, args []interface{}) (string, []lookupRange, bool) {
	literal := func(x query.Expression) (interface{}, bool) {
		switch x.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
			v := c.extractLiteralValue(x, args)
			return v, v != nil
		}
		return nil, false
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		if x.Operator == query.TokenOr {
			ln, lr, lok := c.conjunctRanges(x.Left, args)
			rn, rr, rok := c.conjunctRanges(x.Right, args)
			if !lok || !rok || !strings.EqualFold(ln, rn) {
				return "", nil, false
			}
			return ln, append(lr, rr...), true
		}
		id, isID := x.Left.(*query.Identifier)
		other := x.Right
		op := x.Operator
		if !isID {
			if id, isID = x.Right.(*query.Identifier); !isID {
				return "", nil, false
			}
			other = x.Left
			op = map[query.TokenType]query.TokenType{query.TokenGt: query.TokenLt, query.TokenGte: query.TokenLte,
				query.TokenLt: query.TokenGt, query.TokenLte: query.TokenGte, query.TokenEq: query.TokenEq}[op]
		}
		v, ok := literal(other)
		if !ok {
			return "", nil, false
		}
		switch op {
		case query.TokenEq:
			return id.Name, []lookupRange{{v, v}}, true
		case query.TokenGt, query.TokenGte:
			return id.Name, []lookupRange{{v, nil}}, true
		case query.TokenLt, query.TokenLte:
			return id.Name, []lookupRange{{nil, v}}, true
		}
	case *query.BetweenExpr:
		id, isID := x.Expr.(*query.Identifier)
		lo, lok := literal(x.Lower)
		hi, hok := literal(x.Upper)
		if isID && !x.Not && lok && hok {
			return id.Name, []lookupRange{{lo, hi}}, true
		}
	case *query.InExpr:
		id, isID := x.Expr.(*query.Identifier)
		if !isID || x.Not || x.Subquery != nil || x.Compare != 0 {
			return "", nil, false
		}
		ranges := make([]lookupRange, 0, len(x.List))
		for _, item := range x.List {
			v, ok := literal(item)
			if !ok {
				return "", nil, false
			}
			ranges = append(ranges, lookupRange{v, v})
		}
		return id.Name, ranges, true
	}
	return "", nil, false
}

// orderedPartitionReads holds goroutines whose lookups of partitioned
// tables come in index order across the partitions, as MySQL's ordered
// index scans give them to INSERT ... SELECT and CREATE TABLE ... SELECT
// (a SELECT reads each range partition by partition).
var orderedPartitionReads sync.Map // goroutine id -> struct{}

// BindOrderedPartitionReads makes the calling goroutine's lookups of
// partitioned tables come in index order until the returned function
// runs.
func BindOrderedPartitionReads() func() {
	gid := goroutineID()
	if _, had := orderedPartitionReads.LoadOrStore(gid, struct{}{}); had {
		return func() {}
	}
	return func() { orderedPartitionReads.Delete(gid) }
}
