package catalog

import (
	"bytes"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streaming GROUP BY. A grouped aggregate kept every row of every group in
// memory (and, before grouping, every raw row of the table): a GROUP BY
// over a large table needed memory for all of it. When each select item is
// a COUNT/SUM/AVG/MIN/MAX (DISTINCT ones keep the set of values seen) or a
// GROUP_CONCAT without DISTINCT or ORDER BY (its strings), none with
// FILTER, or a non-aggregate expression read from the group's first row,
// the table is
// read in key order a batch at a time, each batch grouped as before
// (buildGroupByGroups: decoding, RLS, WHERE and group keys, in parallel)
// and folded into one accumulator per group and aggregate, in the same row
// order, so results (float sums included) are those of the full pass.
// Memory is per group (and distinct value), not per row.

const groupStreamBatch = 8192

var groupStreamOff atomic.Bool

// SetGroupStreaming turns streaming GROUP BY on (the default) or off, for
// tests comparing it with the full pass and for diagnosis; it returns a
// function restoring the previous setting.
func SetGroupStreaming(on bool) (restore func()) {
	prev := !groupStreamOff.Swap(!on)
	return func() { groupStreamOff.Store(!prev) }
}

// groupByStreamable reports whether the query's groups can be accumulated.
func (c *Catalog) groupByStreamable(table *TableDef, stmt *query.SelectStmt, selectCols []selectColInfo, specs []groupBySpec) bool {
	if groupStreamOff.Load() || table.Partition != nil || table.Type == "foreign" || stmt.AsOf != nil {
		return false
	}
	cols, _, ok := withEmbeddedAggregates(stmt, selectCols)
	if !ok || !streamableAggregates(cols, true) || c.distinctApproxSums(cols, table.Columns) {
		return false
	}
	return !c.groupsReadBackward(table, stmt, specs) || backwardFoldable(table, cols)
}

// distinctApproxSums reports whether a SUM/AVG(DISTINCT) of cols has a
// DOUBLE argument over columns: its distinct values are added in sorted
// order (sortedDistinctNumbers), which the folder, adding them as met,
// does not follow. Without columns (a grouped join, whose columns are
// known only once it runs) every SUM/AVG(DISTINCT) counts.
func (c *Catalog) distinctApproxSums(cols []selectColInfo, columns []ColumnDef) bool {
	for _, ci := range cols {
		if !ci.isAggregate || !ci.isDistinct || (ci.aggregateType != "SUM" && ci.aggregateType != "AVG") {
			continue
		}
		if columns == nil || c.withMinMaxFold(ci, columns).approxArg {
			return true
		}
	}
	return false
}

// backwardFoldable reports whether groups read backward (groupsReadBackward:
// each group's rows in descending key order) can be folded from the
// table's rows read forward, as the folder in backward mode folds them
// (groupFolder.backward: the last row met is the first row, a later equal
// MIN/MAX value wins, held rows are reversed): every aggregate's value must
// not depend on the order of its values otherwise. Floating sums and a
// GROUP_CONCAT without ORDER BY or DISTINCT do. Before, such a query held
// every row of the table: SELECT k, MIN(id) FROM t GROUP BY k ORDER BY k
// DESC LIMIT 3 over an index on k peaked at 964 MB for 1M rows.
func backwardFoldable(table *TableDef, cols []selectColInfo) bool {
	for _, ci := range cols {
		if !ci.isAggregate {
			continue
		}
		switch ci.aggregateType {
		case "COUNT", "MIN", "MAX":
		case "GROUP_CONCAT":
			if !heldAggregate(ci) {
				return false
			}
		case "SUM", "AVG":
			idx := table.GetColumnIndex(ci.aggregateCol)
			if ci.approxArg || ci.aggregateExpr != nil || idx < 0 || !exactSumColumnDef(table.Columns[idx]) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// streamableAggregates reports whether every aggregate column folds into
// an accumulator (plain COUNT/SUM/AVG/MIN/MAX) and the others read the
// group's first row. selectCols are a folder's columns
// (withEmbeddedAggregates): items with embedded aggregates read theirs.
// With held, a GROUP_CONCAT with ORDER BY or DISTINCT may be one too, in
// the select list or inside an item, which holds its rows' columns
// (heldAggregate; single-table groups only).
func streamableAggregates(selectCols []selectColInfo, held bool) bool {
	for _, ci := range selectCols {
		if ci.isWindow {
			return false
		}
		if !ci.isAggregate {
			continue
		}
		if heldAggregate(ci) && held && ci.aggregateFilter == nil && (ci.aggregateSepExpr == nil || ci.aggregateSepOK) {
			continue
		}
		if ci.aggregateFilter != nil || len(ci.aggregateOrderBy) > 0 {
			return false
		}
		switch ci.aggregateType {
		case "COUNT":
			if len(ci.aggregateArgs) > 1 && !ci.isDistinct {
				return false
			}
		case "SUM", "AVG", "MIN", "MAX":
		case "GROUP_CONCAT":
			// A separator read from the rows is evaluated per group by
			// the full pass.
			if ci.isDistinct || (ci.aggregateSepExpr != nil && !ci.aggregateSepOK) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// groupAcc accumulates one aggregate of one group, as computeAggregateValue
// reduces the group's values.
// Each group holds one per aggregate, so the rarely used parts are
// behind pointers: with all of them inline a COUNT(*) group took 136
// bytes of accumulator (1M groups of GROUP BY c peaked at 1.2 GB).
type groupAcc struct {
	count int64
	sum   *sumAccumulator // SUM, AVG
	ext   interface{}     // MIN/MAX
	more  *groupAccMore   // DISTINCT, GROUP_CONCAT
}

type groupAccMore struct {
	seen  map[string]struct{}    // DISTINCT: the values met (keys detached)
	vals  map[string]interface{} // DISTINCT SUM/AVG with a spill: the values met by key
	parts []string               // GROUP_CONCAT (detached)
	plen  int                    // GROUP_CONCAT: length of the parts joined
	cut   bool                   // GROUP_CONCAT: past group_concat_max_len, later parts dropped
	held  []interface{}          // heldAggregate: each row's held columns (groupFolder.heldCols) in turn, detached
	done  bool                   // heldAggregate: the value is computed (groupAcc.ext)
}

// heldAggregate reports a GROUP_CONCAT whose value depends on the order
// or repeats of all its group's rows (ORDER BY, DISTINCT): a streamed
// group holds the columns its argument, ORDER BY and separator read for
// each row, and its value is computed from them as the full pass computes
// it (groupFolder.finishHeld, groupAggregateValue), not from the whole
// rows: SELECT k, GROUP_CONCAT(DISTINCT c ORDER BY c) ... GROUP BY k held
// every row of the table.
func heldAggregate(ci selectColInfo) bool {
	return ci.aggregateType == "GROUP_CONCAT" && (len(ci.aggregateOrderBy) > 0 || ci.isDistinct)
}

// groupState is one group: its first row (non-aggregate items, HAVING,
// ordering) and its accumulators, one per aggregate select column (in
// one1 for a single aggregate, allocated with the state).
type groupState struct {
	first []interface{}
	accs  []groupAcc
	one1  [1]groupAcc
	seq   int64 // order of first appearance (spilled groups are put back by it)
}

// aggregateIndexes maps each select column to its accumulator (-1: not
// an aggregate), as newGroupFolder numbers them.
func aggregateIndexes(selectCols []selectColInfo) []int {
	idx := make([]int, len(selectCols))
	n := 0
	for i, ci := range selectCols {
		idx[i] = -1
		if ci.isAggregate {
			idx[i] = n
			n++
		}
	}
	return idx
}

// detachValue copies a value that may share its bytes with a scanned row
// (decoded strings alias the row's bytes, which share large blocks).
func detachValue(v interface{}) interface{} {
	switch x := v.(type) {
	case string:
		return strings.Clone(x)
	case StringBox:
		if x.ptr == nil {
			return x
		}
		s := strings.Clone(*x.ptr)
		return StringBox{ptr: &s}
	case []byte:
		return bytes.Clone(x)
	case query.Decimal:
		return query.Decimal(strings.Clone(string(x)))
	case query.JSONText:
		return query.JSONText(strings.Clone(string(x)))
	}
	return v
}

// detachRowWithin is detachRow, except that a text value found in key
// takes key's bytes instead of a copy (equal bytes are the same value).
func detachRowWithin(row []interface{}, keep []bool, key string) []interface{} {
	out := make([]interface{}, len(row))
	for i, v := range row {
		if keep != nil && (i >= len(keep) || !keep[i]) {
			continue
		}
		out[i] = detachValueWithin(v, key)
	}
	return out
}

// detachValueWithin is detachValue, except that a text value found in key
// takes key's bytes.
func detachValueWithin(v interface{}, key string) interface{} {
	switch x := v.(type) {
	case string:
		if j := strings.Index(key, x); j >= 0 {
			return key[j : j+len(x)]
		}
	case StringBox:
		if x.ptr != nil {
			if j := strings.Index(key, *x.ptr); j >= 0 {
				sub := key[j : j+len(*x.ptr)]
				return StringBox{ptr: &sub}
			}
		}
	}
	return detachValue(v)
}

// DetachRow copies row, its values detached from the scan's buffers, so it
// may be kept after a row sink returns.
func DetachRow(row []interface{}) []interface{} { return detachRow(row, nil) }

// detachRow copies the columns keep marks (nil: every column) of row; the
// others are left NULL.
func detachRow(row []interface{}, keep []bool) []interface{} {
	out := make([]interface{}, len(row))
	for i, v := range row {
		if keep == nil || (i < len(keep) && keep[i]) {
			out[i] = detachValue(v)
		}
	}
	return out
}

// firstRowColumns marks the columns a group's first row must keep: those
// the non-aggregate items, HAVING and the GROUP BY read (aggregates read
// each row as it streams by). nil keeps every column (a star, or a name it
// cannot place: a non-aggregate item without an index or expression).
// Names are collected anywhere in the expressions,
// subqueries included, so extra columns may be kept but none is missed.
func firstRowColumns(table *TableDef, stmt *query.SelectStmt, selectCols []selectColInfo, specs []groupBySpec) []bool {
	keep := make([]bool, len(table.Columns))
	all := false
	visit := func(v reflect.Value, depth int) {
		visitColumnNames(v, depth, func(name string) {
			if idx := table.GetColumnIndex(name); idx >= 0 {
				keep[idx] = true
			}
		})
	}
	for i, ci := range selectCols {
		if ci.isAggregate {
			continue
		}
		if ci.index >= 0 && ci.index < len(keep) {
			keep[ci.index] = true
		}
		expr := selectItemExpr(stmt, ci, i)
		if expr != nil {
			visit(reflect.ValueOf(expr), 0)
		} else if ci.index < 0 && ci.originalExpr == nil {
			all = true
		}
		if ci.originalExpr != nil {
			visit(reflect.ValueOf(ci.originalExpr), 0)
		}
	}
	if stmt.Having != nil {
		visit(reflect.ValueOf(stmt.Having), 0)
	}
	for _, spec := range specs {
		if spec.index >= 0 && spec.index < len(keep) {
			keep[spec.index] = true
		}
		if spec.expr != nil {
			visit(reflect.ValueOf(spec.expr), 0)
		}
	}
	if all {
		return nil
	}
	return keep
}

// visitColumnNames calls mark with every column name an expression names
// (an identifier's name, a qualified identifier's column), subqueries
// included. COUNT(*)'s star names none.
func visitColumnNames(v reflect.Value, depth int, mark func(string)) {
	if depth > 64 || !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return
		}
		switch x := v.Interface().(type) {
		case *query.Identifier:
			mark(x.Name)
			return
		case *query.QualifiedIdentifier:
			mark(x.Column)
			return
		case *query.StarExpr:
			return // COUNT(*) reads no column; a SELECT * item has its own index
		}
		visitColumnNames(v.Elem(), depth+1, mark)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				visitColumnNames(v.Field(i), depth+1, mark)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			visitColumnNames(v.Index(i), depth+1, mark)
		}
	}
}

// groupFolder folds rows into their groups' accumulators, in row order, as
// computeAggregateValue reduces a group's values. input reads the argument
// of the aggregate select column i from a row.
type groupFolder struct {
	selectCols []selectColInfo
	folded     []selectColInfo
	aggIdx     []int // select column -> accumulator (-1: not an aggregate)
	nAgg       int
	keep       []bool // columns a group's first row keeps (nil: all)
	kept       []int  // with keep, those columns: first rows hold only their values
	input      func(i int, ci selectColInfo, row []interface{}) (interface{}, bool, error)
	concatMax  int // the bound group_concat_max_len, -1 for none

	accCols  []int                       // accumulator -> select column
	embedded map[int][]embeddedAggregate // select items' aggregate calls (catalog_group_embedded.go)
	spill    *groupSpill                 // groups written to runs past groupSpillBytes (catalog_group_spill.go)
	heldCols []int                       // columns heldAggregate rows keep (nil: none held)
	width    int                         // a row's width (heldCols put back in place)
	held     func(ci selectColInfo, rows [][]interface{}) (interface{}, error)
	bytes    int64 // estimated size of the groups held
	nextSeq  int64
	backward bool // groups read backward (backwardFoldable): rows are fed forward, the last one is first
}

func newGroupFolder(c *Catalog, selectCols []selectColInfo, columns []ColumnDef, keep []bool, input func(int, selectColInfo, []interface{}) (interface{}, bool, error)) *groupFolder {
	g := &groupFolder{selectCols: selectCols, folded: make([]selectColInfo, len(selectCols)), aggIdx: aggregateIndexes(selectCols), keep: keep, input: input, concatMax: -1}
	if keep != nil {
		g.kept = []int{}
		for i, k := range keep {
			if k {
				g.kept = append(g.kept, i)
			}
		}
	}
	if v, ok := groupConcatMaxLens.Load(goroutineID()); ok {
		g.concatMax = v.(int)
	}
	for i, ci := range selectCols {
		if ci.isAggregate {
			g.folded[i] = c.withMinMaxFold(ci, columns)
			g.nAgg++
			g.accCols = append(g.accCols, i)
		}
	}
	return g
}

// newState starts a group at its first row (kept detached from the scan):
// a text value written whole in the group's key shares the key's bytes
// (a GROUP BY of a text column held each group's value twice). With keep,
// only the kept columns' values are held, in column order (firstRow puts
// them back in place): a row as wide as the table cost 16 bytes per
// column per group, most of them NULL.
func (g *groupFolder) newState(row []interface{}, key string) *groupState {
	st := &groupState{seq: g.nextSeq}
	g.nextSeq++
	if g.kept != nil {
		st.first = make([]interface{}, len(g.kept))
		for j, i := range g.kept {
			if i < len(row) {
				st.first[j] = detachValueWithin(row[i], key)
			}
		}
	} else {
		st.first = detachRowWithin(row, nil, key)
	}
	if g.nAgg == 1 {
		st.accs = st.one1[:]
	} else {
		st.accs = make([]groupAcc, g.nAgg)
	}
	for i, ci := range g.folded {
		if g.aggIdx[i] < 0 {
			continue
		}
		switch ci.aggregateType {
		case "SUM":
			st.accs[g.aggIdx[i]].sum = &sumAccumulator{approx: ci.approxArg, declScale: ci.argScale, hasDecl: ci.argScaleOK, roundArg: ci.roundArg, quiet: ci.quietArg}
		case "AVG":
			st.accs[g.aggIdx[i]].sum = &sumAccumulator{approx: ci.approxArg, declScale: ci.argScale, hasDecl: ci.argScaleOK, roundArg: ci.roundArg, quiet: ci.quietArg}
		case "GROUP_CONCAT":
			st.accs[g.aggIdx[i]].more = &groupAccMore{}
		}
		if ci.isDistinct && st.accs[g.aggIdx[i]].more == nil {
			st.accs[g.aggIdx[i]].more = &groupAccMore{}
		}
	}
	if g.spill != nil {
		g.noteStateBytes(key, st)
	}
	return st
}

// setFirst makes row, met after the group's first row, its first row
// (backward mode: the last row met is the first of a backward read).
func (g *groupFolder) setFirst(st *groupState, row []interface{}, key string) {
	if g.kept == nil {
		st.first = detachRowWithin(row, nil, key)
		return
	}
	for j, i := range g.kept {
		st.first[j] = nil
		if i < len(row) {
			st.first[j] = detachValueWithin(row[i], key)
		}
	}
}

// replaces reports whether a MIN/MAX value comparing cmp with the one
// held replaces it (want: -1 for MIN, 1 for MAX): the first of equal
// values found stays (minMaxCompare), the last one in backward mode.
func (g *groupFolder) replaces(cmp, want int) bool {
	return cmp == want || (g.backward && cmp == 0)
}

// firstRow is the group's first row as wide as the table, its columns not
// kept NULL.
func (g *groupFolder) firstRow(st *groupState) []interface{} {
	if g.kept == nil {
		return st.first
	}
	row := make([]interface{}, len(g.keep))
	for j, i := range g.kept {
		row[i] = st.first[j]
	}
	return row
}

// feed adds row to the group's accumulators.
func (g *groupFolder) feed(st *groupState, row []interface{}) error {
	for i, ci := range g.selectCols {
		if !ci.isAggregate {
			continue
		}
		acc := &st.accs[g.aggIdx[i]]
		if ci.aggregateType == "COUNT" && ci.aggregateCol == "*" && !ci.isDistinct {
			acc.count++
			continue
		}
		if heldAggregate(ci) {
			acc.more.held = g.appendHeld(acc.more.held, row)
			continue
		}
		v, ok, err := g.input(i, ci, row)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if ci.isDistinct && ci.aggregateType != "MIN" && ci.aggregateType != "MAX" {
			// SUM/AVG(DISTINCT x) of a DECIMAL x: values at x's scale
			// (distinctDecimalArgs); folded holds the argument's scale.
			if f := g.folded[i]; (f.aggregateType == "SUM" || f.aggregateType == "AVG") && f.argScaleOK && !f.approxArg {
				v = distinctDecimalArg(v, f.argScale)
			}
			// The first of equal values counts (distinctAggregateValues),
			// keyed as computeAggregateValue keys them.
			if v == nil || !g.noteDistinct(acc.more, ci, v) {
				continue
			}
		}
		g.foldValue(acc, i, ci, v)
	}
	return nil
}

var heldGroupValues atomic.Int64

// HeldGroupValues returns how many heldAggregate values streamed groups
// computed from their held columns so far.
func HeldGroupValues() int64 { return heldGroupValues.Load() }

// appendHeld appends row's held columns, detached, in heldCols order: one
// slice per group, not one per row.
func (g *groupFolder) appendHeld(held, row []interface{}) []interface{} {
	start := len(held)
	for _, i := range g.heldCols {
		var v interface{}
		if i < len(row) {
			v = detachValue(row[i])
		}
		held = append(held, v)
	}
	g.bytes += sortRowSize(held[start:], 0) - 64
	return held
}

// finishHeld computes the group's heldAggregate values from their rows
// (each put back as wide as the table) and drops the rows.
func (g *groupFolder) finishHeld(st *groupState) error {
	if g.held == nil {
		return nil
	}
	for i, ci := range g.selectCols {
		if !ci.isAggregate || !heldAggregate(ci) {
			continue
		}
		acc := &st.accs[g.aggIdx[i]]
		if acc.more.done {
			continue
		}
		n := len(g.heldCols)
		var rows [][]interface{}
		if n > 0 {
			rows = make([][]interface{}, len(acc.more.held)/n)
		}
		for r := range rows {
			row := make([]interface{}, g.width)
			for j, c := range g.heldCols {
				row[c] = acc.more.held[r*n+j]
			}
			rows[r] = row
		}
		if g.backward {
			for a, b := 0, len(rows)-1; a < b; a, b = a+1, b-1 {
				rows[a], rows[b] = rows[b], rows[a]
			}
		}
		v, err := g.held(ci, rows)
		if err != nil {
			return err
		}
		acc.ext, acc.more.held, acc.more.done = v, nil, true
		heldGroupValues.Add(1)
	}
	return nil
}

// noteDistinct records v among the values a DISTINCT aggregate met; false
// when an equal value came first. With a spill, SUM/AVG keep the values
// too: a group's values are counted again from the runs
// (catalog_group_distinct_spill.go).
func (g *groupFolder) noteDistinct(m *groupAccMore, ci selectColInfo, v interface{}) bool {
	k := distinctNumberKey(ci.aggregateType, v)
	if g.spill != nil && ci.aggregateType != "COUNT" {
		if _, dup := m.vals[k]; dup {
			return false
		}
		if m.vals == nil {
			m.vals = make(map[string]interface{})
		}
		m.vals[strings.Clone(k)] = detachValue(v)
		g.bytes += int64(72 + len(k))
		return true
	}
	if _, dup := m.seen[k]; dup {
		return false
	}
	if m.seen == nil {
		m.seen = make(map[string]struct{})
	}
	m.seen[strings.Clone(k)] = struct{}{}
	g.bytes += int64(48 + len(k))
	return true
}

// foldValue adds v, the argument of the aggregate select column i (ci),
// to its accumulator.
func (g *groupFolder) foldValue(acc *groupAcc, i int, ci selectColInfo, v interface{}) {
	switch ci.aggregateType {
	case "COUNT":
		if v != nil {
			acc.count++
		}
	case "SUM":
		acc.sum.add(v)
	case "AVG":
		if v != nil {
			if _, num := toFloat64(quietArithmeticOperand(v)); num {
				acc.sum.add(v)
				acc.count++
			}
		}
	case "MIN":
		if v != nil && (acc.ext == nil || g.replaces(minMaxCompare(g.folded[i].folds, v, acc.ext), -1)) {
			acc.ext = detachValue(v)
		}
	case "MAX":
		if v != nil && (acc.ext == nil || g.replaces(minMaxCompare(g.folded[i].folds, v, acc.ext), 1)) {
			acc.ext = detachValue(v)
		}
	case "GROUP_CONCAT":
		// Parts past the one that passes group_concat_max_len are cut
		// from the result (capGroupConcat): they are not kept.
		if m := acc.more; v != nil && !m.cut {
			part := strings.Clone(ValueToStringKey(v))
			if len(m.parts) > 0 {
				m.plen += len(groupConcatSeparatorFromInfo(ci))
			}
			m.plen += len(part)
			m.parts = append(m.parts, part)
			m.cut = g.concatMax >= 0 && m.plen > g.concatMax
			g.bytes += int64(16 + len(part))
		}
	}
}

// aggregateResult is the value of the aggregate select column ci, whose
// accumulator is k (aggregateIndexes).
func (st *groupState) aggregateResult(k int, ci selectColInfo) interface{} {
	acc := &st.accs[k]
	switch ci.aggregateType {
	case "COUNT":
		return acc.count
	case "SUM":
		return acc.sum.result()
	case "AVG":
		return acc.sum.average(acc.count)
	case "GROUP_CONCAT":
		if acc.more.done {
			return acc.ext // heldAggregate (finishHeld)
		}
		if len(acc.more.parts) == 0 {
			return nil
		}
		return capGroupConcat(acc.more.parts, groupConcatSeparatorFromInfo(ci))
	}
	return acc.ext // MIN, MAX
}

// streamGroups reads the table in batches and accumulates its groups. It
// returns the groups' order of first appearance, their states and the
// folder that made them (its firstRow gives a state's first row). When
// the folder spilled groups to runs (groupFolder.spilled), the states are
// the groups held at the end and the order is nil: the caller makes the
// result rows with spilledGroupResultRows, which closes the spill.
func (c *Catalog) streamGroups(table *TableDef, stmt *query.SelectStmt, args []interface{}, specs []groupBySpec, selectCols []selectColInfo) ([]string, map[string]*groupState, *groupFolder, error) {
	states := make(map[string]*groupState)
	var order []string
	cols, embedded, _ := withEmbeddedAggregates(stmt, selectCols)
	g := newGroupFolder(c, cols, table.Columns, firstRowColumns(table, stmt, selectCols, specs), func(_ int, ci selectColInfo, row []interface{}) (interface{}, bool, error) {
		var evalErr error
		v, ok := c.collectAggregateInput(ci, row, table.Columns, args, func() (interface{}, bool) {
			if ci.aggregateExpr != nil {
				v, err := evaluateExpression(c, row, table.Columns, ci.aggregateExpr, args)
				if err != nil {
					evalErr = err // MySQL reports the error as is
				}
				return v, err == nil
			}
			if idx := table.GetColumnIndex(ci.aggregateCol); idx >= 0 && idx < len(row) {
				return row[idx], true
			}
			return nil, false
		})
		return v, ok, evalErr
	})
	g.embedded = embedded
	g.backward = c.groupsReadBackward(table, stmt, specs)
	g.holdColumns(c, table, cols, args)
	g.spill = c.newGroupSpill(table, cols)
	process := func(batch [][]byte) error {
		groups, batchOrder, err := c.buildGroupByGroups(table, stmt, args, specs, batch)
		if err != nil {
			return err
		}
		for _, key := range batchOrder {
			rows := groups[key]
			st := states[key]
			fresh := st == nil
			if fresh {
				st = g.newState(rows[0], key)
				states[key] = st
				if !g.spilled() {
					order = append(order, key)
				}
			}
			for _, row := range rows {
				if err := g.feed(st, row); err != nil {
					return err
				}
			}
			if g.backward && (len(rows) > 1 || !fresh) {
				g.setFirst(st, rows[len(rows)-1], key)
			}
		}
		if s := g.spill; s != nil && !s.off {
			if limit := groupSpillBytes.Load(); limit > 0 && g.bytes >= limit {
				written, err := g.spillGroups(states)
				if err != nil {
					return err
				}
				if written {
					states = make(map[string]*groupState)
					order = nil
					g.bytes = 0
				}
			}
		}
		return nil
	}
	if err := c.streamTableValues(table, process); err != nil {
		g.spill.close()
		return nil, nil, nil, err
	}
	if g.spilled() {
		order = nil
	} else {
		g.spill.close()
		g.spill = nil
	}
	return order, states, g, nil
}

// firstRowGroups gives streamed groups' first rows as one-row groups (for
// groupOrderByKey).
func firstRowGroups(g *groupFolder, states map[string]*groupState, order []string) map[string][][]interface{} {
	groups := make(map[string][][]interface{}, len(order))
	for _, k := range order {
		groups[k] = [][]interface{}{g.firstRow(states[k])}
	}
	return groups
}

// streamTableValues passes the table's raw rows, the transaction's own
// writes merged in, in key order to fn a batch at a time. The values are
// valid only during the call.
func (c *Catalog) streamTableValues(table *TableDef, fn func([][]byte) error) error {
	cc := c.newCancelCheck()
	trees, err := c.getTableTreesForScan(table)
	if err != nil {
		return err
	}
	pending := map[string][]byte{}
	if ts := c.getCurrentTxn(); ts != nil {
		for k, pw := range ts.pendingRowWrites(table) {
			pending[k] = pw.Value
		}
	}
	pkeys := make([]string, 0, len(pending))
	for k := range pending {
		pkeys = append(pkeys, k)
	}
	sort.Strings(pkeys)
	batch := make([][]byte, 0, groupStreamBatch)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if cc.canceled() {
			return cc.err()
		}
		err := fn(batch)
		batch = batch[:0]
		return err
	}
	emit := func(v []byte) error {
		batch = append(batch, v)
		if len(batch) == groupStreamBatch {
			return flush()
		}
		return nil
	}
	pi := 0
	used := map[string]bool{}
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("select: failed to scan table %s: %w", table.Name, err)
		}
		for iter.HasNext() {
			k, v, err := iter.NextString()
			if err != nil {
				iter.Close()
				return fmt.Errorf("select: failed to read table %s: %w", table.Name, err)
			}
			for pi < len(pkeys) && pkeys[pi] < k {
				if err := emit(pending[pkeys[pi]]); err != nil {
					iter.Close()
					return err
				}
				pi++
			}
			if pv, own := pending[k]; own {
				if len(trees) > 1 {
					// A key in two partition trees (a moved row's
					// tombstone): the transaction's version once.
					if used[k] {
						continue
					}
					used[k] = true
				}
				v = pv // the transaction's version of the row
				if pi < len(pkeys) && pkeys[pi] == k {
					pi++
				}
			}
			if err := emit(v); err != nil {
				iter.Close()
				return err
			}
		}
		iter.Close()
	}
	for ; pi < len(pkeys); pi++ {
		if err := emit(pending[pkeys[pi]]); err != nil {
			return err
		}
	}
	return flush()
}

// groupStateResultRows is computeGroupResultRows over accumulated groups.
//
// Each group's state is dropped once its row is made, so the states and
// the result rows are not all held at once; with em the rows go to it
// and none are returned.
func (c *Catalog) groupStateResultRows(g *groupFolder, states map[string]*groupState, order []string, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef, args []interface{}, em *groupRowEmitter) ([][]interface{}, error) {
	aggIdx := aggregateIndexes(selectCols)
	resultRows := make([][]interface{}, 0, len(order))
	for _, gk := range order {
		st := states[gk]
		delete(states, gk)
		resultRow, keep, err := c.groupStateRow(g, st, aggIdx, stmt, selectCols, table, args)
		if err != nil {
			return nil, err
		}
		switch {
		case !keep:
		case em != nil:
			if err := em.add(resultRow); err != nil {
				return nil, err
			}
		default:
			resultRows = append(resultRows, resultRow)
		}
	}
	return resultRows, nil
}

// groupStateRow is a group's result row; keep is false when HAVING drops
// it.
func (c *Catalog) groupStateRow(g *groupFolder, st *groupState, aggIdx []int, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef, args []interface{}) ([]interface{}, bool, error) {
	if err := g.finishHeld(st); err != nil {
		return nil, false, err
	}
	first := g.firstRow(st)
	resultRow := make([]interface{}, len(selectCols))
	for i, ci := range selectCols {
		if ci.isAggregate {
			resultRow[i] = st.aggregateResult(aggIdx[i], ci)
			if joined, ok := resultRow[i].(string); ok && ci.aggregateType == "GROUP_CONCAT" && len(joined) > maxStringResultLen {
				resultRow[i] = joined[:maxStringResultLen]
			}
			continue
		}
		if ci.hasEmbeddedAgg {
			val, err := c.embeddedAggregateValue(g, st, i, ci, first, table.Columns, args)
			if err != nil {
				return nil, false, err
			}
			resultRow[i] = val
			continue
		}
		if ci.index >= 0 && ci.index < len(first) {
			resultRow[i] = first[ci.index]
		} else if ci.index == -1 {
			if expr := selectItemExpr(stmt, ci, i); expr != nil {
				if ae, ok := expr.(*query.AliasExpr); ok {
					expr = ae.Expr
				}
				val, err := evaluateExpression(c, first, table.Columns, expr, args)
				if err != nil {
					return nil, false, err
				}
				resultRow[i] = val
			}
		}
	}
	if stmt.Having != nil {
		matched, err := evaluateHaving(c, resultRow, selectCols, table.Columns, first, stmt.Having, args)
		if err != nil {
			return nil, false, err
		}
		if !matched {
			return nil, false, nil
		}
	}
	return resultRow, true, nil
}

// holdColumns sets up the folder's heldAggregate columns: the table
// columns their arguments, ORDER BY items and separators name (all of
// them for a name it cannot place), and the computation of their values.
func (g *groupFolder) holdColumns(c *Catalog, table *TableDef, cols []selectColInfo, args []interface{}) {
	keep := make([]bool, len(table.Columns))
	any, all := false, false
	visit := func(e interface{}) {
		visitColumnNames(reflect.ValueOf(e), 0, func(name string) {
			if idx := table.GetColumnIndex(name); idx >= 0 {
				keep[idx] = true
			} else {
				all = true
			}
		})
	}
	for _, ci := range cols {
		if !ci.isAggregate || !heldAggregate(ci) {
			continue
		}
		any = true
		if ci.aggregateCol != "" && ci.aggregateCol != "*" {
			if idx := table.GetColumnIndex(ci.aggregateCol); idx >= 0 {
				keep[idx] = true
			} else if ci.aggregateExpr == nil {
				all = true
			}
		}
		if ci.aggregateExpr != nil {
			visit(ci.aggregateExpr)
		}
		for _, a := range ci.aggregateArgs {
			visit(a)
		}
		for _, ob := range ci.aggregateOrderBy {
			if ob != nil {
				visit(ob.Expr)
			}
		}
		if ci.aggregateSepExpr != nil {
			visit(ci.aggregateSepExpr)
		}
	}
	if !any {
		return
	}
	g.width = len(table.Columns)
	g.heldCols = []int{}
	for i, k := range keep {
		if k || all {
			g.heldCols = append(g.heldCols, i)
		}
	}
	if len(g.heldCols) == 0 && g.width > 0 {
		// GROUP_CONCAT('x' ORDER BY 1) reads no column, but repeats per
		// row: hold one column to count them.
		g.heldCols = []int{0}
	}
	g.held = func(ci selectColInfo, rows [][]interface{}) (interface{}, error) {
		return c.groupAggregateValue(ci, rows, table, args)
	}
}
