package catalog

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

// Joins read every row of each table into memory before the join passes
// and the WHERE filtered them: with paged trees a join of a large table
// held all of it (1M rows: ~800 MB) even when the WHERE kept a few rows of
// it. joinTableFilters finds the conditions that read one base table only,
// and that table's read drops the rows they rule out, as MySQL's optimizer
// attaches such conditions to a table:
//
//   - WHERE conjuncts over the main table, or over a table brought in by
//     an inner join (a LEFT join's table is null-extended: a WHERE on it
//     must see the NULL rows);
//   - ON conjuncts of an inner or LEFT join over that join's table alone
//     (rows of the table failing them never match).
//
// Statements with RIGHT or FULL joins, AS OF and conjuncts that are not
// safe to evaluate out of their place (wherePrefilterSafe: subqueries,
// functions with side effects) are left alone. The read only screens
// rows: the WHERE and ON keep every conjunct and run as before on the
// joined rows. The screen is quiet (quietRowFilter): a row whose
// condition raises an error, a warning or a strict conversion error is
// kept, so the statement reports them as it did, and only rows the
// condition rules out cleanly are dropped.

// rowFilter reports whether a row is kept.
type rowFilter func(row []interface{}) (bool, error)

// joinFilters are the screening conditions of a join statement's tables.
type joinFilters struct {
	main  query.Expression   // the FROM table's, nil for none
	joins []query.Expression // per join, nil for none
}

func (f joinFilters) join(i int) query.Expression {
	if i < len(f.joins) {
		return f.joins[i]
	}
	return nil
}

// joinPushdownOff turns the pushdown off (tests compare both paths).
var joinPushdownOff bool

// SetJoinPushdown turns the join condition pushdown on or off and returns
// a function restoring the previous setting (tests).
func SetJoinPushdown(on bool) func() {
	old := joinPushdownOff
	joinPushdownOff = !on
	return func() { joinPushdownOff = old }
}

type pushdownRef struct {
	alias string    // lower-cased alias, or name
	table *TableDef // nil: not a base table (derived, CTE, view, ...)
}

func isInnerJoinType(t query.TokenType) bool {
	switch t {
	case query.TokenCross, query.TokenInner, query.TokenJoin, 0:
		return true
	}
	return false
}

// joinTableFilters works out the screening conditions of stmt's tables.
func (c *Catalog) joinTableFilters(stmt *query.SelectStmt) joinFilters {
	none := joinFilters{}
	if joinPushdownOff || stmt == nil || stmt.From == nil || stmt.AsOf != nil || len(stmt.Joins) == 0 {
		return none
	}
	refs := make([]pushdownRef, 0, len(stmt.Joins)+1)
	seen := map[string]bool{}
	add := func(ref *query.TableRef) bool {
		if ref == nil {
			return false
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		key := strings.ToLower(name)
		if key == "" || seen[key] {
			return false
		}
		seen[key] = true
		refs = append(refs, pushdownRef{alias: key, table: c.joinBaseTable(ref)})
		return true
	}
	if !add(stmt.From) {
		return none
	}
	for _, j := range stmt.Joins {
		if j == nil || j.Type == query.TokenRight || j.Type == query.TokenFull || j.Type == query.TokenOuter {
			return none
		}
		if !add(j.Table) {
			return none
		}
	}
	allBase := true
	for _, r := range refs {
		if r.table == nil {
			allBase = false
		}
	}
	// target returns the position of the one table e reads, or -1.
	target := func(e query.Expression) int {
		if !c.wherePrefilterSafe(e) {
			return -1
		}
		pos := -1
		ok := true
		visitColumnRefs(e, func(qual, name string) {
			p := -1
			if qual != "" {
				q := strings.ToLower(qual)
				for i, r := range refs {
					if r.alias == q {
						p = i
						break
					}
				}
				if p >= 0 && refs[p].table != nil && refs[p].table.GetColumnIndex(name) < 0 {
					p = -1
				}
			} else if allBase {
				for i, r := range refs {
					if r.table.GetColumnIndex(name) >= 0 {
						if p >= 0 { // ambiguous: left for the WHERE to report
							p = -1
							break
						}
						p = i
					}
				}
			}
			if p < 0 || (pos >= 0 && p != pos) {
				ok = false
				return
			}
			pos = p
		})
		if !ok || pos < 0 || refs[pos].table == nil {
			return -1
		}
		return pos
	}

	out := joinFilters{joins: make([]query.Expression, len(stmt.Joins))}
	pushed := map[query.Expression]bool{}
	push := func(pos int, conj query.Expression) {
		// whereConditionsIntoJoins copies WHERE conjuncts into ON: once.
		if pushed[conj] {
			return
		}
		pushed[conj] = true
		if pos == 0 {
			out.main = andExpr(out.main, conj)
		} else {
			out.joins[pos-1] = andExpr(out.joins[pos-1], conj)
		}
	}
	for _, conj := range whereConjuncts(stmt.Where) {
		if pos := target(conj); pos == 0 || (pos > 0 && isInnerJoinType(stmt.Joins[pos-1].Type)) {
			push(pos, conj)
		}
	}
	for i, j := range stmt.Joins {
		if j.Condition == nil || j.Natural || len(j.Using) > 0 || (!isInnerJoinType(j.Type) && j.Type != query.TokenLeft) {
			continue
		}
		for _, conj := range whereConjuncts(j.Condition) {
			if target(conj) == i+1 {
				push(i+1, conj)
			}
		}
	}
	return out
}

// visitColumnRefs calls fn with every column reference in e (qualifier ""
// when unqualified).
func visitColumnRefs(e query.Expression, fn func(qual, name string)) {
	var visit func(v reflect.Value, depth int)
	visit = func(v reflect.Value, depth int) {
		if !v.IsValid() || depth > 256 {
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.Identifier:
				if dot := strings.IndexByte(x.Name, '.'); dot > 0 && dot < len(x.Name)-1 {
					fn(x.Name[:dot], x.Name[dot+1:])
				} else {
					fn("", x.Name)
				}
				return
			case *query.QualifiedIdentifier:
				fn(x.Table, x.Column)
				return
			}
			visit(v.Elem(), depth+1)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					visit(v.Field(i), depth+1)
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				visit(v.Index(i), depth+1)
			}
		}
	}
	visit(reflect.ValueOf(e), 0)
}

// tableRowFilter screens rows of a table read under alias by cond
// (quietRowFilter).
func (c *Catalog) tableRowFilter(cols []ColumnDef, alias string, cond query.Expression, args []interface{}) rowFilter {
	return c.screenRows(cols, alias, cond, args, false)
}

// mainTableRowFilter is tableRowFilter for a join's main table read
// whole. When MySQL would read that table first, which it does when its
// conditions leave about one row by MySQL's filter estimates
// (mainTableReadFirst), a conversion strict mode refuses there fails a
// strict data change (UPDATE a JOIN b ON a.id = b.id ... WHERE a.s = 5
// over a's 'abc' is 1292 even when that row joins nothing); otherwise
// MySQL reads the other table first and meets only joined rows.
func (c *Catalog) mainTableRowFilter(table *TableDef, alias string, cond query.Expression, args []interface{}) rowFilter {
	return c.screenRows(table.Columns, alias, cond, args, cond != nil && c.mainTableReadFirst(table, alias, cond))
}

// mainTableReadFirst reports whether cond's MySQL filter estimate
// (condFilter) leaves table at most one row.
func (c *Catalog) mainTableReadFirst(table *TableDef, alias string, cond query.Expression) bool {
	return condFilter(cond, alias)*float64(c.estimatedTableRows(table)) <= 1
}

// condFilter is MySQL's condition filtering estimate of cond over a table
// read without an index (COND_FILTER_EQUALITY 0.1, BETWEEN 1/9,
// inequalities 1/3, IN lists 0.1 a value up to half, AND multiplying, OR
// adding); conditions it does not estimate leave every row.
func condFilter(cond query.Expression, alias string) float64 {
	column := func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.Identifier:
			return true
		case *query.QualifiedIdentifier:
			return strings.EqualFold(x.Table, alias)
		}
		return false
	}
	switch e := cond.(type) {
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenAnd:
			return condFilter(e.Left, alias) * condFilter(e.Right, alias)
		case query.TokenOr:
			l, r := condFilter(e.Left, alias), condFilter(e.Right, alias)
			return math.Min(1, l+r-l*r)
		}
		if !column(e.Left) && !column(e.Right) {
			return 1
		}
		switch e.Operator {
		case query.TokenEq:
			return 0.1
		case query.TokenNeq:
			return 0.9
		case query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			return 1.0 / 3
		}
	case *query.BetweenExpr:
		if column(e.Expr) && !e.Not {
			return 1.0 / 9
		}
	case *query.InExpr:
		if column(e.Expr) && !e.Not && e.Subquery == nil && e.Compare == 0 && len(e.List) > 0 {
			return math.Min(0.5, 0.1*float64(len(e.List)))
		}
	}
	return 1
}

func (c *Catalog) screenRows(cols []ColumnDef, alias string, cond query.Expression, args []interface{}, forward bool) rowFilter {
	if cond == nil {
		return nil
	}
	fcols := make([]ColumnDef, len(cols))
	copy(fcols, cols)
	for i := range fcols {
		fcols[i].sourceTbl = alias
	}
	return quietRowFilter(func(row []interface{}) (bool, error) {
		return evaluateWhere(c, row, fcols, cond, args)
	}, forward)
}

// quietRowFilter runs f with the calling goroutine's warnings and strict
// state replaced: division by zero fails (as in a strict data change) and
// conditions go to a scratch collector. A row is dropped only when f
// returns false without an error, a warning or a conversion error; the
// statement's own evaluation then reports those for the rows it reads.
// With forward, a conversion error under a strict outer binding is
// recorded there too (mainTableRowFilter).
func quietRowFilter(f rowFilter, forward bool) rowFilter {
	return func(row []interface{}) (bool, error) {
		gid := goroutineID()
		prevSink, hadSink := warningSinks.Load(gid)
		prevStrict, hadStrict := strictDivisions.Load(gid)
		sink := &warningSink{}
		st := &strictStatement{strict: true}
		warningSinks.Store(gid, sink)
		strictDivisions.Store(gid, st)
		ok, err := f(row)
		if hadSink {
			warningSinks.Store(gid, prevSink)
		} else {
			warningSinks.Delete(gid)
		}
		if hadStrict {
			strictDivisions.Store(gid, prevStrict)
		} else {
			strictDivisions.Delete(gid)
		}
		if st.err != nil {
			pendingConversions.Add(-1)
			if forward && hadStrict {
				if outer := prevStrict.(*strictStatement); outer.strict {
					var conv *ConversionError
					if errors.As(st.err, &conv) {
						noteConversion(conv.err)
					}
				}
			}
		}
		return ok || err != nil || sink.count > 0 || st.err != nil, nil
	}
}

// filterRowsBy returns the rows f keeps (rows itself for a nil f; a new
// slice otherwise, since rows may be shared).
func filterRowsBy(rows [][]interface{}, f rowFilter) ([][]interface{}, error) {
	if f == nil {
		return rows, nil
	}
	var kept [][]interface{}
	for _, r := range rows {
		ok, err := f(r)
		if err != nil {
			return nil, err
		}
		if ok {
			kept = append(kept, r)
		}
	}
	return kept, nil
}

// rlsRowCheck is the per-row form of filterRowsForSelectRLSLocked, nil
// when no policy applies.
func (c *Catalog) rlsRowCheck(table *TableDef) rowFilter {
	if !c.enableRLS || c.rlsManager == nil || !c.rlsManager.IsEnabled(table.Name) {
		return nil
	}
	ctx := c.currentRLSCtx()
	if ctx == nil {
		ctx = context.Background()
	}
	if rlsBypassed(ctx) {
		return nil
	}
	return func(row []interface{}) (bool, error) {
		return c.checkRowAccessLocked(ctx, table.Name, table.Columns, row, security.PolicySelect)
	}
}

// bothFilters keeps a row both keep (RLS first).
func bothFilters(a, b rowFilter) rowFilter {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(row []interface{}) (bool, error) {
		ok, err := a(row)
		if err != nil || !ok {
			return false, err
		}
		return b(row)
	}
}

// joinTableRows returns a joined table's rows for the left rows: through
// an index when the (original) ON allows, else from a read of the table
// (kept in cache for the next batch of left rows, joinedRows), each kept
// only when its pushed condition holds. The transaction's pending writes
// are included either way.
//
// memo is non-nil for rows read whole: the same rows serve every batch, so
// what executeJoinPass derives from them alone is kept there.
func (c *Catalog) joinTableRows(join *query.JoinClause, cond query.Expression, left [][]interface{}, leftCols []ColumnDef, args []interface{}, cache *joinRightCache, ji int) ([]ColumnDef, [][]interface{}, *joinHashMemo, error) {
	cols, rows, indexed, err := c.joinRowsByIndex(join, left, leftCols, args)
	if err != nil {
		return nil, nil, nil, err
	}
	if !indexed {
		if r, ok := cache.get(ji); ok {
			if r.hold != nil && r.hold.spool != nil {
				return r.cols, nil, nil, nil // spilled: cache.spoolAt(ji)
			}
			return r.cols, r.rows, &r.memo, nil
		}
		var keep []bool
		if cache != nil {
			if table := c.joinBaseTable(join.Table); table != nil {
				keep = joinReadColumns(cache.stmt, refAlias(join.Table), table.Columns)
			}
		}
		var hold *joinHold
		if c.joinSpillable(join, cache) {
			hold = &joinHold{c: c}
		}
		cols, rows, err = c.resolveJoinTable(join, args, cond, keep, hold)
		if err != nil {
			hold.close()
			return nil, nil, nil, err
		}
		r := cache.put(ji, cols, rows)
		if hold != nil && hold.spool != nil {
			r.hold = hold
			return cols, nil, nil, nil
		}
		return cols, rows, &r.memo, nil
	}
	rows, err = filterRowsBy(rows, c.tableRowFilter(cols, refAlias(join.Table), cond, args))
	return cols, rows, nil, err
}
