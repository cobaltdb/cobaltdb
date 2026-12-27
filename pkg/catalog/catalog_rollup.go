package catalog

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// GROUP BY a, b WITH ROLLUP adds super-aggregate rows: one per (a) group
// and a grand total, with NULL in the rolled-up columns. Each level runs
// as the same SELECT grouped by a prefix of the GROUP BY list, where the
// rolled-up group expressions (outside aggregates) read as NULL and
// GROUPING(expr) as 1. The rows are then ordered as MySQL emits them: by
// the group values (NULLs first), each subtotal after its group's rows,
// the grand total last. ORDER BY, LIMIT and OFFSET apply to that result.

const rollupKeyPrefix = "__rollup_key_"

// groupingInside reports whether e calls GROUPING.
func groupingInside(e query.Expression) bool {
	found := false
	query.EachBlockNode(e, func(n query.Expression) bool {
		if fc, ok := n.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "GROUPING") {
			found = true
		}
		return !found
	})
	return found
}

// rollupGroupingOnly replaces the GROUPING calls of e with 0 and nothing
// else.
func rollupGroupingOnly(e query.Expression, keys *rollupKeyer, aliases map[string]query.Expression) query.Expression {
	if !groupingInside(e) {
		return e
	}
	return rollupSubstitute(e, map[string]bool{}, map[string]bool{}, keys, aliases)
}

// rollupGroupingError is MySQL's 3602 for a GROUPING argument that is no
// GROUP BY expression, checked before ONLY_FULL_GROUP_BY.
func (c *Catalog) rollupGroupingError(stmt *query.SelectStmt) error {
	keys := c.rollupKeyer(stmt)
	aliases := selectAliases(stmt)
	groups := map[string]bool{}
	for _, g := range rollupGroupExprs(stmt) {
		groups[keys.key(g, nil)] = true
	}
	var err error
	check := func(e query.Expression) {
		query.EachBlockNode(e, func(n query.Expression) bool {
			if fc, ok := n.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "GROUPING") {
				for i, a := range fc.Args {
					if !groups[keys.key(a, aliases)] {
						err = fmt.Errorf("Argument #%d of GROUPING function is not in GROUP BY", i+1) //nolint:staticcheck // MySQL's message (3602)
						return false
					}
				}
			}
			return err == nil
		})
	}
	for _, col := range stmt.Columns {
		check(unaliased(col))
	}
	check(stmt.Having)
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			check(ob.Expr)
		}
	}
	return err
}

func (c *Catalog) selectRollup(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	groups := rollupGroupExprs(stmt)
	n := len(groups)
	type keyedRow struct {
		row  []interface{}
		keys []interface{} // nil entry past the level = rolled up
		lvl  int
	}
	var all []keyedRow
	var names []string
	keys := c.rollupKeyer(stmt)
	unbind := bindRollupSort(stmt.GroupBy, groups)
	defer unbind()
	for k := n; k >= 0; k-- {
		level := c.rollupLevel(stmt, groups, k, keys)
		cols, rows, err := c.selectLockedInternal(level, args, false)
		if err != nil {
			return nil, nil, err
		}
		visible := len(cols) - k
		if k == n {
			names = cols[:visible]
			// No groups means no input rows, so no rollup rows either;
			// a HAVING may instead have rejected every group while
			// keeping a subtotal (HAVING GROUPING(id) = 1).
			if len(rows) == 0 && stmt.Having == nil {
				return names, nil, nil
			}
		}
		for _, r := range rows {
			if len(r) < visible+k {
				return nil, nil, fmt.Errorf("WITH ROLLUP: unexpected result width")
			}
			all = append(all, keyedRow{row: r[:visible], keys: r[visible : visible+k], lvl: k})
		}
	}
	order := c.rollupKeyOrder(stmt, groups)
	for i := range all {
		for p, v := range all[i].keys {
			all[i].keys[p] = order[p](v)
		}
	}
	sort.SliceStable(all, func(i, j int) bool {
		a, b := all[i], all[j]
		for p := 0; p < n; p++ {
			aRolled, bRolled := p >= a.lvl, p >= b.lvl
			switch {
			case aRolled && bRolled:
				return false
			case aRolled:
				return false
			case bRolled:
				return true
			}
			if cmp := compareValues(a.keys[p], b.keys[p]); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	// A rollup row reads its other items from the last group of the
	// level below, as MySQL builds it from the row before it: a kept
	// case-insensitive group column's spelling, ANY_VALUE and plain
	// columns (GROUP BY h, b WITH ROLLUP over 'a' and 'A' rows shows
	// the last one's spelling on h's subtotal).
	if stmt.Having == nil {
		copies := make([][]bool, n) // level -> select item -> copied
		for k := 0; k < n; k++ {
			rolled := map[string]bool{}
			for _, g := range groups[k:] {
				rolled[keys.key(g, nil)] = true
			}
			copies[k] = make([]bool, len(names))
			for i := 0; i < len(names) && i < len(stmt.Columns); i++ {
				copies[k][i] = rollupCopied(unaliased(stmt.Columns[i]), rolled, keys)
			}
		}
		for i := 1; i < len(all); i++ {
			if all[i].lvl >= n {
				continue
			}
			prev := all[i-1].row
			for j, copied := range copies[all[i].lvl] {
				if copied && j < len(prev) && j < len(all[i].row) {
					all[i].row[j] = prev[j]
				}
			}
		}
	}
	rows := make([][]interface{}, len(all))
	for i, r := range all {
		rows[i] = r.row
	}
	if len(stmt.OrderBy) == 0 && stmt.Limit == nil && stmt.Offset == nil {
		return names, rows, nil
	}

	// ORDER BY / LIMIT over the result: a sort key that repeats a select
	// expression refers to its column.
	name := "__rollup_result"
	outer := &query.SelectStmt{
		Columns: []query.Expression{&query.StarExpr{}},
		From:    &query.TableRef{Name: name, Alias: name},
		Limit:   stmt.Limit,
		Offset:  stmt.Offset,
	}
	// A GROUPING() sort key reads each row's level from a hidden last
	// column (ORDER BY GROUPING(a)).
	byLevel := false
	groupIndex := map[string]int{}
	for p, g := range groups {
		if _, ok := groupIndex[keys.key(g, nil)]; !ok {
			groupIndex[keys.key(g, nil)] = p
		}
	}
	aliases := selectAliases(stmt)
	for _, ob := range stmt.OrderBy {
		if ob == nil || !groupingInside(ob.Expr) {
			continue
		}
		byLevel = true
	}
	if byLevel {
		withLevel := make([][]interface{}, len(rows))
		for i, r := range rows {
			withLevel[i] = append(append(make([]interface{}, 0, len(r)+1), r...), int64(all[i].lvl))
		}
		rows = withLevel
	}
	resultCols := names
	if byLevel {
		resultCols = append(append([]string(nil), names...), rollupLevelColumn)
	}
	cleanup := c.setLocalCTEResult(name, &cteResultSet{columns: resultCols, rows: rows})
	defer cleanup()
	for _, ob := range stmt.OrderBy {
		expr := ob.Expr
		text := strings.ToLower(exprToSQL(expr))
		for i, col := range stmt.Columns {
			inner := col
			if ae, ok := col.(*query.AliasExpr); ok {
				inner = ae.Expr
			}
			if i < len(names) && strings.ToLower(exprToSQL(inner)) == text {
				expr = &query.Identifier{Name: names[i]}
				break
			}
		}
		if byLevel {
			expr = groupingByLevel(expr, groupIndex, keys, aliases)
		}
		copied := *ob
		copied.Expr = expr
		outer.OrderBy = append(outer.OrderBy, &copied)
	}
	cols, out, err := c.selectLockedInternal(outer, args, false)
	if err != nil || !byLevel {
		return cols, out, err
	}
	for i, r := range out {
		if len(r) > len(names) {
			out[i] = r[:len(names)]
		}
	}
	if len(cols) > len(names) {
		cols = cols[:len(names)]
	}
	return cols, out, nil
}

const rollupLevelColumn = "__rollup_level"

// groupingByLevel rewrites the GROUPING calls of a sort key over the
// merged rollup rows: GROUPING(e) of the p-th group expression is 1 on
// rows of level p or below.
func groupingByLevel(e query.Expression, groupIndex map[string]int, keys *rollupKeyer, aliases map[string]query.Expression) query.Expression {
	switch x := e.(type) {
	case nil:
		return nil
	case *query.FunctionCall:
		if strings.EqualFold(x.Name, "GROUPING") && len(x.Args) > 0 {
			var sum query.Expression
			for i, a := range x.Args {
				p, ok := groupIndex[keys.key(a, aliases)]
				if !ok {
					p = -1
				}
				bit := float64(int64(1) << (len(x.Args) - 1 - i))
				term := &query.CaseExpr{
					Whens: []*query.WhenClause{{
						Condition: &query.BinaryExpr{Left: &query.Identifier{Name: rollupLevelColumn}, Operator: query.TokenLte, Right: &query.NumberLiteral{Value: float64(p), Raw: fmt.Sprint(p)}},
						Result:    &query.NumberLiteral{Value: bit, Raw: fmt.Sprint(int64(bit))},
					}},
					Else: &query.NumberLiteral{Value: 0, Raw: "0"},
				}
				if sum == nil {
					sum = term
				} else {
					sum = &query.BinaryExpr{Left: sum, Operator: query.TokenPlus, Right: term}
				}
			}
			return sum
		}
		cp := *x
		cp.Args = make([]query.Expression, len(x.Args))
		for i, a := range x.Args {
			cp.Args[i] = groupingByLevel(a, groupIndex, keys, aliases)
		}
		return &cp
	case *query.BinaryExpr:
		return &query.BinaryExpr{Left: groupingByLevel(x.Left, groupIndex, keys, aliases), Operator: x.Operator, Right: groupingByLevel(x.Right, groupIndex, keys, aliases)}
	case *query.UnaryExpr:
		return &query.UnaryExpr{Operator: x.Operator, Expr: groupingByLevel(x.Expr, groupIndex, keys, aliases)}
	case *query.CaseExpr:
		cp := &query.CaseExpr{Expr: groupingByLevel(x.Expr, groupIndex, keys, aliases), Else: groupingByLevel(x.Else, groupIndex, keys, aliases)}
		for _, w := range x.Whens {
			cp.Whens = append(cp.Whens, &query.WhenClause{Condition: groupingByLevel(w.Condition, groupIndex, keys, aliases), Result: groupingByLevel(w.Result, groupIndex, keys, aliases)})
		}
		return cp
	}
	return e
}

// rollupCopied reports whether a rollup row takes select item e from the
// row before it: e reads no aggregate (ANY_VALUE aside), GROUPING,
// window or subquery, nor a group expression the level rolls up.
func rollupCopied(e query.Expression, rolled map[string]bool, keys *rollupKeyer) bool {
	if e == nil {
		return true
	}
	if rolled[keys.key(e, nil)] {
		return false
	}
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier, *query.NumberLiteral, *query.StringLiteral,
		*query.NullLiteral, *query.BooleanLiteral:
		return true
	case *query.BinaryExpr:
		return rollupCopied(x.Left, rolled, keys) && rollupCopied(x.Right, rolled, keys)
	case *query.UnaryExpr:
		return rollupCopied(x.Expr, rolled, keys)
	case *query.IsNullExpr:
		return rollupCopied(x.Expr, rolled, keys)
	case *query.CastExpr:
		return rollupCopied(x.Expr, rolled, keys)
	case *query.CaseExpr:
		if !rollupCopied(x.Expr, rolled, keys) || !rollupCopied(x.Else, rolled, keys) {
			return false
		}
		for _, w := range x.Whens {
			if !rollupCopied(w.Condition, rolled, keys) || !rollupCopied(w.Result, rolled, keys) {
				return false
			}
		}
		return true
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if name == "GROUPING" || (isAggregateCall(x) && name != "ANY_VALUE") {
			return false
		}
		for _, a := range x.Args {
			if !rollupCopied(a, rolled, keys) {
				return false
			}
		}
		return true
	}
	return false
}

// rollupKeyOrder gives each group expression the sort key MySQL orders
// rollup rows by: an ENUM column's position in its declaration, a value
// under a case-insensitive collation folded, else the value.
func (c *Catalog) rollupKeyOrder(stmt *query.SelectStmt, groups []query.Expression) []func(interface{}) interface{} {
	type src struct {
		alias string
		def   *TableDef
	}
	var tables []src
	add := func(ref *query.TableRef) {
		if ref == nil || ref.Name == "" || ref.Subquery != nil {
			return
		}
		if t, err := c.getTableLocked(ref.Name); err == nil {
			alias := ref.Alias
			if alias == "" {
				alias = ref.Name
			}
			tables = append(tables, src{alias, t})
		}
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		add(j.Table)
	}
	column := func(e query.Expression) *ColumnDef {
		var qual, name string
		switch x := e.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			qual, name = x.Table, x.Column
		default:
			return nil
		}
		var found *ColumnDef
		for _, t := range tables {
			if qual != "" && !strings.EqualFold(qual, t.alias) {
				continue
			}
			for i := range t.def.Columns {
				if strings.EqualFold(t.def.Columns[i].Name, name) {
					if found != nil {
						return nil // ambiguous
					}
					found = &t.def.Columns[i]
				}
			}
		}
		return found
	}
	identity := func(v interface{}) interface{} { return v }
	out := make([]func(interface{}) interface{}, len(groups))
	for i, g := range groups {
		out[i] = identity
		if col := column(g); col != nil {
			if values := orderValues(col.SQLType); values != nil {
				out[i] = func(v interface{}) interface{} {
					if v == nil {
						return nil
					}
					return enumOrdinal(values, v)
				}
			} else if k := columnFoldKind(col); k.on() {
				out[i] = k.fold
			}
			continue
		}
		if len(tables) == 1 {
			if k := c.exprFolds(g, tables[0].def.Columns); k.on() {
				out[i] = k.fold
			}
		}
	}
	return out
}

// rollupGroupExprs resolves GROUP BY items that name a select item (by
// position or alias) to its expression.
func rollupGroupExprs(stmt *query.SelectStmt) []query.Expression {
	out := make([]query.Expression, len(stmt.GroupBy))
	for i, g := range stmt.GroupBy {
		out[i] = g
		switch e := g.(type) {
		case *query.NumberLiteral:
			// Only a position names a select item; 1.0 or 1e0 is a
			// constant key (query.OrdinalPosition).
			if p, ok := query.OrdinalPosition(e); ok && p >= 1 && p <= len(stmt.Columns) {
				out[i] = unaliased(stmt.Columns[p-1])
			}
		case *query.Identifier:
			for _, col := range stmt.Columns {
				if ae, ok := col.(*query.AliasExpr); ok && strings.EqualFold(ae.Alias, e.Name) {
					out[i] = ae.Expr
				}
			}
		}
	}
	return out
}

func unaliased(e query.Expression) query.Expression {
	if ae, ok := e.(*query.AliasExpr); ok {
		return ae.Expr
	}
	return e
}

// rollupLevel is stmt grouped by the first k group expressions, the others
// rolled up, with the k group values appended as key columns.
func (c *Catalog) rollupLevel(stmt *query.SelectStmt, groups []query.Expression, k int, keys *rollupKeyer) *query.SelectStmt {
	level, _ := query.CloneStatement(stmt).(*query.SelectStmt)
	level.Rollup = false
	level.OrderBy, level.Limit, level.Offset = nil, nil, nil
	level.GroupBy = level.GroupBy[:k]
	if k == 0 {
		// The grand total is one group even when the select list has no
		// aggregate (SELECT g FROM t GROUP BY g WITH ROLLUP, ANY_VALUE):
		// without a GROUP BY that query returned every row. A constant
		// key keeps one group, and none over no rows, as in MySQL.
		level.GroupBy = []query.Expression{&query.StringLiteral{Value: ""}}
	}
	rolled := map[string]bool{}
	for _, g := range groups[k:] {
		rolled[keys.key(g, nil)] = true
	}
	all := map[string]bool{}
	for _, g := range groups {
		all[keys.key(g, nil)] = true
	}
	sub := func(e query.Expression) query.Expression { return rollupSubstitute(e, rolled, all, keys, nil) }
	for i, col := range level.Columns {
		if ae, ok := col.(*query.AliasExpr); ok {
			level.Columns[i] = &query.AliasExpr{Expr: sub(ae.Expr), Alias: ae.Alias}
			continue
		}
		replaced := sub(col)
		if replaced != col {
			// Keep the item's result column name.
			name := ""
			switch e := col.(type) {
			case *query.Identifier:
				name = e.Name
			case *query.QualifiedIdentifier:
				name = e.Column
			default:
				if i < len(stmt.ColumnText) && stmt.ColumnText[i] != "" {
					name = stmt.ColumnText[i]
				} else {
					name = exprToSQL(col)
				}
			}
			level.Columns[i] = &query.AliasExpr{Expr: replaced, Alias: name}
		}
	}
	level.ColumnText = nil
	if len(stmt.ColumnText) == len(stmt.Columns) {
		level.ColumnText = append([]string(nil), stmt.ColumnText...)
	}
	if level.Having != nil {
		// HAVING may name select aliases, which are not columns.
		level.Having = rollupSubstitute(level.Having, rolled, all, keys, selectAliases(stmt))
	}
	for i := 0; i < k; i++ {
		level.Columns = append(level.Columns, &query.AliasExpr{Expr: groups[i], Alias: fmt.Sprintf("%s%d", rollupKeyPrefix, i)})
		if level.ColumnText != nil {
			level.ColumnText = append(level.ColumnText, "")
		}
	}
	return level
}

// rollupSubstitute replaces rolled-up group expressions outside aggregate
// calls with NULL, and GROUPING(e) with 1 or 0. Expressions are matched by
// keys.key, so id and t.id name the same group key.
func rollupSubstitute(e query.Expression, rolled, groups map[string]bool, keys *rollupKeyer, aliases map[string]query.Expression) query.Expression {
	if e == nil {
		return nil
	}
	rec := func(x query.Expression) query.Expression { return rollupSubstitute(x, rolled, groups, keys, aliases) }
	if fc, ok := e.(*query.FunctionCall); ok {
		if strings.EqualFold(fc.Name, "GROUPING") && len(fc.Args) > 0 {
			// GROUPING(a, b) is a bit mask, the first argument highest.
			v := 0
			for _, a := range fc.Args {
				v <<= 1
				if rolled[keys.key(a, aliases)] {
					v |= 1
				}
			}
			return &query.NumberLiteral{Value: float64(v), Raw: fmt.Sprint(v)}
		}
		if isAggregateCall(fc) {
			// An aggregate keeps its group columns; a GROUPING it reads
			// is 0, as MySQL evaluates it on the input rows
			// (SUM(GROUPING(a)) is 0 on the grand total too).
			if !groupingInside(fc) {
				return e
			}
			cp := *fc
			cp.Args = make([]query.Expression, len(fc.Args))
			for i, a := range fc.Args {
				cp.Args[i] = rollupGroupingOnly(a, keys, aliases)
			}
			return &cp
		}
	}
	if key := keys.key(e, aliases); groups[key] {
		if rolled[key] {
			return &query.NullLiteral{}
		}
		return e
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		return &query.BinaryExpr{Left: rec(x.Left), Operator: x.Operator, Right: rec(x.Right)}
	case *query.UnaryExpr:
		return &query.UnaryExpr{Operator: x.Operator, Expr: rec(x.Expr)}
	case *query.FunctionCall:
		cp := *x
		cp.Args = make([]query.Expression, len(x.Args))
		for i, a := range x.Args {
			cp.Args[i] = rec(a)
		}
		return &cp
	case *query.CaseExpr:
		cp := &query.CaseExpr{Expr: rec(x.Expr), Else: rec(x.Else)}
		for _, w := range x.Whens {
			cp.Whens = append(cp.Whens, &query.WhenClause{Condition: rec(w.Condition), Result: rec(w.Result)})
		}
		return cp
	case *query.IsNullExpr:
		cp := *x
		cp.Expr = rec(x.Expr)
		return &cp
	case *query.CastExpr:
		cp := *x
		cp.Expr = rec(x.Expr)
		return &cp
	}
	return e
}

// rollupKeyer gives group expressions a key that names each column by
// the FROM source it binds to: id and t.id (t the only source with an id)
// get the same key, while a.id and b.id stay apart. A name it cannot bind
// to one source keeps its text.
type rollupKeyer struct {
	quals  []string            // lower-case source qualifiers (alias, else name)
	cols   map[string][]string // lower-case column -> qualifiers holding it
	closed bool                // every source's columns are known
}

func (c *Catalog) rollupKeyer(stmt *query.SelectStmt) *rollupKeyer {
	r := &rollupKeyer{cols: map[string][]string{}, closed: true}
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		qual := ref.Alias
		if qual == "" {
			qual = ref.Name
		}
		qual = strings.ToLower(qual)
		if qual == "" {
			r.closed = false
			return
		}
		r.quals = append(r.quals, qual)
		cols, ok := c.staticSourceColumns(ref)
		if !ok {
			r.closed = false
			return
		}
		seen := map[string]bool{}
		for _, col := range cols {
			lc := strings.ToLower(col)
			if !seen[lc] {
				seen[lc] = true
				r.cols[lc] = append(r.cols[lc], qual)
			}
		}
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		add(j.Table)
	}
	return r
}

// key is e's group key; unqualified names in aliases (select aliases a
// HAVING may read) keep their text.
func (r *rollupKeyer) key(e query.Expression, aliases map[string]query.Expression) string {
	return strings.ToLower(exprToSQL(r.bind(e, aliases)))
}

func (r *rollupKeyer) bind(e query.Expression, aliases map[string]query.Expression) query.Expression {
	rec := func(x query.Expression) query.Expression { return r.bind(x, aliases) }
	switch x := e.(type) {
	case *query.Identifier:
		lc := strings.ToLower(x.Name)
		if _, alias := aliases[lc]; alias || !r.closed {
			return e
		}
		if quals := r.cols[lc]; len(quals) == 1 {
			return &query.QualifiedIdentifier{Table: quals[0], Column: lc}
		}
	case *query.QualifiedIdentifier:
		lq := strings.ToLower(x.Table)
		n := 0
		for _, q := range r.quals {
			if q == lq {
				n++
			}
		}
		if n == 1 {
			return &query.QualifiedIdentifier{Table: lq, Column: strings.ToLower(x.Column)}
		}
	case *query.BinaryExpr:
		return &query.BinaryExpr{Left: rec(x.Left), Operator: x.Operator, Right: rec(x.Right)}
	case *query.UnaryExpr:
		return &query.UnaryExpr{Operator: x.Operator, Expr: rec(x.Expr)}
	case *query.FunctionCall:
		cp := *x
		cp.Args = make([]query.Expression, len(x.Args))
		for i, a := range x.Args {
			cp.Args[i] = rec(a)
		}
		return &cp
	case *query.CaseExpr:
		cp := &query.CaseExpr{Expr: rec(x.Expr), Else: rec(x.Else)}
		for _, w := range x.Whens {
			cp.Whens = append(cp.Whens, &query.WhenClause{Condition: rec(w.Condition), Result: rec(w.Result)})
		}
		return cp
	case *query.IsNullExpr:
		cp := *x
		cp.Expr = rec(x.Expr)
		return &cp
	case *query.CastExpr:
		cp := *x
		cp.Expr = rec(x.Expr)
		return &cp
	}
	return e
}

// MySQL groups WITH ROLLUP by sorting the rows on the whole GROUP BY
// list, and every level accumulates them in that order, which decides
// floating sums', STD/VARIANCE's and GROUP_CONCAT's results at the
// subtotals (the levels ran with their own prefixes' order).
var rollupSorts sync.Map // goroutine ID -> rollupSort

// rollupSort is a rollup's GROUP BY list as written (raw, which its
// levels' prefixes repeat) and resolved to expressions (rollupGroupExprs).
type rollupSort struct{ raw, groups []query.Expression }

// bindRollupSort binds groups as the sort of the levels the goroutine
// runs; the returned function unbinds them.
func bindRollupSort(raw, groups []query.Expression) func() {
	id := goroutineID()
	prev, had := rollupSorts.Load(id)
	rollupSorts.Store(id, rollupSort{raw: raw, groups: groups})
	return func() {
		if had {
			rollupSorts.Store(id, prev)
		} else {
			rollupSorts.Delete(id)
		}
	}
}

// rollupSortGroups returns the whole GROUP BY list of the rollup whose
// level stmt is: one grouped by a prefix of it, or the grand total's
// constant key.
func rollupSortGroups(stmt *query.SelectStmt) ([]query.Expression, bool) {
	v, ok := rollupSorts.Load(goroutineID())
	if !ok || stmt.Rollup || len(stmt.GroupBy) == 0 {
		return nil, false
	}
	bound := v.(rollupSort)
	if len(stmt.GroupBy) == 1 {
		if lit, isLit := stmt.GroupBy[0].(*query.StringLiteral); isLit && lit.Value == "" && !lit.Hex {
			return bound.groups, true
		}
	}
	if len(stmt.GroupBy) > len(bound.raw) {
		return nil, false
	}
	for i, g := range stmt.GroupBy {
		if exprToSQL(g) != exprToSQL(bound.raw[i]) {
			return nil, false
		}
	}
	return bound.groups, true
}
