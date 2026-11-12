package catalog

import (
	"fmt"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Indexed joins. A JOIN read both tables in full and hash-joined them, so
// `SELECT ... FROM o JOIN c ON c.id = o.cid WHERE o.id = 77` (what an ORM's
// select_related sends) took 190 ms on 100,000 rows instead of
// microseconds. Two restrictions now apply before the join passes, which
// are unchanged and still evaluate the ON and WHERE conditions:
//   - the main table's rows come from its indexes when the WHERE has a
//     usable shape for it (joinMainRowsByIndex), as for a single-table
//     SELECT;
//   - an INNER or LEFT JOIN of a base table reads only the rows whose
//     column equals, through its primary key or an index, the value an ON
//     equality gives for some left row (joinRowsByIndex). RIGHT and FULL
//     joins must also return the unmatched right rows, so they read the
//     whole table.

// ScanCounts returns MySQL's Select_scan (SELECTs and joins that read
// their first table in full) and Select_full_join (joins that read a joined
// base table in full, not through an index) status counters.
func (c *Catalog) ScanCounts() (selectScan, selectFullJoin int64) {
	return c.selectScans.Load(), c.selectFullJoins.Load()
}

// maxIndexedJoinLeftRows bounds the left rows an indexed join looks up one
// by one; with more, reading the joined table once is cheaper.
const maxIndexedJoinLeftRows = 20000

// joinBaseTable returns the base table a FROM or JOIN reference names, or
// nil for derived tables, CTE results, views, materialized views, foreign
// and partitioned tables.
func (c *Catalog) joinBaseTable(ref *query.TableRef) *TableDef {
	if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil {
		return nil
	}
	if _, ok := c.lookupCTEResult(ref.Name); ok {
		return nil
	}
	if _, err := c.getViewLocked(ref.Name); err == nil {
		return nil
	}
	if _, err := c.getMaterializedViewLocked(ref.Name); err == nil {
		return nil
	}
	t, err := c.getTableLocked(ref.Name)
	if err != nil || t.Partition != nil || t.Type == "foreign" {
		return nil
	}
	if _, ok := c.tableTrees[t.Name]; !ok {
		return nil
	}
	return t
}

// joinMainRowsByIndex returns the main table's live rows that its indexes
// give for stmt's WHERE (RLS applied); ok is false when the WHERE has no
// usable shape for it.
func (c *Catalog) joinMainRowsByIndex(stmt *query.SelectStmt, args []interface{}) ([]ColumnDef, [][]interface{}, bool, error) {
	if stmt.AsOf != nil {
		return nil, nil, false, nil
	}
	// LIMIT 0 (a COM_STMT_PREPARE probe) needs the columns only; with no
	// main rows, INNER and LEFT joins read nothing either.
	if c.limitIsZero(stmt, args) {
		if table := c.joinBaseTable(stmt.From); table != nil {
			return table.Columns, nil, true, nil
		}
	}
	table := c.joinBaseTable(stmt.From)
	if table == nil {
		return nil, nil, false, nil
	}
	var keys []string
	var ok bool
	var err error
	if stmt.Where != nil {
		if keys, ok, err = c.useIndexForQueryWithArgs(table.Name, stmt.Where, args, stmt.From.Alias); err != nil {
			return nil, nil, false, err
		}
	}
	if !ok || len(keys) >= 1024 {
		// A page of a LEFT-joined list ordered by the main table's key.
		if walked, walkOK := c.joinMainKeysOrderedWalk(stmt, table, args); walkOK {
			keys, ok = walked, true
		}
	}
	if !ok {
		if keys, _, ok, err = c.joinMainKeysThroughJoined(stmt, table, args); err != nil || !ok {
			return nil, nil, false, err
		}
	}
	rows, err := c.liveRowsByKeys(table, keys)
	if err != nil {
		return nil, nil, false, err
	}
	return table.Columns, rows, true, nil
}

// joinMainKeysThroughJoined finds the main table's rows through an INNER
// JOIN whose table the WHERE narrows: `FROM posts p JOIN users u ON u.id
// = p.user_id WHERE u.email = ?` read every post, as the WHERE gives the
// main table nothing to look up. It looks up the joined table's rows
// through the WHERE conjuncts that name only that table (qualified by its
// alias), takes their values of the ON equality's column, and looks the
// main table's rows up by them through the main column's index or
// primary key. For an INNER JOIN every result row pairs a main row with a
// joined row that passes those conjuncts and the ON equality, so the keys
// are a superset of the result's main rows; the join pass evaluates ON
// and WHERE on every row as before.
func (c *Catalog) joinMainKeysThroughJoined(stmt *query.SelectStmt, main *TableDef, args []interface{}) ([]string, string, bool, error) {
	mainAlias := stmt.From.Name
	if stmt.From.Alias != "" {
		mainAlias = stmt.From.Alias
	}
	// Outer joins return rows a narrowed main table would turn into
	// NULL-extended ones: inner joins only.
	for _, j := range stmt.Joins {
		if j.Type != query.TokenInner && j.Type != query.TokenJoin {
			return nil, "", false, nil
		}
	}
	for _, j := range stmt.Joins {
		if (j.Type != query.TokenInner && j.Type != query.TokenJoin) || j.Condition == nil || j.Natural || len(j.Using) > 0 {
			continue
		}
		alias := j.Table.Name
		if j.Table.Alias != "" {
			alias = j.Table.Alias
		}
		joined := c.joinBaseTable(j.Table)
		if joined == nil {
			// A CTE or derived result already in memory (a recursive CTE's
			// working set: FROM cat c JOIN t ON c.parent = t.id): its rows'
			// values look the main table up, so each recursion step reads
			// the rows it reaches, not the whole table.
			if keys, col, ok, err := c.joinMainKeysThroughResult(j, alias, mainAlias, main); ok || err != nil {
				return keys, col, ok, err
			}
			continue
		}
		// Unqualified names of the joined table's columns that no other
		// table of the statement has count as its own (OpenEMR's
		// translations: `... JOIN lang_constants ON ... WHERE lang_id = ?
		// AND constant_name = ?` read every definition per lookup).
		bare := c.unqualifiedColumnsOnly(stmt, main, j, joined)
		var own []query.Expression
		for _, conj := range andConjuncts(stmt.Where) {
			if onlyColumnsOf(conj, alias, bare) {
				own = append(own, conj)
			}
		}
		if len(own) == 0 {
			continue
		}
		where := own[0]
		for _, e := range own[1:] {
			where = &query.BinaryExpr{Left: where, Operator: query.TokenAnd, Right: e}
		}
		joinedKeys, ok, err := c.useIndexForQueryWithArgs(joined.Name, where, args, alias)
		if err != nil {
			return nil, "", false, err
		}
		if !ok || len(joinedKeys) > maxIndexedJoinLeftRows {
			continue
		}
		for _, conj := range andConjuncts(j.Condition) {
			mainCol, other, found := joinEquality(conj, mainAlias, main)
			q, isCol := other.(*query.QualifiedIdentifier)
			if !found || !isCol || !strings.EqualFold(q.Table, alias) || c.indexForColumn(main.Name, mainCol) == "" {
				continue
			}
			colIdx := joined.GetColumnIndex(q.Column)
			if colIdx < 0 {
				continue
			}
			joinedRows, err := c.liveRowsByKeys(joined, joinedKeys)
			if err != nil {
				return nil, "", false, err
			}
			seen := map[string]bool{}
			vals := []interface{}{}
			for _, row := range joinedRows {
				if colIdx >= len(row) || row[colIdx] == nil {
					continue
				}
				if k := typeTaggedKey(row[colIdx]); !seen[k] {
					seen[k] = true
					vals = append(vals, row[colIdx])
				}
			}
			keys, ok, err := c.indexLookupValues(main.Name, mainCol, vals)
			if err != nil {
				return nil, "", false, err
			}
			if ok {
				return keys, mainCol, true, nil
			}
		}
	}
	return nil, "", false, nil
}

// joinMainKeysThroughResult serves joinMainKeysThroughJoined for a joined
// CTE or derived result of at most maxIndexedJoinLeftRows rows: the main
// table's keys are those whose column the ON equality names holds a value
// of the result's column. An inner join keeps no other main row.
func (c *Catalog) joinMainKeysThroughResult(j *query.JoinClause, alias, mainAlias string, main *TableDef) ([]string, string, bool, error) {
	if j.Table == nil || j.Table.Subquery != nil || j.Table.SubqueryStmt != nil {
		return nil, "", false, nil
	}
	rs, ok := c.lookupCTEResult(j.Table.Name)
	if !ok || len(rs.rows) > maxIndexedJoinLeftRows {
		return nil, "", false, nil
	}
	for _, conj := range andConjuncts(j.Condition) {
		mainCol, other, found := joinEquality(conj, mainAlias, main)
		q, isCol := other.(*query.QualifiedIdentifier)
		if !found || !isCol || !strings.EqualFold(q.Table, alias) || c.indexForColumn(main.Name, mainCol) == "" {
			continue
		}
		colIdx := -1
		for i, name := range rs.columns {
			if strings.EqualFold(name, q.Column) {
				colIdx = i
				break
			}
		}
		if colIdx < 0 {
			continue
		}
		seen := map[string]bool{}
		vals := []interface{}{}
		for _, row := range rs.rows {
			if colIdx >= len(row) || row[colIdx] == nil {
				continue
			}
			if k := typeTaggedKey(row[colIdx]); !seen[k] {
				seen[k] = true
				vals = append(vals, row[colIdx])
			}
		}
		keys, ok, err := c.indexLookupValues(main.Name, mainCol, vals)
		if err != nil || ok {
			return keys, mainCol, ok, err
		}
	}
	return nil, "", false, nil
}

// onlyColumnsOf reports whether e references columns only through alias
// (qualified) and otherwise holds literals, placeholders and operators: a
// condition on that table alone. An unqualified column counts only when
// bare (unqualifiedColumnsOnly) holds its lower-case name.
func onlyColumnsOf(e query.Expression, alias string, bare map[string]bool) bool {
	found := false
	var walk func(query.Expression) bool
	walk = func(x query.Expression) bool {
		switch v := x.(type) {
		case *query.QualifiedIdentifier:
			found = true
			return strings.EqualFold(v.Table, alias)
		case *query.Identifier:
			found = true
			return bare[toLowerFast(v.Name)]
		case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr, *query.NullLiteral, *query.BooleanLiteral:
			return true
		case *query.BinaryExpr:
			return walk(v.Left) && walk(v.Right)
		case *query.InExpr:
			if v.Subquery != nil {
				return false
			}
			for _, it := range v.List {
				if !walk(it) {
					return false
				}
			}
			return walk(v.Expr)
		case *query.BetweenExpr:
			return walk(v.Expr) && walk(v.Lower) && walk(v.Upper)
		case *query.LikeExpr:
			return walk(v.Expr) && walk(v.Pattern)
		}
		return false
	}
	return walk(e) && found
}

// unqualifiedColumnsOnly returns the lower-case names of joined's columns
// that no other table of stmt has, so an unqualified reference to one is
// to joined; nil when some other source's columns are unknown.
func (c *Catalog) unqualifiedColumnsOnly(stmt *query.SelectStmt, main *TableDef, join *query.JoinClause, joined *TableDef) map[string]bool {
	others := map[string]bool{}
	for _, col := range main.Columns {
		others[toLowerFast(col.Name)] = true
	}
	for _, j := range stmt.Joins {
		if j == join {
			continue
		}
		t := c.joinBaseTable(j.Table)
		if t == nil {
			return nil
		}
		for _, col := range t.Columns {
			others[toLowerFast(col.Name)] = true
		}
	}
	names := map[string]bool{}
	for _, col := range joined.Columns {
		if n := toLowerFast(col.Name); !others[n] {
			names[n] = true
		}
	}
	return names
}

// joinRowsByIndex returns the rows of join's table that can match a left
// row through an equality of the ON condition, read through the joined
// table's primary key or an index; ok is false when the join cannot be
// served that way.
func (c *Catalog) joinRowsByIndex(join *query.JoinClause, left [][]interface{}, leftCols []ColumnDef, args []interface{}) ([]ColumnDef, [][]interface{}, bool, error) {
	if join.Condition == nil || join.Natural || len(join.Using) > 0 || len(left) > maxIndexedJoinLeftRows ||
		join.Type == query.TokenRight || join.Type == query.TokenFull || join.Type == query.TokenCross {
		return nil, nil, false, nil
	}
	table := c.joinBaseTable(join.Table)
	if table == nil {
		return nil, nil, false, nil
	}
	if len(left) == 0 { // an INNER or LEFT join of no rows matches nothing
		return table.Columns, nil, true, nil
	}
	alias := join.Table.Name
	if join.Table.Alias != "" {
		alias = join.Table.Alias
	}
	for _, conj := range andConjuncts(join.Condition) {
		col, other, found := joinEquality(conj, alias, table)
		if !found || c.indexForColumn(table.Name, col) == "" {
			continue
		}
		seen := map[string]bool{}
		var vals []interface{}
		for _, row := range left {
			v, err := evaluateExpression(c, row, leftCols, other, args)
			if err != nil {
				return nil, nil, false, nil // let the join report it
			}
			if v == nil {
				continue
			}
			if k := typeTaggedKey(v); !seen[k] {
				seen[k] = true
				vals = append(vals, v)
			}
		}
		keys, ok, err := c.indexLookupValues(table.Name, col, vals)
		if err != nil {
			return nil, nil, false, err
		}
		if !ok {
			continue
		}
		// The index trees learn a transaction's writes at COMMIT.
		if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
			for k := range ts.getPendingWriteMap()[table.Name] {
				keys = append(keys, k)
			}
		}
		rows, err := c.liveRowsByKeys(table, sortedUniqueKeys(keys))
		if err != nil {
			return nil, nil, false, err
		}
		return table.Columns, rows, true, nil
	}
	return nil, nil, false, nil
}

// liveRowsByKeys reads the live rows of keys (in key order) through the
// transaction's pending writes and applies RLS.
func (c *Catalog) liveRowsByKeys(table *TableDef, keys []string) ([][]interface{}, error) {
	tree := c.tableTrees[table.Name]
	var pending map[string]PendingWrite
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		pending = ts.getPendingWriteMap()[table.Name]
	}
	if !sort.StringsAreSorted(keys) {
		keys = sortedUniqueKeys(append([]string(nil), keys...))
	}
	rows := make([][]interface{}, 0, len(keys))
	for _, k := range keys {
		value, err := tree.Get([]byte(k))
		if pw, ok := pending[k]; ok {
			value, err = pw.Value, nil
		}
		if err != nil || value == nil {
			continue
		}
		row, live, err := decodeLiveRow(value, len(table.Columns))
		if err != nil {
			return nil, fmt.Errorf("select: failed to decode row in table %s: %w", table.Name, err)
		}
		if live {
			rows = append(rows, row)
		}
	}
	return c.filterRowsForSelectRLSLocked(c.rlsCtx, table.Name, table.Columns, rows)
}

// andConjuncts splits an AND chain.
func andConjuncts(e query.Expression) []query.Expression {
	if b, ok := e.(*query.BinaryExpr); ok && b.Operator == query.TokenAnd {
		return append(andConjuncts(b.Left), andConjuncts(b.Right)...)
	}
	return []query.Expression{e}
}

// joinEquality recognizes alias.col = <expr of the left tables> (either
// way round) and returns col and the other side.
func joinEquality(e query.Expression, alias string, table *TableDef) (string, query.Expression, bool) {
	b, ok := e.(*query.BinaryExpr)
	if !ok || b.Operator != query.TokenEq {
		return "", nil, false
	}
	for _, pair := range [2][2]query.Expression{{b.Left, b.Right}, {b.Right, b.Left}} {
		q, ok := pair[0].(*query.QualifiedIdentifier)
		if !ok || !strings.EqualFold(q.Table, alias) || columnByName(table, q.Column) == nil {
			continue
		}
		if leftSideOnly(pair[1], alias) {
			return columnByName(table, q.Column).Name, pair[1], true
		}
	}
	return "", nil, false
}

// leftSideOnly reports whether e is something each left row gives a
// value for: a column of another table, a literal or a placeholder, or
// arithmetic, a CAST or a deterministic string function of those
// (`o2.id = o.id + 1`, `u.email = LOWER(i.email)`).
func leftSideOnly(e query.Expression, alias string) bool {
	switch x := e.(type) {
	case *query.QualifiedIdentifier:
		return !strings.EqualFold(x.Table, alias)
	case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
		return true
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent, query.TokenConcat:
			return leftSideOnly(x.Left, alias) && leftSideOnly(x.Right, alias)
		}
	case *query.UnaryExpr:
		return x.Operator == query.TokenMinus && leftSideOnly(x.Expr, alias)
	case *query.CastExpr:
		return leftSideOnly(x.Expr, alias)
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "LOWER", "UPPER", "LCASE", "UCASE", "TRIM", "LTRIM", "RTRIM", "CONCAT", "COALESCE", "IFNULL", "ABS":
			if x.Distinct || x.Filter != nil || len(x.OrderBy) > 0 || len(x.Args) == 0 {
				return false
			}
			for _, a := range x.Args {
				if !leftSideOnly(a, alias) {
					return false
				}
			}
			return true
		}
	}
	return false
}

// leftColumnsResolve reports whether every column e references is one of
// cols (by its table alias and name), so e can be evaluated on a left row.
func leftColumnsResolve(e query.Expression, cols []ColumnDef) bool {
	switch x := e.(type) {
	case *query.QualifiedIdentifier:
		for i := range cols {
			if strings.EqualFold(cols[i].Name, x.Column) && strings.EqualFold(cols[i].sourceTbl, x.Table) {
				return true
			}
		}
		return false
	case *query.BinaryExpr:
		return leftColumnsResolve(x.Left, cols) && leftColumnsResolve(x.Right, cols)
	case *query.UnaryExpr:
		return leftColumnsResolve(x.Expr, cols)
	case *query.CastExpr:
		return leftColumnsResolve(x.Expr, cols)
	case *query.FunctionCall:
		for _, a := range x.Args {
			if !leftColumnsResolve(a, cols) {
				return false
			}
		}
	}
	return true
}

// detectExprEqualityJoin recognizes `alias.col = <expression of the left
// tables>` (either way round) for a hash join keyed by the expression's
// value on each left row: the column's index in rightCols and the
// expression.
func detectExprEqualityJoin(cond query.Expression, leftCols, rightCols []ColumnDef, alias string) (query.Expression, int, bool) {
	b, ok := cond.(*query.BinaryExpr)
	if !ok || b.Operator != query.TokenEq {
		return nil, 0, false
	}
	for _, pair := range [2][2]query.Expression{{b.Left, b.Right}, {b.Right, b.Left}} {
		q, ok := pair[0].(*query.QualifiedIdentifier)
		if !ok || !strings.EqualFold(q.Table, alias) {
			continue
		}
		ri := -1
		for i := range rightCols {
			if strings.EqualFold(rightCols[i].Name, q.Column) {
				ri = i
				break
			}
		}
		if ri >= 0 && leftSideOnly(pair[1], alias) && leftColumnsResolve(pair[1], leftCols) {
			return pair[1], ri, true
		}
	}
	return nil, 0, false
}

// JoinMainAccess reports, for EXPLAIN, how a join's main table is read
// when its own WHERE gives no lookup but an inner-joined table's does
// (joinMainKeysThroughJoined): the main column's index (or
// PrimaryKeyAccess) and the candidate count. ok is false when the main
// table is scanned.
func (c *Catalog) JoinMainAccess(stmt *query.SelectStmt) (index string, rows int64, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if stmt == nil || stmt.From == nil || stmt.Where == nil || len(stmt.Joins) == 0 {
		return "", 0, false
	}
	table := c.joinBaseTable(stmt.From)
	if table == nil {
		return "", 0, false
	}
	keys, col, ok, err := c.joinMainKeysThroughJoined(stmt, table, nil)
	if err != nil || !ok {
		return "", 0, false
	}
	index = c.indexForColumn(table.Name, col)
	if index == "__PK__" {
		index = PrimaryKeyAccess
	}
	return index, int64(len(keys)), true
}

// joinMainKeysOrderedWalk serves the main rows of a page of a LEFT-joined
// list, `SELECT ... FROM posts p LEFT JOIN comments c ON ... WHERE
// p.status = ? ORDER BY p.id DESC LIMIT 20`: it joined every published
// post (26,000 of 80,000) and sorted them for 20 rows (75 ms). With only
// LEFT joins every main row gives at least one result row, and ordering by
// the main table's primary key keeps each main row's result rows
// together, so the first LIMIT + OFFSET main rows passing the WHERE (in
// key order) hold every row of the page; the ordered primary-key walk
// finds them (orderedPKCandidates), and the join, sort and LIMIT run on
// those as before. The WHERE must read the main table only (a condition
// on a joined table decides after the join), and grouping, DISTINCT,
// aggregates and windows are refused.
func (c *Catalog) joinMainKeysOrderedWalk(stmt *query.SelectStmt, main *TableDef, args []interface{}) ([]string, bool) {
	if len(stmt.OrderBy) != 1 || stmt.Limit == nil || len(stmt.GroupBy) > 0 || stmt.Having != nil || stmt.Distinct ||
		len(main.PrimaryKey) != 1 || stmt.From == nil || stmt.From.Name == "" {
		return nil, false
	}
	for _, col := range stmt.Columns {
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(col, &aggs)
		var wins []*query.WindowExpr
		query.CollectWindowExprs(col, &wins)
		if len(aggs) > 0 || len(wins) > 0 {
			return nil, false
		}
	}
	alias := stmt.From.Alias
	if alias == "" {
		alias = stmt.From.Name
	}
	bare := map[string]bool{}
	for _, col := range main.Columns {
		bare[toLowerFast(col.Name)] = true
	}
	for _, j := range stmt.Joins {
		if j.Type != query.TokenLeft || j.Table == nil || j.Table.Subquery != nil || j.Table.SubqueryStmt != nil ||
			j.Table.JoinGroup != nil || j.Table.JSONTable != nil || j.Table.Lateral {
			return nil, false
		}
		joined, err := c.getTableLocked(j.Table.Name)
		if err != nil {
			return nil, false
		}
		for _, col := range joined.Columns {
			delete(bare, toLowerFast(col.Name)) // an unqualified name joined has too is ambiguous here
		}
	}
	ob := stmt.OrderBy[0]
	if ob.NullsSpecified || !onlyColumnsOf(ob.Expr, alias, bare) {
		return nil, false
	}
	switch e := ob.Expr.(type) {
	case *query.Identifier:
		if !strings.EqualFold(e.Name, main.PrimaryKey[0]) {
			return nil, false
		}
	case *query.QualifiedIdentifier:
		if !strings.EqualFold(e.Column, main.PrimaryKey[0]) {
			return nil, false
		}
	default:
		return nil, false
	}
	if stmt.Where != nil && !onlyColumnsOf(stmt.Where, alias, bare) {
		return nil, false
	}
	walk := &query.SelectStmt{
		From:    &query.TableRef{Name: main.Name},
		Columns: []query.Expression{&query.StarExpr{}},
		Where:   unqualifyIndexExpr(stmt.Where, main.Name, []string{alias}),
		OrderBy: []*query.OrderByExpr{{Expr: &query.Identifier{Name: main.PrimaryKey[0]}, Desc: ob.Desc}},
		Limit:   stmt.Limit,
		Offset:  stmt.Offset,
	}
	return c.orderedPKCandidates(main, walk, args, false)
}
