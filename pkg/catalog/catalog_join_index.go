package catalog

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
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

// joinLookupTable is joinBaseTable for the reads that look rows up by
// key (liveRowsByKeys), which also serve partitioned tables: a join on a
// partitioned table's primary key read every partition (400 ms for one
// row of 200,000).
func (c *Catalog) joinLookupTable(ref *query.TableRef) *TableDef {
	if t := c.joinBaseTable(ref); t != nil {
		return t
	}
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
	if err != nil || t.Partition == nil || t.Type == "foreign" {
		return nil
	}
	return t
}

// pendingKeysOf lists the keys of the transaction's writes to table.
func (c *Catalog) pendingKeysOf(table *TableDef) []string {
	ts := c.getCurrentTxn()
	if ts == nil || ts.pendingLen() == 0 {
		return nil
	}
	var keys []string
	for _, m := range ts.pendingWriteMapsFor(table) {
		for k := range m.keys() {
			keys = append(keys, k)
		}
	}
	return keys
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
		if table := c.joinLookupTable(stmt.From); table != nil {
			return table.Columns, nil, true, nil
		}
	}
	table := c.joinLookupTable(stmt.From)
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
	if (!ok || len(keys) >= 1024) && table.Partition == nil {
		// A page of a LEFT-joined list ordered by the main table's key.
		if walked, walkOK := c.joinMainKeysOrderedWalk(stmt, table, args); walkOK {
			keys, ok = walked, true
		}
	}
	if !ok && table.Partition == nil {
		if keys, _, ok, err = c.joinMainKeysThroughJoined(stmt, table, args); err != nil || !ok {
			return nil, nil, false, err
		}
	}
	if !ok {
		return nil, nil, false, nil
	}
	var rows [][]interface{}
	if table.Partition != nil {
		// The main table's rows in the order its lookup reads them.
		keys = c.orderPartitionCandidates(table, stmt, args, sortedUniqueKeys(append([]string(nil), keys...)))
		rows, err = c.livePartitionRowsByKeys(table, keys, true)
	} else {
		rows, err = c.liveRowsByKeys(table, keys)
	}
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
	table := c.joinLookupTable(join.Table)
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
	if cols, rows, ok, err := c.joinRowsByCompositeIndex(join, table, alias, left, leftCols, args); ok || err != nil {
		return cols, rows, ok, err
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
		keys = append(keys, c.pendingKeysOf(table)...)
		rows, err := c.liveRowsByKeys(table, sortedUniqueKeys(keys))
		if err != nil {
			return nil, nil, false, err
		}
		return table.Columns, rows, true, nil
	}
	return nil, nil, false, nil
}

// joinRowsByCompositeIndex is joinRowsByIndex through a composite index
// whose two or more leading columns the ON condition's equalities fix:
// `l.shop = o.shop AND l.ord = o.no` with KEY (shop, ord) looked up the
// rows of each shop only, so every left row of a shop met every row of
// it (O(n^2): 3 s at 20,000 rows). Each left row's values of the prefix
// are looked up together. ok is false when no index has such a prefix.
func (c *Catalog) joinRowsByCompositeIndex(join *query.JoinClause, table *TableDef, alias string, left [][]interface{}, leftCols []ColumnDef, args []interface{}) ([]ColumnDef, [][]interface{}, bool, error) {
	others := map[string]query.Expression{}
	template := map[string]compositeEquality{}
	for _, conj := range andConjuncts(join.Condition) {
		col, other, found := joinEquality(conj, alias, table)
		if !found {
			continue
		}
		key := strings.ToLower(col)
		if _, dup := others[key]; !dup {
			others[key] = other
			template[key] = compositeEquality{value: int64(0)}
		}
	}
	if len(others) < 2 {
		return nil, nil, false, nil
	}
	bestName, bestK := c.compositePrefixIndexFor(table.Name, template)
	if bestName == "" || bestK < 2 {
		return nil, nil, false, nil
	}
	prefix := c.indexes[bestName].Columns[:bestK]
	seen := map[string]bool{}
	var keys []string
	for _, row := range left {
		eqs := make(map[string]compositeEquality, bestK)
		tuple := make([]string, 0, bestK)
		usable := true
		for _, col := range prefix {
			v, err := evaluateExpression(c, row, leftCols, others[strings.ToLower(col)], args)
			if err != nil {
				return nil, nil, false, nil // let the join report it
			}
			if v == nil {
				usable = false // NULL never equals: the row has no match
				break
			}
			cv, ok := c.coerceIndexSearchValue(table.Name, col, v)
			if !ok {
				return nil, nil, false, nil
			}
			eqs[strings.ToLower(col)] = compositeEquality{value: cv}
			tuple = append(tuple, typeTaggedKey(cv))
		}
		if !usable {
			continue
		}
		tk := strings.Join(tuple, "\x00")
		if seen[tk] {
			continue
		}
		seen[tk] = true
		found, ok, err := c.compositePrefixLookup(table.Name, bestName, bestK, eqs)
		if err != nil {
			return nil, nil, false, err
		}
		if !ok {
			return nil, nil, false, nil
		}
		keys = append(keys, found...)
	}
	// The index trees learn a transaction's writes at COMMIT.
	keys = append(keys, c.pendingKeysOf(table)...)
	rows, err := c.liveRowsByKeys(table, sortedUniqueKeys(keys))
	if err != nil {
		return nil, nil, false, err
	}
	return table.Columns, rows, true, nil
}

// liveRowsByKeys reads the live rows of keys (in key order) through the
// transaction's pending writes and applies RLS.
func (c *Catalog) liveRowsByKeys(table *TableDef, keys []string) ([][]interface{}, error) {
	if table.Partition != nil {
		return c.livePartitionRowsByKeys(table, keys, false)
	}
	tree := c.tableTrees[table.Name]
	var pending *pendingTreeWrites
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		pending = ts.getPendingWriteMap()[table.Name]
	}
	if !sort.StringsAreSorted(keys) {
		keys = sortedUniqueKeys(append([]string(nil), keys...))
	}
	rows := make([][]interface{}, 0, len(keys))
	for _, k := range keys {
		value, err := tree.Get([]byte(k))
		if pw, ok := pending.get(k); ok {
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
	return c.filterRowsForSelectRLSLocked(c.currentRLSCtx(), table.Name, table.Columns, rows)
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
	return oneSideOnly(e, func(table string) bool { return !strings.EqualFold(table, alias) })
}

// oneSideOnly reports whether e is a column of a table side accepts, a
// literal or a placeholder, or arithmetic, a CAST or a deterministic
// string function of those.
func oneSideOnly(e query.Expression, side func(table string) bool) bool {
	switch x := e.(type) {
	case *query.QualifiedIdentifier:
		return side(x.Table)
	case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
		return true
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent, query.TokenConcat:
			return oneSideOnly(x.Left, side) && oneSideOnly(x.Right, side)
		}
	case *query.UnaryExpr:
		return x.Operator == query.TokenMinus && oneSideOnly(x.Expr, side)
	case *query.CastExpr:
		return oneSideOnly(x.Expr, side)
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "LOWER", "UPPER", "LCASE", "UCASE", "TRIM", "LTRIM", "RTRIM", "CONCAT", "COALESCE", "IFNULL", "ABS":
			if x.Distinct || x.Filter != nil || len(x.OrderBy) > 0 || len(x.Args) == 0 {
				return false
			}
			for _, a := range x.Args {
				if !oneSideOnly(a, side) {
					return false
				}
			}
			return true
		}
	}
	return false
}

// rightColumnsOnly reports whether e reads the joined table (alias) and
// only its columns in rightCols, in an expression shape oneSideOnly
// accepts.
func rightColumnsOnly(e query.Expression, alias string, rightCols []ColumnDef) bool {
	reads := false
	ok := oneSideOnly(e, func(table string) bool { return strings.EqualFold(table, alias) })
	if !ok {
		return false
	}
	var walk func(query.Expression) bool
	walk = func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.QualifiedIdentifier:
			reads = true
			return columnIndexByName(rightCols, x.Column) >= 0
		case *query.BinaryExpr:
			return walk(x.Left) && walk(x.Right)
		case *query.UnaryExpr:
			return walk(x.Expr)
		case *query.CastExpr:
			return walk(x.Expr)
		case *query.FunctionCall:
			for _, a := range x.Args {
				if !walk(a) {
					return false
				}
			}
		}
		return true
	}
	return walk(e) && reads
}

func columnIndexByName(cols []ColumnDef, name string) int {
	for i := range cols {
		if strings.EqualFold(cols[i].Name, name) {
			return i
		}
	}
	return -1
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

// detectExprPairEqualityJoin recognizes `<expression of the joined
// table> = <expression of the left tables>` (either way round, the joined
// side not a plain column: detectExprEqualityJoin has those) for a hash
// join keyed by the two values: `t.id % 1000 = t2.id` ran the nested loop,
// 598 s for 1,000 x 1,000,000 rows.
func detectExprPairEqualityJoin(cond query.Expression, leftCols, rightCols []ColumnDef, alias string) (left, right query.Expression, ok bool) {
	b, isBin := cond.(*query.BinaryExpr)
	if !isBin || b.Operator != query.TokenEq {
		return nil, nil, false
	}
	for _, pair := range [2][2]query.Expression{{b.Left, b.Right}, {b.Right, b.Left}} {
		if rightColumnsOnly(pair[0], alias, rightCols) && leftSideOnly(pair[1], alias) && leftColumnsResolve(pair[1], leftCols) {
			return pair[1], pair[0], true
		}
	}
	return nil, nil, false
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

// Pages of joined lists ordered by a main-table column: `SELECT p.*,
// u.name FROM posts p JOIN users u ON u.id = p.user_id ORDER BY
// p.created_at DESC LIMIT 20` joined every post and sorted the result for
// 20 rows (320 ms on 80,000 posts). batchedOrderedJoin runs the join over
// the first k main rows in ORDER BY order (an ordered primary-key or
// index walk), k growing fourfold until the page is full or every main
// row was taken: every result row of a later main row sorts after the
// page's rows, so a full page from the first k main rows is the page.
// The WHERE's conditions on the main table alone narrow the walk; the
// join evaluates the whole WHERE as before.

// joinWalkBudget is the main-row budget of one batched join run, bound to
// the goroutine running it (joinWalkBudgets).
type joinWalkBudget struct {
	stmt      *query.SelectStmt // the statement it is for (not its subqueries' joins)
	k         int
	used      bool // the walk served the main rows
	exhausted bool // it found fewer than k (every main row was taken)
}

var joinWalkBudgets sync.Map // goroutine id -> *joinWalkBudget

// batchedOrderedJoin runs a non-aggregate join SELECT through ordered
// main-row batches when it qualifies; ok is false otherwise.
func (c *Catalog) batchedOrderedJoin(stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo) ([]string, [][]interface{}, bool, error) {
	main := c.joinBaseTable(stmt.From)
	if main == nil || c.joinOrderedWalkShape(stmt, main) == nil {
		return nil, nil, false, nil
	}
	limit, offset := 0, 0
	for i, e := range []query.Expression{stmt.Limit, stmt.Offset} {
		if e == nil {
			continue
		}
		v, err := evaluateExpression(c, nil, nil, e, args)
		n, isInt := toInt(v)
		if err != nil || !isInt || n < 0 {
			return nil, nil, false, nil
		}
		if i == 0 {
			limit = n
		} else {
			offset = n
		}
	}
	if limit <= 0 || limit+offset > maxOrderedPKRows {
		return nil, nil, false, nil
	}
	tree, ok := c.tableTrees[main.Name]
	if !ok {
		return nil, nil, false, nil
	}
	gid := goroutineID()
	for k := limit + offset; ; k *= 4 {
		budget := &joinWalkBudget{stmt: stmt, k: k}
		joinWalkBudgets.Store(gid, budget)
		cols, rows, err := c.executeSelectWithJoin(stmt, args, selectCols)
		joinWalkBudgets.Delete(gid)
		if err != nil || !budget.used || budget.exhausted || len(rows) >= limit {
			return cols, rows, true, err
		}
		if k*4 > tree.Size()/4 {
			return nil, nil, false, nil // most of the table: the plain join
		}
	}
}

// joinOrderedWalkShape returns the ORDER BY column a batched join walks,
// or nil: one ORDER BY item naming a main-table column, LIMIT, INNER and
// LEFT joins of base tables, no grouping, DISTINCT, aggregates, windows,
// locking or row-level security.
func (c *Catalog) joinOrderedWalkShape(stmt *query.SelectStmt, main *TableDef) *ColumnDef {
	if len(stmt.OrderBy) != 1 || stmt.Limit == nil || len(stmt.GroupBy) > 0 || stmt.Having != nil || stmt.Distinct ||
		stmt.AsOf != nil || isForUpdate(stmt) || c.enableRLS || main.Partition != nil || len(stmt.Joins) == 0 {
		return nil
	}
	for _, col := range stmt.Columns {
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(col, &aggs)
		var wins []*query.WindowExpr
		query.CollectWindowExprs(col, &wins)
		if len(aggs) > 0 || len(wins) > 0 {
			return nil
		}
	}
	alias := joinMainAlias(stmt)
	bare := c.mainOnlyColumns(stmt, main)
	if bare == nil {
		return nil
	}
	ob := stmt.OrderBy[0]
	if ob.NullsSpecified || !onlyColumnsOf(ob.Expr, alias, bare) {
		return nil
	}
	var name string
	switch e := ob.Expr.(type) {
	case *query.Identifier:
		name = e.Name
	case *query.QualifiedIdentifier:
		name = e.Column
	default:
		return nil
	}
	return columnByName(main, name)
}

// joinMainAlias is the name the statement gives its main table.
func joinMainAlias(stmt *query.SelectStmt) string {
	if stmt.From.Alias != "" {
		return stmt.From.Alias
	}
	return stmt.From.Name
}

// mainOnlyColumns returns the lower-case names of the main table's columns
// no joined table has (an unqualified one is the main table's), or nil
// when a join is not an INNER or LEFT join of a base table.
func (c *Catalog) mainOnlyColumns(stmt *query.SelectStmt, main *TableDef) map[string]bool {
	bare := map[string]bool{}
	for _, col := range main.Columns {
		bare[toLowerFast(col.Name)] = true
	}
	for _, j := range stmt.Joins {
		switch j.Type {
		case query.TokenLeft, query.TokenInner, query.TokenJoin:
		default:
			return nil
		}
		if j.Table == nil || j.Table.Subquery != nil || j.Table.SubqueryStmt != nil || j.Table.JoinGroup != nil ||
			j.Table.JSONTable != nil || j.Table.Lateral || j.Natural {
			return nil
		}
		joined, err := c.getTableLocked(j.Table.Name)
		if err != nil {
			return nil
		}
		for _, col := range joined.Columns {
			delete(bare, toLowerFast(col.Name))
		}
	}
	return bare
}

// joinMainKeysOrderedWalk gives a batched join run (joinWalkBudget) its
// main rows: the first k keys in ORDER BY order whose rows pass the
// WHERE's main-table conditions.
func (c *Catalog) joinMainKeysOrderedWalk(stmt *query.SelectStmt, main *TableDef, args []interface{}) ([]string, bool) {
	v, ok := joinWalkBudgets.Load(goroutineID())
	if !ok {
		return nil, false
	}
	budget := v.(*joinWalkBudget)
	if budget.stmt != stmt {
		return nil, false
	}
	col := c.joinOrderedWalkShape(stmt, main)
	if col == nil {
		return nil, false
	}
	alias := joinMainAlias(stmt)
	bare := c.mainOnlyColumns(stmt, main)
	var where query.Expression
	for _, cj := range andConjuncts(stmt.Where) {
		if onlyColumnsOf(cj, alias, bare) {
			where = andExpr(where, cj)
		}
	}
	walk := &query.SelectStmt{
		From:    &query.TableRef{Name: main.Name},
		Columns: []query.Expression{&query.StarExpr{}},
		Where:   unqualifyIndexExpr(where, main.Name, []string{alias}),
		OrderBy: []*query.OrderByExpr{{Expr: &query.Identifier{Name: col.Name}, Desc: stmt.OrderBy[0].Desc}},
		Limit:   &query.NumberLiteral{Value: float64(budget.k), Raw: strconv.Itoa(budget.k)},
	}
	keys, ok := c.orderedPKCandidates(main, walk, args, false)
	if !ok {
		keys, ok = c.orderedIndexCandidates(main, walk, args, false)
	}
	if !ok {
		return nil, false
	}
	budget.used = true
	budget.exhausted = len(keys) < budget.k
	return keys, true
}

// andExpr is a AND b, either side possibly absent.
func andExpr(a, b query.Expression) query.Expression {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenAnd, Right: b}
}

// livePartitionRowsByKeys is liveRowsByKeys for a partitioned table: each
// key's live row in any partition tree (the transaction's write first),
// returned partition by partition, each in key order, as a scan of the
// partitions meets them (and MySQL's lookups through its partitions), or
// in the keys' order (inOrder).
func (c *Catalog) livePartitionRowsByKeys(table *TableDef, keys []string, inOrder bool) ([][]interface{}, error) {
	names := table.getPartitionTreeNames()
	trees := make([]btree.TreeStore, len(names))
	for i, name := range names {
		if tree, ok := c.tableTrees[name]; ok {
			trees[i] = c.tableTreeForRead(name, tree)
		}
	}
	var pending []*pendingTreeWrites
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		m := ts.getPendingWriteMap()
		pending = make([]*pendingTreeWrites, len(names))
		for i, name := range names {
			pending[i] = m[name]
		}
	}
	if !inOrder && !sort.StringsAreSorted(keys) {
		keys = sortedUniqueKeys(append([]string(nil), keys...))
	}
	byPart := make([][][]interface{}, len(names))
	var ordered [][]interface{}
	for i, k := range keys {
		if i > 0 && k == keys[i-1] {
			continue
		}
		for p := range names {
			var value []byte
			var err error
			own := false
			if pending != nil {
				if pw, ok := pending[p].get(k); ok {
					value, own = pw.Value, true
				}
			}
			if !own && trees[p] != nil {
				value, err = trees[p].Get([]byte(k))
			}
			if err != nil || value == nil {
				continue
			}
			row, live, err := decodeLiveRow(value, len(table.Columns))
			if err != nil {
				return nil, fmt.Errorf("select: failed to decode row in table %s: %w", table.Name, err)
			}
			if live {
				if inOrder {
					ordered = append(ordered, row)
				} else {
					byPart[p] = append(byPart[p], row)
				}
				break
			}
		}
	}
	rows := ordered
	for _, part := range byPart {
		rows = append(rows, part...)
	}
	return c.filterRowsForSelectRLSLocked(c.currentRLSCtx(), table.Name, table.Columns, rows)
}
