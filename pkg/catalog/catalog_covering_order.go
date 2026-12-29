package catalog

import (
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// coveringOrderOff turns coveringScanOrder off (tests).
var coveringOrderOff bool

// SetCoveringScanOrder turns the covering index scan order on or off and
// returns a function restoring the previous setting (tests).
func SetCoveringScanOrder(on bool) func() {
	old := coveringOrderOff
	coveringOrderOff = !on
	return func() { coveringOrderOff = old }
}

// rowPickOrder is the order in which a data change reads the rows its
// WHERE picks (BindRowPick): the order of the one secondary index whose
// first column a top-level conjunct bounds by constants (a comparison,
// its NOT, IN list, BETWEEN, LIKE prefix, or an OR of them on the
// column), then
// the primary key, as MySQL's
// range access reads it (it takes the range even for most of a small
// table: UPDATE t SET b = b + 10 WHERE b < 6 LIMIT 2 changes the rows of
// the two smallest b); nil, key order, when none or several do, when the
// primary key's first column is bounded too, or for IS NULL tests.
func (c *Catalog) rowPickOrder(table *TableDef, stmt *query.SelectStmt) []*query.OrderByExpr {
	if stmt.Where == nil {
		return nil
	}
	alias := refAlias(stmt.From)
	column := func(e query.Expression) string {
		switch x := e.(type) {
		case *query.Identifier:
			return strings.ToLower(x.Name)
		case *query.QualifiedIdentifier:
			if strings.EqualFold(x.Table, alias) {
				return strings.ToLower(x.Column)
			}
		}
		return ""
	}
	var constant func(e query.Expression) bool
	constant = func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
			return true
		case *query.UnaryExpr:
			return x.Operator == query.TokenMinus && constant(x.Expr)
		}
		return false
	}
	// boundedColumn is the column cj bounds by constants, or "": an OR
	// whose every side bounds one column is a range of that column too.
	var boundedColumn func(cj query.Expression) string
	boundedColumn = func(cj query.Expression) string {
		switch e := cj.(type) {
		case *query.BinaryExpr:
			switch e.Operator {
			case query.TokenOr:
				if l := boundedColumn(e.Left); l != "" && l == boundedColumn(e.Right) {
					return l
				}
			case query.TokenEq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
				if col := column(e.Left); col != "" && constant(e.Right) {
					return col
				}
				if col := column(e.Right); col != "" && constant(e.Left) {
					return col
				}
			}
		case *query.UnaryExpr:
			// NOT (a < 3) is the range a >= 3.
			if inner, ok := e.Expr.(*query.BinaryExpr); ok && e.Operator == query.TokenNot {
				switch inner.Operator {
				case query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
					return boundedColumn(inner)
				}
			}
		case *query.BetweenExpr:
			if col := column(e.Expr); col != "" && !e.Not && constant(e.Lower) && constant(e.Upper) {
				return col
			}
		case *query.InExpr:
			if col := column(e.Expr); col != "" && !e.Not && e.Subquery == nil && e.Compare == 0 && len(e.List) > 0 {
				for _, item := range e.List {
					if !constant(item) {
						return ""
					}
				}
				return col
			}
		case *query.LikeExpr:
			if col := column(e.Expr); col != "" && !e.Not {
				if lit, ok := e.Pattern.(*query.StringLiteral); ok && lit.Value != "" && lit.Value[0] != '%' && lit.Value[0] != '_' {
					return col
				}
			}
		}
		return ""
	}
	bounded := map[string]bool{}
	for _, cj := range andConjuncts(stmt.Where) {
		if col := boundedColumn(cj); col != "" {
			bounded[col] = true
		}
	}
	if len(bounded) == 0 || len(table.PrimaryKey) > 0 && bounded[strings.ToLower(table.PrimaryKey[0])] {
		return nil
	}
	var pick *IndexDef
	for _, idx := range c.indexes {
		if idx == nil || !strings.EqualFold(idx.TableName, table.Name) || idx.Hidden || idx.Invisible ||
			idx.Spatial || len(idx.Columns) == 0 || !bounded[strings.ToLower(idx.Columns[0])] {
			continue
		}
		if pick != nil || idx.prefixKeyed() {
			return nil // MySQL chooses among them by cost
		}
		pick = idx
	}
	if pick == nil || isNullTestOf(stmt.Where, strings.ToLower(pick.Columns[0])) {
		return nil
	}
	order := make([]*query.OrderByExpr, 0, len(pick.Columns)+len(table.PrimaryKey))
	seen := map[string]bool{}
	add := func(name string, desc bool) {
		if !seen[strings.ToLower(name)] {
			seen[strings.ToLower(name)] = true
			order = append(order, &query.OrderByExpr{Expr: &query.Identifier{Name: name}, Desc: desc})
		}
	}
	for i, name := range pick.Columns {
		add(name, pick.partDesc(i))
	}
	for _, name := range table.PrimaryKey {
		add(name, false)
	}
	return order
}

// rowPicks holds goroutines picking the rows of a data change
// (BindRowPick).
var rowPicks sync.Map

// BindRowPick marks the calling goroutine's queries as the row pick of a
// data change (the rows an UPDATE/DELETE ... LIMIT or an UPDATE IGNORE
// changes) until the returned function runs. A data change reads whole
// rows, so MySQL reads them through a range of the index its WHERE
// bounds, or else through the table in key order, never by scanning a
// covering index: such a query reads in rowPickOrder instead of
// coveringScanOrder (DELETE FROM t LIMIT 2 deletes the first two rows in
// key order, not the first two of a covering index).
func BindRowPick() func() {
	return bindRowPick(false)
}

// BindDeleteRowPick is BindRowPick for a DELETE ... ORDER BY ... LIMIT:
// MySQL reads the rows its WHERE's index range gives and sorts them
// whole (no bounded queue), so a range lookup's candidates keep their
// index order into the sort (mysqlIndexFilesortPlan), even when another
// index gives the ORDER BY's order.
func BindDeleteRowPick() func() {
	return bindRowPick(true)
}

func bindRowPick(del bool) func() {
	gid := goroutineID()
	prev, had := rowPicks.Load(gid)
	rowPicks.Store(gid, del)
	return func() {
		if had {
			rowPicks.Store(gid, prev)
		} else {
			rowPicks.Delete(gid)
		}
	}
}

func rowPickBound() bool {
	_, ok := rowPicks.Load(goroutineID())
	return ok
}

// deleteRowPickBound reports a BindDeleteRowPick binding.
func deleteRowPickBound() bool {
	v, ok := rowPicks.Load(goroutineID())
	return ok && v.(bool)
}

// coveringScanOrder returns the ORDER BY standing for the order in which
// MySQL 8.4 reads a single-table SELECT without one through a covering
// secondary index, or nil. When a secondary index holds every column the
// statement reads (the primary key's columns are in every secondary
// index), InnoDB scans the index instead of the table: MySQL's
// find_shortest_key picks the covering index with the shortest key (the
// first in key order of equal ones), and the primary key when that index
// has as many parts as the table has columns. The rows then come in that
// index's order, ties by primary key: SELECT id FROM t with KEY (g)
// returns the ids in g order. A WHERE may only name columns that lead no
// index but the chosen one (MySQL could read another index's range, or
// the primary key's), so that a range of the chosen index keeps its order.
// Only MySQL protocol sessions follow it, as for the filesort ties.
func (c *Catalog) coveringScanOrder(table *TableDef, stmt *query.SelectStmt, hasWindowFuncs bool) []*query.OrderByExpr {
	for _, e := range stmt.Columns {
		if exprHasAggregate(e) {
			return nil
		}
	}
	return c.coveringReadOrder(table, stmt, hasWindowFuncs, false)
}

// ungroupedCoveringOrder is coveringScanOrder for an aggregate without
// GROUP BY, whose rows MySQL meets in the covering index's order: the
// keys, all ascending, when the result depends on that order
// (orderSensitiveAggregates), else nil.
func (c *Catalog) ungroupedCoveringOrder(table *TableDef, stmt *query.SelectStmt) []*query.OrderByExpr {
	if stmt == nil || len(stmt.GroupBy) > 0 || stmt.AsOf != nil || !orderSensitiveAggregates(table, stmt) ||
		c.estimatedTableRows(table) > groupCoverMaxRows {
		return nil
	}
	return c.coveringReadOrder(table, stmt, false, false)
}

// groupedCoveringOrder is ungroupedCoveringOrder for a GROUP BY MySQL
// groups in a temporary table (no index leads with its columns, no
// sort-based aggregate): it meets the rows in the covering index's order,
// which gives the groups' first-appearance order, a case-insensitive
// group's spelling and the order inside GROUP_CONCAT.
func (c *Catalog) groupedCoveringOrder(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) []*query.OrderByExpr {
	if stmt == nil || len(stmt.GroupBy) == 0 || stmt.AsOf != nil || stmt.Rollup || sortBasedAggregates(stmt) ||
		c.estimatedTableRows(table) > groupCoverMaxRows {
		return nil
	}
	if c.groupIndexRead(table, stmt, specs, len(stmt.OrderBy) > 0) != nil && !c.groupingRemoved(table, stmt, specs) {
		return nil
	}
	if len(specs) <= len(table.PrimaryKey) {
		leadsPK := true
		for i, spec := range specs {
			if spec.index < 0 || spec.index >= len(table.Columns) || !strings.EqualFold(table.Columns[spec.index].Name, table.PrimaryKey[i]) {
				leadsPK = false
				break
			}
		}
		if leadsPK && !(len(specs) == len(table.PrimaryKey) && c.groupingRemoved(table, stmt, specs)) {
			return nil // grouped through the clustered primary key: table order
		}
	}
	cp := *stmt
	cp.OrderBy = nil
	return c.coveringReadOrder(table, &cp, false, true)
}

// orderSensitiveAggregates reports select items of an ungrouped
// aggregate whose value depends on the order of the rows: GROUP_CONCAT
// without its own ORDER BY, JSON_ARRAYAGG/JSON_OBJECTAGG, the
// statistical aggregates and SUM/AVG of a floating column (their last
// digits), or a column outside an aggregate (its first row's value).
func orderSensitiveAggregates(table *TableDef, stmt *query.SelectStmt) bool {
	return orderSensitiveItems(table, stmt, nil)
}

// orderSensitiveItems is orderSensitiveAggregates where the columns in
// grouped (lower case) are the group's own value, the same in every row.
func orderSensitiveItems(table *TableDef, stmt *query.SelectStmt, grouped map[string]bool) bool {
	sensitive := false
	var walk func(e query.Expression, inAgg bool)
	walk = func(e query.Expression, inAgg bool) {
		if sensitive || e == nil {
			return
		}
		switch x := e.(type) {
		case *query.AliasExpr:
			walk(x.Expr, inAgg)
		case *query.Identifier:
			if !inAgg && !grouped[strings.ToLower(x.Name)] {
				sensitive = true
			}
		case *query.QualifiedIdentifier:
			if !inAgg && !grouped[strings.ToLower(x.Column)] {
				sensitive = true
			}
		case *query.FunctionCall:
			switch strings.ToUpper(x.Name) {
			case "GROUP_CONCAT":
				if len(x.OrderBy) == 0 {
					sensitive = true
				}
				return
			case "JSON_ARRAYAGG", "JSON_OBJECTAGG", "STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP",
				"VARIANCE", "VAR_POP", "VAR_SAMP":
				sensitive = true
				return
			case "SUM", "AVG":
				if len(x.Args) == 1 {
					if id, ok := x.Args[0].(*query.Identifier); ok {
						if j := table.GetColumnIndex(id.Name); j >= 0 && table.Columns[j].Type == "REAL" {
							sensitive = true
						}
					}
				}
				return
			case "COUNT", "MIN", "MAX", "BIT_AND", "BIT_OR", "BIT_XOR":
				return
			}
			for _, a := range x.Args {
				walk(a, inAgg)
			}
		case *query.BinaryExpr:
			walk(x.Left, inAgg)
			walk(x.Right, inAgg)
		case *query.UnaryExpr:
			walk(x.Expr, inAgg)
		}
	}
	for _, e := range stmt.Columns {
		walk(e, false)
	}
	return sensitive
}

// coveringReadOrder is the index order of coveringScanOrder, aggregates
// allowed.
func (c *Catalog) coveringReadOrder(table *TableDef, stmt *query.SelectStmt, hasWindowFuncs, grouped bool) []*query.OrderByExpr {
	if !c.coveringShape(table, stmt, hasWindowFuncs, grouped) {
		return nil
	}
	if rowPickBound() {
		return c.rowPickOrder(table, stmt)
	}
	alias := refAlias(stmt.From)
	read := joinReadColumns(stmt, alias, table.Columns)
	if read == nil {
		// Every column (SELECT *): an index holding all of them with the
		// primary key still covers the statement.
		read = make([]bool, len(table.Columns))
		for i := range read {
			read[i] = true
		}
	}
	if len(stmt.GroupBy) > 0 {
		for _, g := range stmt.GroupBy {
			for _, name := range unqualifiedColumnNames(g) {
				if k := table.GetColumnIndex(name); k >= 0 {
					read[k] = true
				}
			}
		}
	}
	if extra, ok := blockExtraReads.Load(extraReadKey(stmt.From)); ok {
		for _, name := range extra.([]string) {
			if k := table.GetColumnIndex(name); k >= 0 {
				read[k] = true
			}
		}
	}
	best, leaders, covering := c.coveringScanIndex(table, read)
	if best == nil {
		return nil
	}
	// whereReads reports whether MySQL reads idx for the statement's
	// WHERE: its conditions name idx's first column only, or columns no
	// key leads.
	whereReads := func(idx *IndexDef) bool {
		if stmt.Where == nil {
			return true
		}
		where := joinReadColumns(&query.SelectStmt{From: stmt.From, Where: stmt.Where}, alias, table.Columns)
		if where == nil {
			return false
		}
		lead := strings.ToLower(idx.Columns[0])
		if isNullTestOf(stmt.Where, lead) {
			return false // ref_or_null reads the value's entries before the NULLs
		}
		for i, need := range where {
			if !need {
				continue
			}
			name := strings.ToLower(table.Columns[i].Name)
			// Of keys leading with the chosen index's first column,
			// MySQL reads the range of the one covering the statement
			// (the others need a row lookup per entry).
			if name == lead && covering[name] == 1 {
				continue
			}
			if n := leaders[name]; n > 1 || (n == 1 && name != lead) {
				return false
			}
		}
		return true
	}
	if d := c.distinctOrderIndex(table, stmt, read); d != nil && whereReads(d) {
		best = d
	} else if !whereReads(best) {
		return nil
	}
	order := make([]*query.OrderByExpr, 0, len(best.Columns)+len(table.PrimaryKey))
	seen := map[string]bool{}
	qualifier := alias
	if qualifier == "" {
		qualifier = stmt.From.Name
	}
	add := func(name string, desc bool) {
		if seen[strings.ToLower(name)] {
			return
		}
		seen[strings.ToLower(name)] = true
		// Qualified: a select item aliased like the column (SELECT id,
		// NULL AS g) must not stand for it.
		var key query.Expression = &query.Identifier{Name: name}
		if qualifier != "" && selectAliasNamed(stmt, name) {
			key = &query.QualifiedIdentifier{Table: qualifier, Column: name}
		}
		order = append(order, &query.OrderByExpr{Expr: key, Desc: desc})
	}
	for i, name := range best.Columns {
		desc := i < len(best.ColumnOptions) && strings.Contains(strings.ToUpper(best.ColumnOptions[i]), "DESC")
		add(name, desc)
	}
	for _, name := range table.PrimaryKey {
		add(name, false)
	}
	return order
}

// distinctOrderIndex is the covering index a SELECT DISTINCT of plain
// columns reads in MySQL when the columns lead it: DISTINCT becomes a
// grouping, which MySQL takes from an index giving its order rather than
// the shortest covering key (SELECT DISTINCT c0 over KEY (c1, c0) and
// KEY (c0, c2) reads the second, in c0 order). The shortest of such
// indexes, the first in key order of equal ones; nil when none.
func (c *Catalog) distinctOrderIndex(table *TableDef, stmt *query.SelectStmt, read []bool) *IndexDef {
	if !stmt.Distinct || len(stmt.GroupBy) > 0 || len(stmt.OrderBy) > 0 || len(stmt.Columns) == 0 || stmt.Limit != nil {
		return nil // (with a LIMIT, MySQL reads the shortest key)
	}
	want := map[string]bool{}
	var wantOrder []string
	for _, item := range stmt.Columns {
		if a, ok := item.(*query.AliasExpr); ok {
			item = a.Expr
		}
		var name string
		switch x := item.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			name = x.Column
		default:
			return nil
		}
		if table.GetColumnIndex(name) < 0 {
			return nil
		}
		want[strings.ToLower(name)] = true
		wantOrder = append(wantOrder, strings.ToLower(name))
	}
	inPK := func(name string) bool {
		for _, k := range table.PrimaryKey {
			if strings.EqualFold(k, name) {
				return true
			}
		}
		return false
	}
	var indexes []*IndexDef
	for _, idx := range c.indexes {
		if idx != nil && strings.EqualFold(idx.TableName, table.Name) && !idx.Hidden {
			indexes = append(indexes, idx)
		}
	}
	sortTableIndexes(table, indexes)
	var best *IndexDef
	bestLen, bestInOrder := -1, false
	for _, idx := range indexes {
		if len(idx.Columns) < len(want) || idx.Invisible || idx.Spatial || idx.prefixKeyed() {
			continue
		}
		leads, inOrder := true, true
		for i, name := range idx.Columns[:len(want)] {
			if !want[strings.ToLower(name)] {
				leads = false
				break
			}
			if i >= len(wantOrder) || wantOrder[i] != strings.ToLower(name) {
				inOrder = false
			}
		}
		if !leads {
			continue
		}
		in := map[string]bool{}
		n := 0
		usable := true
		for _, name := range idx.Columns {
			in[strings.ToLower(name)] = true
			j := table.GetColumnIndex(name)
			if j < 0 {
				usable = false
				break
			}
			b, ok := mysqlKeyPartLength(&table.Columns[j], table, inPK(name))
			if !ok {
				usable = false
				break
			}
			n += b
		}
		if !usable {
			continue
		}
		for _, name := range table.PrimaryKey {
			in[strings.ToLower(name)] = true
		}
		covered := true
		for i, need := range read {
			if need && !in[strings.ToLower(table.Columns[i].Name)] {
				covered = false
				break
			}
		}
		// A key in the select list's order wins (SELECT DISTINCT a, b
		// reads KEY (a, b, c), not the shorter KEY (b, a)).
		if covered && (best == nil || inOrder && !bestInOrder || inOrder == bestInOrder && n < bestLen) {
			best, bestLen, bestInOrder = idx, n, inOrder
		}
	}
	return best
}

// mysqlKeyPartLength is the bytes a whole column takes in a MySQL key
// (key_info.key_length's share): its storage length, 2 more for a
// variable-length string, 1 more when nullable; false for a type whose
// length is not known here.
func mysqlKeyPartLength(col *ColumnDef, table *TableDef, inPK bool) (int, bool) {
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return 0, false
	}
	toN := func(v interface{}) int {
		n, _ := toInt(v)
		return n
	}
	frac := func() int {
		p := toN(d.datetimePrecision)
		return (p + 1) / 2
	}
	mb := func() int {
		coll := col.Collation
		if coll == "" {
			coll = table.Collation
		}
		switch cs := collationCharset(coll); {
		case coll == "":
			return 4
		case cs == "utf8mb4", cs == "utf16", cs == "utf32", cs == "gb18030":
			return 4
		case cs == "utf8mb3", cs == "utf8", cs == "ujis", cs == "eucjpms":
			return 3
		case cs == "ucs2", cs == "gbk", cs == "sjis", cs == "cp932", cs == "big5", cs == "euckr", cs == "gb2312":
			return 2
		default:
			return 1
		}
	}
	var n int
	switch d.dataType {
	case "tinyint", "year":
		n = 1
	case "smallint":
		n = 2
	case "mediumint", "date":
		n = 3
	case "int", "integer":
		n = 4
	case "bigint", "double", "real":
		n = 8
	case "float":
		n = 4
		if p := toN(d.precision); p > 24 {
			n = 8
		}
	case "decimal", "numeric":
		p, s := toN(d.precision), toN(d.scale)
		n = decimalBinarySize(p-s) + decimalBinarySize(s)
	case "time":
		n = 3 + frac()
	case "datetime":
		n = 5 + frac()
	case "timestamp":
		n = 4 + frac()
	case "char":
		n = toN(d.charLen) * mb()
	case "varchar":
		n = toN(d.charLen)*mb() + 2
	case "binary":
		n = toN(d.charLen)
	case "varbinary":
		n = toN(d.charLen) + 2
	case "bit":
		n = (toN(d.precision) + 7) / 8
	default:
		return 0, false // ENUM/SET, TEXT, BLOB, JSON, spatial: not followed
	}
	if !col.NotNull && !col.PrimaryKey && !inPK {
		n++
	}
	return n, true
}

// decimalBinarySize is the bytes MySQL's binary DECIMAL format takes for
// digits integer or fraction digits: four per nine, the rest packed.
func decimalBinarySize(digits int) int {
	if digits <= 0 {
		return 0
	}
	rest := [...]int{0, 1, 1, 2, 2, 3, 3, 4, 4, 4}
	return digits/9*4 + rest[digits%9]
}

// wholeStatements holds statements a rewrite made to stand for a whole
// statement (a merged view), run as nested ones (selectLocked).
var wholeStatements sync.Map

// markWholeStatement marks stmt as a whole statement until the returned
// function runs.
func markWholeStatement(stmt *query.SelectStmt) func() {
	wholeStatements.Store(stmt, struct{}{})
	return func() { wholeStatements.Delete(stmt) }
}

// selectBlock runs stmt, nested, as a query block of its own (a derived
// table, a CTE, a set operation's branch, a view materialized): MySQL
// reads it through a covering index like a whole statement.
func (c *Catalog) selectBlock(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	stmt, done := withoutIgnoredOrder(stmt) // catalog_derived_order.go
	defer done()
	if _, free := orderFreeBlocks.Load(stmt); !free {
		defer markWholeStatement(stmt)()
	}
	return c.selectLocked(stmt, args)
}

// orderFreeBlocks holds derived queries whose row order their outer query
// cannot see (markOrderFreeDerived): they skip the sort standing for the
// covering index's order.
var orderFreeBlocks sync.Map

// markOrderFreeDerived marks from's derived query as order-free until the
// returned function runs when the outer query stmt only counts its rows:
// no joins, GROUP BY, ORDER BY or LIMIT, every item a COUNT or a constant,
// and the derived query has no LIMIT of its own that would pick rows by
// that order. SELECT COUNT(*) FROM (SELECT id FROM t) d then reads the
// derived rows unsorted (4.5x faster on 300k rows).
func markOrderFreeDerived(stmt *query.SelectStmt, from *query.TableRef) func() {
	sel, ok := from.SubqueryStmt.(*query.SelectStmt)
	if from.SubqueryStmt == nil {
		sel, ok = from.Subquery, from.Subquery != nil
	}
	if !ok || sel.Limit != nil || sel.Offset != nil || len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 ||
		stmt.Limit != nil || stmt.Offset != nil || len(stmt.OrderBy) > 0 || len(stmt.Columns) == 0 {
		return func() {}
	}
	for _, item := range stmt.Columns {
		if a, isAlias := item.(*query.AliasExpr); isAlias {
			item = a.Expr
		}
		switch x := item.(type) {
		case *query.NumberLiteral, *query.StringLiteral:
		case *query.FunctionCall:
			if !strings.EqualFold(x.Name, "COUNT") {
				return func() {}
			}
		default:
			return func() {}
		}
	}
	orderFreeBlocks.Store(sel, struct{}{})
	return func() { orderFreeBlocks.Delete(sel) }
}

// isWholeStatement reports a statement markWholeStatement marked.
func isWholeStatement(stmt *query.SelectStmt) bool {
	_, ok := wholeStatements.Load(stmt)
	return ok
}

// isNullTestOf reports an IS NULL test of column col (lower case) among
// e's conjuncts and disjuncts.
func isNullTestOf(e query.Expression, col string) bool {
	switch x := e.(type) {
	case *query.BinaryExpr:
		return isNullTestOf(x.Left, col) || isNullTestOf(x.Right, col)
	case *query.UnaryExpr:
		return isNullTestOf(x.Expr, col)
	case *query.IsNullExpr:
		if x.Not {
			return false
		}
		switch c := x.Expr.(type) {
		case *query.Identifier:
			return strings.EqualFold(c.Name, col)
		case *query.QualifiedIdentifier:
			return strings.EqualFold(c.Column, col)
		}
	}
	return false
}

// groupCoverMaxRows caps the tables whose aggregate input is put in an
// index's order (ungroupedCoveringOrder, groupIndexRowOrder,
// groupedCoveringOrder): ordering reads and sorts every row instead of
// streaming groups, 7x slower on 200,000 rows.
const groupCoverMaxRows = 1 << 14

// orderedSpecs is groupBySpecsFor over order's expressions, each with its
// direction.
func orderedSpecs(table *TableDef, stmt *query.SelectStmt, order []*query.OrderByExpr, selectCols []selectColInfo) []groupBySpec {
	exprs := make([]query.Expression, len(order))
	for i, ob := range order {
		exprs[i] = ob.Expr
	}
	specs := groupBySpecsFor(table, stmt, exprs, selectCols)
	for i, ob := range order {
		specs[i].desc = ob.Desc
	}
	return specs
}

// partDesc reports a descending key part at position i.
func (idx *IndexDef) partDesc(i int) bool {
	return i < len(idx.ColumnOptions) && strings.Contains(strings.ToUpper(idx.ColumnOptions[i]), "DESC")
}

// groupReadIndex is the index MySQL reads stmt's groups through
// (groupIndexRead): of the indexes leading with the GROUP BY columns, the
// shortest key holding every column read, else the shortest; nil when
// groupIndexRead finds none.
func (c *Catalog) groupReadIndex(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) *IndexDef {
	if coveringOrderOff || table == nil || stmt == nil || len(stmt.GroupBy) == 0 || stmt.Rollup ||
		len(stmt.Joins) > 0 || stmt.AsOf != nil || table.Partition != nil || !updateSetSequential() {
		return nil
	}
	cols := c.groupIndexRead(table, stmt, specs, len(stmt.OrderBy) > 0)
	if cols == nil {
		return nil
	}
	read := joinReadColumns(stmt, refAlias(stmt.From), table.Columns)
	inPK := func(name string) bool {
		for _, k := range table.PrimaryKey {
			if strings.EqualFold(k, name) {
				return true
			}
		}
		return false
	}
	var indexes []*IndexDef
	for _, x := range c.indexes {
		if x != nil && strings.EqualFold(x.TableName, table.Name) && !x.Hidden && !x.Invisible && !x.prefixKeyed() && len(x.Columns) >= len(cols) {
			indexes = append(indexes, x)
		}
	}
	sortTableIndexes(table, indexes)
	var best *IndexDef
	bestLen, bestCovers := 0, false
	for _, x := range indexes {
		leads := true
		for i, name := range cols {
			if !strings.EqualFold(x.Columns[i], name) {
				leads = false
				break
			}
		}
		if !leads {
			continue
		}
		in := map[string]bool{}
		n := 0
		for _, name := range x.Columns {
			in[strings.ToLower(name)] = true
			j := table.GetColumnIndex(name)
			if j < 0 {
				return nil
			}
			b, ok := mysqlKeyPartLength(&table.Columns[j], table, inPK(name))
			if !ok {
				return nil
			}
			n += b
		}
		for _, name := range table.PrimaryKey {
			in[strings.ToLower(name)] = true
		}
		covers := read != nil
		for i, need := range read {
			if need && !in[strings.ToLower(table.Columns[i].Name)] {
				covers = false
				break
			}
		}
		if best == nil || (covers && !bestCovers) || (covers == bestCovers && n < bestLen) {
			best, bestLen, bestCovers = x, n, covers
		}
	}
	return best
}

// groupIndexRowOrder returns the order in which MySQL meets the rows of a
// GROUP BY it reads through an index (groupReadIndex), when that differs
// from the group key and primary key order and the result depends on it
// (orderSensitiveItems: GROUP_CONCAT without ORDER BY, floating sums, a
// column outside the GROUP BY): the index's columns, then the primary
// key's. GROUP BY c3 over KEY (c3, c1) gives each group's GROUP_CONCAT in
// c1 order.
func (c *Catalog) groupIndexRowOrder(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) []*query.OrderByExpr {
	idx := c.groupReadIndex(table, stmt, specs)
	if idx == nil || len(idx.Columns) == len(specs) || c.estimatedTableRows(table) > groupCoverMaxRows {
		return nil // the group key and the primary key: table order
	}
	grouped := map[string]bool{}
	for _, name := range idx.Columns[:len(specs)] {
		grouped[strings.ToLower(name)] = true
	}
	if !orderSensitiveItems(table, stmt, grouped) {
		return nil
	}
	order := make([]*query.OrderByExpr, 0, len(idx.Columns)+len(table.PrimaryKey))
	seen := map[string]bool{}
	for i, name := range append(append([]string(nil), idx.Columns...), table.PrimaryKey...) {
		if !seen[strings.ToLower(name)] {
			seen[strings.ToLower(name)] = true
			order = append(order, &query.OrderByExpr{Expr: &query.Identifier{Name: name}, Desc: i < len(idx.Columns) && idx.partDesc(i)})
		}
	}
	return order
}

// coveringScanIndex returns the secondary index MySQL scans instead of
// the table for a statement reading the columns read: of the indexes
// holding them (with the primary key), the shortest key, the first in key
// order of equal ones (InnoDB's find_shortest_key); nil when none does or
// the clustered primary key holds them as well and no index is narrower
// than the table. leaders counts the keys each column leads.
func (c *Catalog) coveringScanIndex(table *TableDef, read []bool) (*IndexDef, map[string]int, map[string]int) {
	inPK := func(name string) bool {
		for _, k := range table.PrimaryKey {
			if strings.EqualFold(k, name) {
				return true
			}
		}
		return false
	}
	var indexes []*IndexDef
	for _, idx := range c.indexes {
		if idx != nil && strings.EqualFold(idx.TableName, table.Name) && !idx.Hidden {
			indexes = append(indexes, idx)
		}
	}
	sortTableIndexes(table, indexes)
	// The keys MySQL could read: the primary key leads too.
	leaders := map[string]int{}
	covering := map[string]int{} // the keys among them that cover the statement
	if len(table.PrimaryKey) > 0 {
		leaders[strings.ToLower(table.PrimaryKey[0])]++
		covering[strings.ToLower(table.PrimaryKey[0])]++
	}
	var best *IndexDef
	bestLen := -1
	for _, idx := range indexes {
		if len(idx.Columns) == 0 || idx.Invisible {
			continue
		}
		leaders[strings.ToLower(idx.Columns[0])]++
		if idx.Spatial || idx.prefixKeyed() {
			continue
		}
		in := map[string]bool{}
		n := 0
		usable := true
		for _, name := range idx.Columns {
			in[strings.ToLower(name)] = true
			j := table.GetColumnIndex(name)
			if j < 0 {
				usable = false
				break
			}
			b, ok := mysqlKeyPartLength(&table.Columns[j], table, inPK(name))
			if !ok {
				usable = false
				break
			}
			n += b
		}
		if !usable {
			continue
		}
		for _, name := range table.PrimaryKey {
			in[strings.ToLower(name)] = true
		}
		covered := true
		for i, need := range read {
			if need && !in[strings.ToLower(table.Columns[i].Name)] {
				covered = false
				break
			}
		}
		if covered {
			covering[strings.ToLower(idx.Columns[0])]++
		}
		if covered && (best == nil || n < bestLen) {
			best, bestLen = idx, n
		}
	}
	if best == nil {
		return nil, nil, nil
	}
	if len(table.PrimaryKey) > 0 {
		pkCovers := true
		for i, need := range read {
			if need && !inPK(table.Columns[i].Name) {
				pkCovers = false
				break
			}
		}
		if pkCovers && len(best.Columns) >= len(table.Columns) {
			return nil, nil, nil // the clustered primary key: table order
		}
	}
	return best, leaders, covering
}

// groupingRemoved reports a GROUP BY MySQL drops: no aggregate or HAVING,
// and the GROUP BY columns hold every column of the primary key or of a
// unique index over NOT NULL columns, so each row is its own group
// (list_contains_unique_index); the rows then come as a plain scan's.
func (c *Catalog) groupingRemoved(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) bool {
	if stmt.Having != nil {
		return false
	}
	for _, e := range stmt.Columns {
		if exprHasAggregate(e) {
			return false
		}
	}
	grouped := map[string]bool{}
	for _, spec := range specs {
		if spec.index < 0 || spec.index >= len(table.Columns) {
			return false
		}
		grouped[strings.ToLower(table.Columns[spec.index].Name)] = true
	}
	holds := func(cols []string) bool {
		if len(cols) == 0 {
			return false
		}
		for _, name := range cols {
			if !grouped[strings.ToLower(name)] {
				return false
			}
		}
		return true
	}
	if holds(table.PrimaryKey) {
		return true
	}
	for _, idx := range c.indexes {
		if idx == nil || !idx.Unique || idx.prefixKeyed() || !strings.EqualFold(idx.TableName, table.Name) || !holds(idx.Columns) {
			continue
		}
		notNull := true
		for _, name := range idx.Columns {
			if j := table.GetColumnIndex(name); j < 0 || !table.Columns[j].NotNull {
				notNull = false
				break
			}
		}
		if notNull {
			return true
		}
	}
	return false
}

// coveringOrderTies returns stmt's ORDER BY extended by the order of the
// covering index MySQL reads in its order instead of sorting: an index
// holding every column read whose leading columns are the ORDER BY's
// (plain columns, directions all as the index's or all reversed, read
// backward); its other columns and the primary key's then order the ties,
// as SELECT c4, id FROM t ORDER BY c4 over KEY (c4, c3) lists equal c4
// rows by c3. nil when no such index serves (MySQL sorts, or reads the
// table) or the shape is not one coveringReadOrder follows.
func (c *Catalog) coveringOrderTies(table *TableDef, stmt *query.SelectStmt, hasWindowFuncs bool) []*query.OrderByExpr {
	if len(stmt.OrderBy) == 0 || table == nil || len(table.PrimaryKey) == 0 {
		return nil
	}
	if len(stmt.OrderBy) == 1 && stmt.Limit != nil {
		return nil // the ordered index walk's shape (orderedLimitShape): kept fast
	}
	cp := *stmt
	cp.OrderBy = nil
	if !c.coveringShape(table, &cp, hasWindowFuncs, false) || stmt.AsOf != nil {
		return nil
	}
	// A select alias names its column when it is a plain one, else no
	// column ("").
	aliases := map[string]string{}
	for _, e := range stmt.Columns {
		if ae, ok := e.(*query.AliasExpr); ok {
			col := ""
			switch x := ae.Expr.(type) {
			case *query.Identifier:
				col = x.Name
			case *query.QualifiedIdentifier:
				col = x.Column
			}
			if prev, dup := aliases[strings.ToLower(ae.Alias)]; dup && !strings.EqualFold(prev, col) {
				col = ""
			}
			aliases[strings.ToLower(ae.Alias)] = col
		}
	}
	names := make([]string, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		var name string
		switch x := ob.Expr.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			name = x.Column
		default:
			return nil
		}
		if col, ok := aliases[strings.ToLower(name)]; ok {
			if _, plain := ob.Expr.(*query.Identifier); !plain || col == "" {
				return nil
			}
			name = col
		}
		if table.GetColumnIndex(name) < 0 || ob.NullsSpecified {
			return nil
		}
		names[i] = name
	}
	if strings.EqualFold(names[0], table.PrimaryKey[0]) {
		return nil // the clustered primary key's order
	}
	read := joinReadColumns(stmt, refAlias(stmt.From), table.Columns)
	if read == nil {
		return nil
	}
	inPK := func(name string) bool {
		for _, k := range table.PrimaryKey {
			if strings.EqualFold(k, name) {
				return true
			}
		}
		return false
	}
	var indexes []*IndexDef
	for _, idx := range c.indexes {
		if idx != nil && strings.EqualFold(idx.TableName, table.Name) && !idx.Hidden && !idx.Invisible && !idx.Spatial && !idx.prefixKeyed() {
			indexes = append(indexes, idx)
		}
	}
	sortTableIndexes(table, indexes)
	var best *IndexDef
	bestLen, bestBackward := 0, false
	for _, idx := range indexes {
		if len(idx.Columns) < len(names) {
			continue
		}
		backward, ok := false, true
		for i, name := range names {
			if !strings.EqualFold(idx.Columns[i], name) {
				ok = false
				break
			}
			rev := stmt.OrderBy[i].Desc != idx.partDesc(i)
			if i == 0 {
				backward = rev
			} else if rev != backward {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		in := map[string]bool{}
		n := 0
		for _, name := range idx.Columns {
			in[strings.ToLower(name)] = true
			j := table.GetColumnIndex(name)
			if j < 0 {
				ok = false
				break
			}
			b, known := mysqlKeyPartLength(&table.Columns[j], table, inPK(name))
			if !known {
				ok = false
				break
			}
			n += b
		}
		if !ok {
			continue
		}
		for _, name := range table.PrimaryKey {
			in[strings.ToLower(name)] = true
		}
		for i, need := range read {
			if need && !in[strings.ToLower(table.Columns[i].Name)] {
				ok = false
				break
			}
		}
		if ok && (best == nil || n < bestLen) {
			best, bestLen, bestBackward = idx, n, backward
		}
	}
	if best == nil {
		return nil
	}
	if stmt.Where != nil {
		// A WHERE on another key's first column reads that key's range.
		where := joinReadColumns(&query.SelectStmt{From: stmt.From, Where: stmt.Where}, refAlias(stmt.From), table.Columns)
		if where == nil {
			return nil
		}
		for i, need := range where {
			if !need {
				continue
			}
			name := table.Columns[i].Name
			if strings.EqualFold(name, best.Columns[0]) {
				if isNullTestOf(stmt.Where, strings.ToLower(name)) {
					return nil
				}
				continue
			}
			if strings.EqualFold(name, table.PrimaryKey[0]) {
				return nil
			}
			for _, idx := range indexes {
				if idx != best && len(idx.Columns) > 0 && strings.EqualFold(idx.Columns[0], name) {
					return nil
				}
			}
		}
	}
	order := append([]*query.OrderByExpr(nil), stmt.OrderBy...)
	seen := map[string]bool{}
	for _, name := range names {
		seen[strings.ToLower(name)] = true
	}
	add := func(name string, desc bool) {
		if !seen[strings.ToLower(name)] {
			seen[strings.ToLower(name)] = true
			order = append(order, &query.OrderByExpr{Expr: &query.Identifier{Name: name}, Desc: desc != bestBackward})
		}
	}
	for i := len(names); i < len(best.Columns); i++ {
		add(best.Columns[i], best.partDesc(i))
	}
	if len(order) == len(stmt.OrderBy) && !bestBackward {
		return nil // ties by primary key: the scan's order already
	}
	for _, name := range table.PrimaryKey {
		add(name, false)
	}
	return order
}

// coveringShape reports a statement whose table reads coveringReadOrder
// follows: one base table without joins, HAVING, windows, partitions, RLS
// or functional key parts, in a MySQL session; GROUP BY only when grouped.
func (c *Catalog) coveringShape(table *TableDef, stmt *query.SelectStmt, hasWindowFuncs, grouped bool) bool {
	if coveringOrderOff || table == nil || stmt == nil || stmt.From == nil || len(stmt.OrderBy) > 0 ||
		len(stmt.Joins) > 0 || (len(stmt.GroupBy) > 0 && !grouped) || stmt.Having != nil ||
		hasWindowFuncs || table.Partition != nil || table.Type == "foreign" || table.Temporary ||
		stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil ||
		(c.enableRLS && c.rlsManager != nil) || !updateSetSequential() {
		return false
	}
	if _, ok := c.tableTrees[strings.ToLower(table.Name)]; !ok {
		if _, ok := c.tableTrees[table.Name]; !ok {
			return false // a view, CTE or derived result set
		}
	}
	for _, col := range table.Columns {
		if col.Hidden {
			return false // a functional key part
		}
	}
	return true
}

// selectAliasNamed reports a select item of stmt aliased name that is not
// the column of that name itself.
func selectAliasNamed(stmt *query.SelectStmt, name string) bool {
	for _, e := range stmt.Columns {
		ae, ok := e.(*query.AliasExpr)
		if !ok || !strings.EqualFold(ae.Alias, name) {
			continue
		}
		switch x := ae.Expr.(type) {
		case *query.Identifier:
			if strings.EqualFold(x.Name, name) {
				continue
			}
		case *query.QualifiedIdentifier:
			if strings.EqualFold(x.Column, name) {
				continue
			}
		}
		return true
	}
	return false
}
