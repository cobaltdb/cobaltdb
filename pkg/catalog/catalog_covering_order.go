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
	return c.coveringReadOrder(table, stmt, hasWindowFuncs)
}

// ungroupedCoveringOrder is coveringScanOrder for an aggregate without
// GROUP BY, whose rows MySQL meets in the covering index's order: the
// keys, all ascending, when the result depends on that order
// (orderSensitiveAggregates), else nil.
func (c *Catalog) ungroupedCoveringOrder(table *TableDef, stmt *query.SelectStmt) []*query.OrderByExpr {
	if stmt == nil || len(stmt.GroupBy) > 0 || stmt.AsOf != nil || !orderSensitiveAggregates(table, stmt) {
		return nil
	}
	order := c.coveringReadOrder(table, stmt, false)
	for _, ob := range order {
		if ob.Desc {
			return nil
		}
	}
	return order
}

// orderSensitiveAggregates reports select items of an ungrouped
// aggregate whose value depends on the order of the rows: GROUP_CONCAT
// without its own ORDER BY, JSON_ARRAYAGG/JSON_OBJECTAGG, the
// statistical aggregates and SUM/AVG of a floating column (their last
// digits), or a column outside an aggregate (its first row's value).
func orderSensitiveAggregates(table *TableDef, stmt *query.SelectStmt) bool {
	sensitive := false
	var walk func(e query.Expression, inAgg bool)
	walk = func(e query.Expression, inAgg bool) {
		if sensitive || e == nil {
			return
		}
		switch x := e.(type) {
		case *query.AliasExpr:
			walk(x.Expr, inAgg)
		case *query.Identifier, *query.QualifiedIdentifier:
			if !inAgg {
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
func (c *Catalog) coveringReadOrder(table *TableDef, stmt *query.SelectStmt, hasWindowFuncs bool) []*query.OrderByExpr {
	if coveringOrderOff || table == nil || stmt == nil || stmt.From == nil || len(stmt.OrderBy) > 0 ||
		len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil ||
		hasWindowFuncs || table.Partition != nil || table.Type == "foreign" || table.Temporary ||
		stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil ||
		(c.enableRLS && c.rlsManager != nil) || !updateSetSequential() {
		return nil
	}
	if _, ok := c.tableTrees[strings.ToLower(table.Name)]; !ok {
		if _, ok := c.tableTrees[table.Name]; !ok {
			return nil // a view, CTE or derived result set
		}
	}
	for _, col := range table.Columns {
		if col.Hidden {
			return nil // a functional key part
		}
	}
	alias := refAlias(stmt.From)
	read := joinReadColumns(stmt, alias, table.Columns)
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
		if idx != nil && strings.EqualFold(idx.TableName, table.Name) && !idx.Hidden {
			indexes = append(indexes, idx)
		}
	}
	sortTableIndexes(table, indexes)
	// The keys MySQL could read: the primary key leads too.
	leaders := map[string]int{}
	if len(table.PrimaryKey) > 0 {
		leaders[strings.ToLower(table.PrimaryKey[0])]++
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
		if covered && (best == nil || n < bestLen) {
			best, bestLen = idx, n
		}
	}
	if best == nil {
		return nil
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
			return nil // the clustered primary key: table order
		}
	}
	if stmt.Where != nil {
		where := joinReadColumns(&query.SelectStmt{From: stmt.From, Where: stmt.Where}, alias, table.Columns)
		if where == nil {
			return nil
		}
		lead := strings.ToLower(best.Columns[0])
		if isNullTestOf(stmt.Where, lead) {
			return nil // ref_or_null reads the value's entries before the NULLs
		}
		for i, need := range where {
			if !need {
				continue
			}
			name := strings.ToLower(table.Columns[i].Name)
			if n := leaders[name]; n > 1 || (n == 1 && name != lead) {
				return nil
			}
		}
	}
	order := make([]*query.OrderByExpr, 0, len(best.Columns)+len(table.PrimaryKey))
	seen := map[string]bool{}
	add := func(name string, desc bool) {
		if seen[strings.ToLower(name)] {
			return
		}
		seen[strings.ToLower(name)] = true
		order = append(order, &query.OrderByExpr{Expr: &query.Identifier{Name: name}, Desc: desc})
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
