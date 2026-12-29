package engine

import (
	"context"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL's traditional EXPLAIN: one row per table read, in the columns
// MySQL tools parse (phpMyAdmin, DBeaver, Laravel Debugbar, ...). The
// MySQL protocol's sessions get it (Session.SetMySQLExplain); the
// embedded API keeps the plan tree of formatQueryPlan. The access type,
// key and row estimate come from the read paths' own choices
// (Catalog.TableAccess, JoinAccess); key_len is MySQL's byte length of
// the key's first part, and filtered/Extra follow MySQL's simple cases.
var mysqlExplainColumns = []string{"id", "select_type", "table", "partitions", "type",
	"possible_keys", "key", "key_len", "ref", "rows", "filtered", "Extra"}

func (db *DB) mysqlExplain(ctx context.Context, stmt query.Statement) (*Rows, bool) {
	var rows [][]interface{}
	switch s := stmt.(type) {
	case *query.SelectStmt:
		rows = db.mysqlExplainSelect(ctx, s, 1, "SIMPLE")
	case *query.UpdateStmt:
		rows = [][]interface{}{db.mysqlExplainWrite(ctx, "UPDATE", s.Table, s.Alias, s.Where)}
	case *query.DeleteStmt:
		rows = [][]interface{}{db.mysqlExplainWrite(ctx, "DELETE", s.Table, s.Alias, s.Where)}
	case *query.InsertStmt:
		rows = [][]interface{}{{int64(1), "INSERT", s.Table, nil, "ALL", nil, nil, nil, nil, nil, nil, nil}}
	default:
		return nil, false
	}
	return &Rows{columns: mysqlExplainColumns, rows: rows}, true
}

// mysqlExplainSelect lists the tables of a SELECT: FROM, then its joins;
// subqueries of the select list and WHERE follow as SUBQUERY rows.
func (db *DB) mysqlExplainSelect(ctx context.Context, s *query.SelectStmt, id int64, selectType string) [][]interface{} {
	subqueries := explainSubqueries(s)
	if len(subqueries) > 0 && selectType == "SIMPLE" {
		selectType = "PRIMARY"
	}
	var out [][]interface{}
	if s.From == nil {
		out = append(out, []interface{}{id, selectType, nil, nil, nil, nil, nil, nil, nil, nil, nil, "No tables used"})
	} else {
		out = append(out, db.mysqlExplainTable(ctx, id, selectType, s, s.From, s.Where, s.OrderBy != nil || len(s.GroupBy) > 0))
		for _, j := range s.Joins {
			if j == nil || j.Table == nil {
				continue
			}
			out = append(out, db.mysqlExplainJoin(ctx, id, selectType, j))
		}
	}
	next := id + 1
	for _, sub := range subqueries {
		rows := db.mysqlExplainSelect(ctx, sub, next, "SUBQUERY")
		out = append(out, rows...)
		next += int64(len(rows))
	}
	return out
}

// explainSubqueries are the subqueries of a SELECT's columns and WHERE.
func explainSubqueries(s *query.SelectStmt) []*query.SelectStmt {
	var out []*query.SelectStmt
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		switch x := e.(type) {
		case *query.SubqueryExpr:
			if x.Query != nil {
				out = append(out, x.Query)
			}
		case *query.ExistsExpr:
			if x.Subquery != nil {
				out = append(out, x.Subquery)
			}
		case *query.InExpr:
			walk(x.Expr)
			if x.Subquery != nil {
				out = append(out, x.Subquery)
			}
		case *query.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *query.UnaryExpr:
			walk(x.Expr)
		case *query.AliasExpr:
			walk(x.Expr)
		}
	}
	for _, c := range s.Columns {
		walk(c)
	}
	walk(s.Where)
	return out
}

func explainTableName(ref *query.TableRef) string {
	if ref.Alias != "" {
		return ref.Alias
	}
	return ref.Name
}

func explainFiltered(f float64) interface{} {
	return strconv.FormatFloat(f, 'f', 2, 64)
}

// mysqlExplainTable is the row of the first table of a SELECT.
func (db *DB) mysqlExplainTable(ctx context.Context, id int64, selectType string, stmt *query.SelectStmt, ref *query.TableRef, where query.Expression, sorts bool) []interface{} {
	name := explainTableName(ref)
	if ref.Name == "" || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
		return []interface{}{id, selectType, name, nil, "ALL", nil, nil, nil, nil, nil, explainFiltered(100), nil}
	}
	if _, err := db.catalog.GetTable(ref.Name); err != nil {
		return []interface{}{id, selectType, name, nil, "ALL", nil, nil, nil, nil, nil, explainFiltered(100), nil}
	}
	acc := db.catalog.SelectAccess(stmt)
	return db.explainAccessRowWithInfo(id, selectType, ref.Name, name, where, sorts, acc)
}

// explainAccessRow describes reading table (named alias in the
// statement) filtered by where.
func (db *DB) explainAccessRow(ctx context.Context, id int64, selectType, table, alias string, where query.Expression, sorts bool) []interface{} {
	acc := db.catalog.TableAccessInfo(table, alias, where)
	return db.explainAccessRowWithInfo(id, selectType, table, alias, where, sorts, acc)
}

func (db *DB) explainAccessRowWithInfo(id int64, selectType, table, alias string, where query.Expression, sorts bool, acc catalog.SelectAccessInfo) []interface{} {
	index, indexed, rows := acc.Index, acc.Indexed, acc.Rows
	var partitionsVal interface{}
	if acc.Partitions != nil {
		partitionsVal = strings.Join(acc.Partitions, ",")
	}
	var extras []string
	if !indexed || index == "" {
		filtered := 100.0
		if where != nil {
			extras = append(extras, "Using where")
			filtered = 33.33
			if hasEqualityConjunct(where) {
				filtered = 10
			}
		}
		if sorts {
			extras = append(extras, "Using filesort")
		}
		typ := "ALL"
		if indexed {
			typ = "index_merge" // several lookups combined
		}
		return []interface{}{id, selectType, alias, partitionsVal, typ, nil, nil, nil, nil, rows, explainFiltered(filtered), explainExtra(extras)}
	}
	if rows < 1 {
		rows = 1 // MySQL estimates at least one row for a lookup
	}
	if acc.FullText {
		extras = append(extras, "Using where")
		if sorts {
			extras = append(extras, "Using filesort")
		}
		return []interface{}{id, selectType, alias, nil, "fulltext", index, index, int64(0), "const", rows, explainFiltered(100), explainExtra(extras)}
	}
	unique, col := db.explainIndexInfo(table, index)
	typ, ref := "range", interface{}(nil)
	if where == nil && acc.Covering {
		typ = "index"
	} else if eq := equalityOnColumn(where, col); eq {
		ref = "const"
		if unique && !acc.PrefixRecheck {
			typ, rows = "const", 1
		} else {
			typ = "ref"
		}
	}
	filtered := 100.0
	switch {
	case acc.Covering || acc.PrefixRecheck:
		if typ == "range" || acc.PrefixRecheck {
			extras = append(extras, "Using where")
		}
	case typ != "const":
		refCol := ""
		if typ == "ref" {
			refCol = col
		}
		icp, usingWhere, f := db.explainConditions(table, index, where, refCol, acc.TableRows)
		if icp {
			extras = append(extras, "Using index condition")
		}
		if usingWhere {
			extras = append(extras, "Using where")
		}
		filtered = f
	}
	if acc.Covering {
		extras = append(extras, "Using index")
	}
	if sorts && !acc.IndexOrdered {
		extras = append(extras, "Using filesort")
	}
	keyLen := db.explainKeyLen(table, col)
	shown := db.explainKeyName(table, index)
	return []interface{}{id, selectType, alias, partitionsVal, typ, shown, shown, keyLen, ref, rows, explainFiltered(filtered), explainExtra(extras)}
}

// explainKeyName is the name EXPLAIN shows for index (a catalog index
// name or PRIMARY): its in-table name, which differs from the catalog's
// when another table has a key of that name.
func (db *DB) explainKeyName(table, index string) string {
	if index == catalog.PrimaryKeyAccess {
		return index
	}
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if idx.Name == index {
			return idx.DisplayName()
		}
	}
	return index
}

func explainExtra(extras []string) interface{} {
	if len(extras) == 0 {
		return nil
	}
	return strings.Join(extras, "; ")
}

// mysqlExplainJoin is the row of a joined table: eq_ref/ref through the
// index an ON equality reads (JoinAccess), else a full read.
func (db *DB) mysqlExplainJoin(ctx context.Context, id int64, selectType string, j *query.JoinClause) []interface{} {
	name := explainTableName(j.Table)
	if j.Table.Name == "" || j.Table.Subquery != nil || j.Table.SubqueryStmt != nil {
		return []interface{}{id, selectType, name, nil, "ALL", nil, nil, nil, nil, nil, explainFiltered(100), nil}
	}
	t, err := db.catalog.GetTable(j.Table.Name)
	if err != nil {
		return []interface{}{id, selectType, name, nil, "ALL", nil, nil, nil, nil, nil, explainFiltered(100), nil}
	}
	acc := db.catalog.TableAccessInfo(t.Name, name, nil)
	size := acc.Rows
	var partitionsVal interface{}
	if acc.Partitions != nil {
		partitionsVal = strings.Join(acc.Partitions, ",")
	}
	index := db.catalog.JoinAccess(j)
	if index == "" {
		extra := interface{}(nil)
		if j.Condition != nil {
			extra = "Using where; Using join buffer (hash join)"
		}
		return []interface{}{id, selectType, name, partitionsVal, "ALL", nil, nil, nil, nil, size, explainFiltered(100), extra}
	}
	unique, col := db.explainIndexInfo(t.Name, index)
	typ, rows := "ref", int64(1)
	if unique {
		typ = "eq_ref"
	}
	ref := interface{}(nil)
	if other := joinEqualityOther(j.Condition, name, col); other != "" {
		ref = schemaName(ctx) + "." + other
	}
	shown := db.explainKeyName(t.Name, index)
	return []interface{}{id, selectType, name, partitionsVal, typ, shown, shown, db.explainKeyLen(t.Name, col), ref, rows, explainFiltered(100), nil}
}

// mysqlExplainWrite is the row of an UPDATE or DELETE: MySQL reads a
// single-table write through an index as a range.
func (db *DB) mysqlExplainWrite(ctx context.Context, kind, table, alias string, where query.Expression) []interface{} {
	name := table
	if alias != "" {
		name = alias
	}
	if _, err := db.catalog.GetTable(table); err != nil {
		return []interface{}{int64(1), kind, name, nil, "ALL", nil, nil, nil, nil, nil, explainFiltered(100), nil}
	}
	row := db.explainAccessRow(ctx, 1, kind, table, name, where, false)
	if row[4] == "const" || row[4] == "ref" {
		row[4] = "range"
	}
	if where != nil && row[11] == nil {
		row[11] = "Using where"
	}
	return row
}

// explainIndexInfo reports whether index (a catalog index name or
// PRIMARY) is unique and its first column.
func (db *DB) explainIndexInfo(table, index string) (bool, string) {
	if index == catalog.PrimaryKeyAccess {
		t, err := db.catalog.GetTable(table)
		if err != nil || len(t.PrimaryKey) == 0 {
			return true, ""
		}
		return len(t.PrimaryKey) == 1, t.PrimaryKey[0]
	}
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if idx.Name == index || idx.DisplayName() == index {
			col := ""
			if len(idx.Columns) > 0 {
				col = idx.Columns[0]
			}
			return idx.Unique && len(idx.Columns) == 1, col
		}
	}
	return false, ""
}

// explainKeyLen is MySQL's key_len of an index's first column: its
// stored byte length, plus 1 when nullable and 2 for a VARCHAR's length.
func (db *DB) explainKeyLen(table, column string) interface{} {
	if column == "" {
		return nil
	}
	t, err := db.catalog.GetTable(table)
	if err != nil {
		return nil
	}
	for _, c := range t.Columns {
		if !strings.EqualFold(c.Name, column) {
			continue
		}
		n, ok := mysqlKeyPartBytes(c.SQLType)
		if !ok {
			return nil
		}
		if !c.NotNull && !c.PrimaryKey && !containsFold(t.PrimaryKey, c.Name) {
			n++
		}
		return strconv.Itoa(n)
	}
	return nil
}

func containsFold(list []string, s string) bool {
	for _, x := range list {
		if strings.EqualFold(x, s) {
			return true
		}
	}
	return false
}

// mysqlKeyPartBytes is the bytes a key part of the declared type takes.
func mysqlKeyPartBytes(sqlType string) (int, bool) {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	n := func() int {
		open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')')
		if open < 0 || end <= open {
			return -1
		}
		v, err := strconv.Atoi(strings.TrimSpace(strings.SplitN(upper[open+1:end], ",", 2)[0]))
		if err != nil {
			return -1
		}
		return v
	}
	switch hintBase(upper) {
	case "TINYINT", "BOOL", "BOOLEAN":
		return 1, true
	case "SMALLINT":
		return 2, true
	case "MEDIUMINT", "DATE":
		return 3, true
	case "INT", "INTEGER", "TIMESTAMP", "FLOAT":
		return 4, true
	case "BIGINT", "DOUBLE", "REAL":
		return 8, true
	case "DATETIME":
		return 5, true
	case "VARCHAR":
		if l := n(); l >= 0 {
			return l*4 + 2, true
		}
	case "CHAR":
		if l := n(); l >= 0 {
			return l * 4, true
		}
	}
	return 0, false
}

// hasEqualityConjunct reports a top-level `x = y` conjunct.
func hasEqualityConjunct(e query.Expression) bool {
	switch x := e.(type) {
	case *query.BinaryExpr:
		if x.Operator == query.TokenAnd {
			return hasEqualityConjunct(x.Left) || hasEqualityConjunct(x.Right)
		}
		return x.Operator == query.TokenEq
	}
	return false
}

// equalityOnColumn reports a top-level `column = constant` conjunct.
func equalityOnColumn(e query.Expression, column string) bool {
	if column == "" {
		return false
	}
	b, ok := e.(*query.BinaryExpr)
	if !ok {
		return false
	}
	if b.Operator == query.TokenAnd {
		return equalityOnColumn(b.Left, column) || equalityOnColumn(b.Right, column)
	}
	if b.Operator != query.TokenEq {
		return false
	}
	isCol := func(x query.Expression) bool {
		switch c := x.(type) {
		case *query.Identifier:
			return strings.EqualFold(c.Name, column)
		case *query.QualifiedIdentifier:
			return strings.EqualFold(c.Column, column)
		}
		return false
	}
	isConst := func(x query.Expression) bool {
		switch x.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
			return true
		}
		return false
	}
	return (isCol(b.Left) && isConst(b.Right)) || (isCol(b.Right) && isConst(b.Left))
}

// joinEqualityOther is the other side ("table.column") of the ON
// equality comparing alias.column.
func joinEqualityOther(cond query.Expression, alias, column string) string {
	b, ok := cond.(*query.BinaryExpr)
	if !ok {
		return ""
	}
	if b.Operator == query.TokenAnd {
		if s := joinEqualityOther(b.Left, alias, column); s != "" {
			return s
		}
		return joinEqualityOther(b.Right, alias, column)
	}
	if b.Operator != query.TokenEq {
		return ""
	}
	l, lok := b.Left.(*query.QualifiedIdentifier)
	r, rok := b.Right.(*query.QualifiedIdentifier)
	if !lok || !rok {
		return ""
	}
	switch {
	case strings.EqualFold(l.Table, alias) && strings.EqualFold(l.Column, column):
		return r.Table + "." + r.Column
	case strings.EqualFold(r.Table, alias) && strings.EqualFold(r.Column, column):
		return l.Table + "." + l.Column
	}
	return ""
}
