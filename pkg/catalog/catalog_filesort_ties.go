package catalog

import (
	"math"
	"math/bits"
	"slices"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL 8.4 sorts a result it cannot read in index order with filesort
// (sql/filesort.cc, sql/filesort_utils.cc), and that sort is not stable:
// rows that tie on the ORDER BY come out in the order libstdc++'s
// std::sort leaves them, not in scan order. Filesort_buffer::sort_buffer
// sorts up to 100 rows, and any number of rows with variable-length keys
// (JSON, NO PAD strings: the 0900 collations, binary strings), with
// std::sort and other row sets with std::stable_sort; under a LIMIT it
// first moves the rows wanted to the front with std::nth_element when
// they are under half the rows, and with a LIMIT under a third of the
// optimizer's row estimate it keeps the rows in a Bounded_queue instead
// (check_if_pq_applicable), which hands its slots to sort_buffer.
//
// The single-table ORDER BY of a MySQL session follows it for the shape
// MySQL reads by a table scan and sorts in memory (mysqlFilesortPlan):
// `SELECT * FROM t ORDER BY name` over 40 rows returned tied rows in key
// order, where MySQL scrambles them. Other shapes keep the stable sort
// (ties in scan order), which is MySQL's answer for index reads.

// filesortTiesOff keeps the stable sort for every statement (tests).
var filesortTiesOff bool

// SetFilesortTies turns the filesort tie order on or off and returns a
// function restoring the previous setting (tests).
func SetFilesortTies(on bool) func() {
	old := filesortTiesOff
	filesortTiesOff = !on
	return func() { filesortTiesOff = old }
}

// filesortPlan is how MySQL's filesort orders a statement's rows.
type filesortPlan struct {
	estRows int64 // the optimizer's row estimate: the table's rows
	lob     bool  // a TEXT/BLOB key or column read: no bounded queue
	noSort  bool  // every sort key is a constant: MySQL drops the ORDER BY
	maxRows int   // LIMIT + OFFSET; -1 without LIMIT
	varlen  int8  // variable-length sort keys: 1 yes, 0 no, -1 unknown
	// keyInput: the sort reads its rows in its keys' order, from a
	// covering index leading with them (a forced sort, filesortTablePlanFor).
	keyInput bool
	// inputCols: the sort reads its rows in this index's order (its
	// columns then the primary key's), a covering index or one a WHERE
	// equality looks up (a forced sort, filesortTablePlanFor).
	inputCols []string
	// inputDesc marks inputCols read from a descending key part.
	inputDesc []bool
	// indexRead: the rows come from a secondary index's range, put in
	// its order before the sort (orderIndexCandidates).
	indexRead bool
}

// filesortSortBufferBytes is the share of MySQL's default sort_buffer_size
// (256 KiB) a plan's rows must fit in: past it filesort sorts chunks and
// merges them, which this does not follow.
const filesortSortBufferBytes = 192 << 10

// filesortMaxSortLength is MySQL's default max_sort_length: the bytes of
// a TEXT or BLOB value its sort key holds.
const filesortMaxSortLength = 1024

// mysqlFilesortPlan returns the filesort plan of a single-table SELECT
// MySQL reads by a table scan and sorts in memory, or nil: the WHERE and
// the first ORDER BY item name no column that leads a visible index or
// the primary key (MySQL could read them in index order), no index
// covers the statement (MySQL would scan it instead of the table), the
// table's rows are in primary key order here as in InnoDB (an INTEGER
// key, or none) and fit the sort buffer. A range of the primary key is
// read in its order too. Called under c.mu.
func (c *Catalog) mysqlFilesortPlan(table *TableDef, stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, hasWindowFuncs, useCovering, isMV bool) *filesortPlan {
	return c.mysqlFilesortPlanRead(table, stmt, args, selectCols, hasWindowFuncs, useCovering, isMV, false)
}

// mysqlFilesortPlanRead is mysqlFilesortPlan; rangeRead plans the sort of
// rows read through a secondary index's range that MySQL keeps whatever
// index gives the order (a DELETE/UPDATE row pick): no index stands for
// the sort and no covering index is scanned.
func (c *Catalog) mysqlFilesortPlanRead(table *TableDef, stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, hasWindowFuncs, useCovering, isMV, rangeRead bool) *filesortPlan {
	if filesortTiesOff || table == nil || stmt == nil || stmt.From == nil || len(stmt.OrderBy) == 0 ||
		len(stmt.Joins) > 0 || len(stmt.GroupBy) > 0 || stmt.Distinct || stmt.Having != nil ||
		(hasWindowFuncs && !windowsLeaveOrderBySort(stmt, selectCols)) || useCovering || isMV || (table.Partition != nil && (table.Type == "foreign" || stmt.Where != nil)) ||
		(c.enableRLS && c.rlsManager != nil) || !updateSetSequential() {
		// A partitioned table's scan reads its partitions one after the
		// other, as MySQL's does; lookups come in another order.
		return nil
	}
	for _, ci := range selectCols {
		if ci.isAggregate {
			return nil
		}
	}
	for _, e := range stmt.Columns {
		if exprHasAggregate(e) {
			return nil
		}
	}
	keyCols := make([]*ColumnDef, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		if keyCols[i] = filesortOrderColumn(ob.Expr, i, stmt, selectCols, table); keyCols[i] == nil {
			keyCols[i] = expressionSortColumn(ob.Expr, table)
		}
	}
	plan, pkWhere := c.filesortTablePlanFor(table, stmt, keyCols, false, rangeRead)
	if plan == nil || plan.inputCols != nil {
		return nil // a covering index scan: rows reach the sort in its order
	}
	plan.noSort = constantOrderBy(stmt)
	maxRows, ok := c.filesortMaxRows(stmt, args)
	if !ok {
		return nil
	}
	if hasWindowFuncs {
		// The windowed rows are sorted whole, then cut: no bounded queue.
		maxRows = -1
	}
	if plan.maxRows = maxRows; maxRows >= 0 {
		if pkWhere {
			// MySQL reads the primary key ranges the WHERE allows and
			// estimates their rows (exactly, in a small table).
			n, ok := c.pkRangeRows(table, stmt, args)
			if !ok {
				return nil
			}
			plan.estRows = n
		}
	}
	return plan
}

// mysqlIndexFilesortPlan is mysqlFilesortPlan for a statement whose rows
// MySQL reads through a secondary index's range (candidateIndexColumns):
// they reach its sort in the index's order, and the optimizer estimates
// the range's rows (n candidates, exact in a small table). nil when the
// statement's plan without the WHERE is none (an index gives the order,
// a covering index is scanned, the rows do not fit the sort buffer).
func (c *Catalog) mysqlIndexFilesortPlan(table *TableDef, stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, hasWindowFuncs bool, n int) *filesortPlan {
	if len(stmt.OrderBy) == 0 || stmt.Where == nil || n > maxOrderedCandidates || !indexOrderedCandidates.Load() {
		return nil
	}
	if cols, _ := c.candidateIndexColumns(table, stmt, args); cols == nil {
		return nil
	}
	cp := *stmt
	cp.Where = nil
	// A DELETE ... ORDER BY ... LIMIT reads the range and sorts it whole
	// even when another index gives the order (MySQL's
	// get_index_for_order keeps the range access; its filesort gets no
	// limit), and reads whole rows. (An UPDATE's filesort gets the
	// LIMIT, and its bounded queue breaks ties by row id: key order.)
	pick := deleteRowPickBound()
	if pick {
		cp.Columns = []query.Expression{&query.StarExpr{}}
	}
	plan := c.mysqlFilesortPlanRead(table, &cp, args, selectCols, hasWindowFuncs, false, false, pick)
	if plan == nil {
		return nil
	}
	if pick {
		plan.maxRows = -1
	}
	plan.estRows = int64(n)
	if plan.estRows == 0 {
		plan.estRows = 1
	}
	plan.indexRead = true
	return plan
}

// filesortTablePlan is the part of mysqlFilesortPlan and
// groupFilesortPlan that reads the table: the sort keys are keyCols (nil
// for an expression). pkWhere reports a WHERE bounding the primary key.
func (c *Catalog) filesortTablePlan(table *TableDef, stmt *query.SelectStmt, keyCols []*ColumnDef) (plan *filesortPlan, pkWhere bool) {
	return c.filesortTablePlanFor(table, stmt, keyCols, false, false)
}

// filesortTablePlanFor is filesortTablePlan; with forced (a grouping MySQL
// sorts whatever index could give the order: JSON_ARRAYAGG/JSON_OBJECTAGG)
// a key leading with the sort keys does not stand for the sort; with
// rangeRead (mysqlFilesortPlanRead) the rows come from an index range,
// so no key stands for the sort and no covering index is scanned.
func (c *Catalog) filesortTablePlanFor(table *TableDef, stmt *query.SelectStmt, keyCols []*ColumnDef, forced, rangeRead bool) (plan *filesortPlan, pkWhere bool) {
	if len(table.PrimaryKey) > 1 {
		return nil, false
	}
	if len(table.PrimaryKey) == 1 {
		col := table.GetColumnIndex(table.PrimaryKey[0])
		if col < 0 || table.Columns[col].Type != "INTEGER" {
			return nil, false
		}
	}
	// The column lists of the keys MySQL could read the table through.
	var keys [][]string
	if len(table.PrimaryKey) == 1 {
		keys = append(keys, table.PrimaryKey)
	}
	for _, idx := range c.indexes {
		if idx == nil || idx.Invisible || !strings.EqualFold(idx.TableName, table.Name) {
			continue
		}
		if idx.Hidden && !strings.HasSuffix(idx.Name, "__pk_ci") {
			continue
		}
		keys = append(keys, idx.Columns)
	}
	for _, col := range table.Columns {
		if col.Hidden {
			return nil, false // a functional key part: MySQL may read its index
		}
	}
	leads := func(name string) bool {
		for _, k := range keys {
			if len(k) > 0 && strings.EqualFold(k[0], name) {
				return true
			}
		}
		return false
	}
	alias := refAlias(stmt.From)
	// A key whose leading columns are the sort keys (a secondary index
	// followed by the primary key) gives MySQL the order without a sort,
	// unless the WHERE reads a primary key range: MySQL then reads the
	// range and sorts, except that a key holding every column read is
	// scanned instead of the two ranges of id <> v.
	pkRangeRead := false
	var readCols []bool
	if stmt.Where != nil && stmt.Limit == nil && len(table.PrimaryKey) == 1 {
		// (With a LIMIT MySQL reads the ordered index.)
		if where := joinReadColumns(&query.SelectStmt{From: stmt.From, Where: stmt.Where}, alias, table.Columns); where != nil {
			pkRangeRead = true
			for i, need := range where {
				if need && !strings.EqualFold(table.Columns[i].Name, table.PrimaryKey[0]) {
					pkRangeRead = false // another column: other plans
					break
				}
			}
			if pkRangeRead {
				readCols = joinReadColumns(stmt, alias, table.Columns)
				pkRangeRead = readCols != nil && pkRangeConjunct(stmt.Where, table.PrimaryKey[0])
			}
		}
	}
	covers := func(k []string) bool {
		in := map[string]bool{}
		for _, name := range k {
			in[strings.ToLower(name)] = true
		}
		for i, need := range readCols {
			if need && !in[strings.ToLower(table.Columns[i].Name)] {
				return false
			}
		}
		for _, col := range keyCols {
			if col != nil && !in[strings.ToLower(col.Name)] {
				return false
			}
		}
		return true
	}
	for ki, k := range keys {
		if ki > 0 || len(table.PrimaryKey) == 0 {
			k = append(append([]string(nil), k...), table.PrimaryKey...)
		}
		served := len(keyCols) > 0 && len(keyCols) <= len(k)
		for i, col := range keyCols {
			if !served || col == nil || !strings.EqualFold(k[i], col.Name) {
				served = false
				break
			}
		}
		if served && !forced && !rangeRead && !(pkRangeRead && ki > 0 && !(covers(k) && notEqualRead(stmt.Where))) {
			return nil, false
		}
	}
	// withPK is a secondary index's order: its columns, then the
	// primary key's.
	withPK := func(k []string) []string {
		return append(append([]string(nil), k...), table.PrimaryKey...)
	}
	var inputCols []string
	var inputDesc []bool
	if stmt.Where != nil && !whereReadsNoKeyRange(stmt, alias, table, keys) {
		// (A WHERE giving no key range is a table scan, as none.)
		where := joinReadColumns(&query.SelectStmt{From: stmt.From, Where: stmt.Where}, alias, table.Columns)
		if where == nil {
			return nil, false
		}
		for i, need := range where {
			// A primary key condition reads a range of it, in key
			// order as a table scan does.
			if !need || !leads(table.Columns[i].Name) {
				continue
			}
			if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], table.Columns[i].Name) {
				pkWhere = true
				continue
			}
			// A forced sort over an equality on the first column of one
			// secondary index reads that index's entries for the value
			// (ref access), in its order.
			if k := c.refAccessIndex(table, stmt.Where, table.Columns[i].Name); forced && inputCols == nil && k != nil {
				if len(k) > 0 {
					inputCols = withPK(k)
				}
				continue
			}
			return nil, false
		}
	}
	read := joinReadColumns(stmt, alias, table.Columns)
	if read == nil {
		read = make([]bool, len(table.Columns))
		for i := range read {
			read[i] = true
		}
	}
	// The sort reads its keys: a WITH ROLLUP level sorts by the whole
	// GROUP BY list, whose rolled-up columns it does not otherwise read.
	for _, col := range keyCols {
		if col != nil {
			if j := table.GetColumnIndex(col.Name); j >= 0 {
				read[j] = true
			}
		}
	}
	// A secondary index holding every column read (with the primary
	// key) is what MySQL scans instead of the table; a forced sort then
	// reads it in its order, known when it leads with the sort keys.
	keyInput := false
	for ki, k := range keys {
		if rangeRead {
			break // the rows come from the range, not a scan of a key
		}
		in := map[string]bool{}
		for _, name := range k {
			in[strings.ToLower(name)] = true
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
		if covered && forced && !(ki == 0 && len(table.PrimaryKey) == 1) && keyLeads(k, keyCols) && inputCols == nil {
			keyInput = true
			break
		}
		if covered && forced && !(ki == 0 && len(table.PrimaryKey) == 1) && inputCols == nil {
			inputCols = withPK(k) // scanned in its order, then sorted
			break
		}
		if covered && !forced && inputCols == nil && !pkWhere {
			// MySQL scans the shortest covering index (or the table) and
			// sorts what it read.
			best, _, _ := c.coveringScanIndex(table, read)
			if best == nil {
				break // the table, in primary key order
			}
			inputCols = withPK(best.Columns)
			inputDesc = make([]bool, len(inputCols))
			for i := range best.Columns {
				inputDesc[i] = best.partDesc(i)
			}
			break
		}
		if covered && pkRangeRead && !forced && !notEqualRead(stmt.Where) {
			continue // the primary key range is read, then sorted
		}
		if covered && !(forced && inputCols != nil) {
			return nil, false
		}
	}
	// The record filesort keeps per row: the sort key and the columns
	// read (addon fields).
	rec := 8
	lob := false // a TEXT/BLOB column in the sort record
	for i, need := range read {
		if !need {
			continue
		}
		n, ok := filesortColumnBytes(&table.Columns[i])
		if !ok {
			return nil, false
		}
		rec += n
		lob = lob || filesortLOB(&table.Columns[i])
	}
	plan = &filesortPlan{estRows: c.estimatedTableRows(table), maxRows: -1, keyInput: keyInput, inputCols: inputCols, inputDesc: inputDesc, lob: lob}
	for _, col := range keyCols {
		if col == nil {
			rec += 64
			if plan.varlen != 1 {
				plan.varlen = -1 // one variable-length key decides alone
			}
			continue
		}
		n, _ := filesortColumnBytes(col)
		rec += 2*n + 8
		plan.lob = plan.lob || filesortLOB(col)
		if v := filesortVarlen(col); v != 0 && plan.varlen != 1 {
			plan.varlen = v
		}
	}
	if plan.estRows == 0 {
		plan.estRows = 1 // InnoDB reports an empty table as one row
	}
	if int64(rec)*plan.estRows > filesortSortBufferBytes {
		return nil, false
	}
	return plan, pkWhere
}

// refAccessIndex returns the columns of the one secondary index of table
// that col leads when where has a top-level equality of col and a
// constant, which MySQL reads through it (ref access); an empty list for
// a range comparison (<, >, <=, >=) instead, which MySQL read by a table
// scan in the ranges measured (a third to half of the rows); nil
// otherwise.
func (c *Catalog) refAccessIndex(table *TableDef, where query.Expression, col string) []string {
	equal, ranged := false, false
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		b, ok := e.(*query.BinaryExpr)
		if !ok {
			return
		}
		if b.Operator == query.TokenAnd {
			walk(b.Left)
			walk(b.Right)
			return
		}
		eq := b.Operator == query.TokenEq
		switch b.Operator {
		case query.TokenEq, query.TokenLt, query.TokenGt, query.TokenLte, query.TokenGte:
		default:
			return
		}
		for _, pair := range [][2]query.Expression{{b.Left, b.Right}, {b.Right, b.Left}} {
			if name := filesortColumnName(pair[0]); strings.EqualFold(name, col) {
				switch pair[1].(type) {
				case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
					if eq {
						equal = true
					} else {
						ranged = true
					}
				}
			}
		}
	}
	walk(where)
	if !equal {
		if ranged {
			return []string{} // a wide range: read by a table scan
		}
		return nil
	}
	var found []string
	for _, idx := range c.indexes {
		if idx == nil || idx.Invisible || idx.Hidden || !strings.EqualFold(idx.TableName, table.Name) || len(idx.Columns) == 0 {
			continue
		}
		if strings.EqualFold(idx.Columns[0], col) {
			if found != nil {
				return nil // several indexes: MySQL's costs choose
			}
			found = idx.Columns
		}
	}
	return found
}

// constantOrderBy reports an ORDER BY whose every item is a constant (a
// literal, or the position or alias of a literal select item), which
// MySQL removes: SELECT ” AS c, t ... ORDER BY 1 LIMIT 1 returns the
// first row read.
func constantOrderBy(stmt *query.SelectStmt) bool {
	for _, item := range stmt.Columns {
		if _, star := item.(*query.StarExpr); star {
			return false // positions count the star's columns
		}
	}
	for _, ob := range stmt.OrderBy {
		e := ob.Expr
		switch x := e.(type) {
		case *query.NumberLiteral:
			n, ok := toInt(x.Value)
			if !ok || n < 1 || n > len(stmt.Columns) {
				return false
			}
			e = unaliased(stmt.Columns[n-1])
		case *query.Identifier:
			found := false
			for _, item := range stmt.Columns {
				if a, ok := item.(*query.AliasExpr); ok && strings.EqualFold(a.Alias, x.Name) {
					e, found = a.Expr, true
					break
				}
			}
			if !found {
				return false
			}
		}
		if !constantExpr(e) {
			return false
		}
	}
	return len(stmt.OrderBy) > 0
}

// keyLeads reports whether key's columns start with cols.
func keyLeads(key []string, cols []*ColumnDef) bool {
	if len(cols) == 0 || len(cols) > len(key) {
		return false
	}
	for i, col := range cols {
		if col == nil || !strings.EqualFold(key[i], col.Name) {
			return false
		}
	}
	return true
}

// filesortOrderColumn is the table column ORDER BY item i reads (by
// name, select alias or position), nil for an expression.
func filesortOrderColumn(e query.Expression, i int, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef) *ColumnDef {
	col := func(name string) *ColumnDef {
		if j := table.GetColumnIndex(name); j >= 0 {
			return &table.Columns[j]
		}
		return nil
	}
	fromItem := func(item query.Expression) *ColumnDef {
		switch x := unaliased(item).(type) {
		case *query.Identifier:
			return col(x.Name)
		case *query.QualifiedIdentifier:
			return col(x.Column)
		}
		return nil
	}
	switch x := e.(type) {
	case *query.Identifier:
		for _, item := range stmt.Columns {
			if a, ok := item.(*query.AliasExpr); ok && strings.EqualFold(a.Alias, x.Name) {
				return fromItem(a.Expr)
			}
		}
		return col(x.Name)
	case *query.QualifiedIdentifier:
		return col(x.Column)
	case *query.NumberLiteral:
		if n, ok := toInt(x.Value); ok && n >= 1 && n <= len(stmt.Columns) {
			return fromItem(stmt.Columns[n-1])
		}
	}
	return nil
}

// filesortColumnBytes is the most bytes a column's value takes in a sort
// record, false for JSON and spatial columns (MySQL's packed records for
// them are not followed). A TEXT or BLOB value counts as max_sort_length
// (1024) bytes: MySQL sorts it like a VARCHAR (ORDER BY t LIMIT 3 leaves
// ties as the bounded queue does, and a full sort of more than 16 rows
// as std::sort does), with packed records.
func filesortColumnBytes(col *ColumnDef) (int, bool) {
	switch col.Type {
	case "JSON", "VECTOR":
		return 0, false
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		if col.Type == "TEXT" || col.Type == "BLOB" {
			return 0, false
		}
		return 9, true
	}
	switch d.dataType {
	case "text", "mediumtext", "longtext", "blob", "mediumblob", "longblob":
		return filesortMaxSortLength + 2, true
	case "tinytext", "tinyblob", "json", "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geometrycollection":
		return 0, false
	case "char", "varchar", "binary", "varbinary":
		n, ok := toInt(d.charLen)
		if !ok {
			return 0, false
		}
		return 4*n + 2, true
	case "enum", "set":
		return 8, true
	case "decimal":
		return 32, true
	}
	return 9, true
}

// filesortLOB reports a TEXT or BLOB column: MySQL takes no bounded
// queue for a sort record holding one (ORDER BY c LIMIT 2 reading t
// sorts every row, then keeps two).
func filesortLOB(col *ColumnDef) bool {
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return false
	}
	switch d.dataType {
	case "text", "mediumtext", "longtext", "blob", "mediumblob", "longblob":
		return true
	}
	return false
}

// filesortVarlen reports a column MySQL sorts by a variable-length key:
// JSON, or a string under a NO PAD collation (0900 collations, binary
// strings); -1 when its collation is unknown.
func filesortVarlen(col *ColumnDef) int8 {
	if col.Type == "JSON" {
		return 1
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		if col.Type == "TEXT" {
			return -1
		}
		return 0
	}
	switch d.dataType {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext":
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return 1
	default:
		return 0 // numbers, dates, ENUM and SET (sorted as integers)
	}
	coll := strings.ToLower(col.Collation)
	switch {
	case coll == "":
		return -1
	case strings.Contains(coll, "_0900_"):
		return 1
	}
	return 0
}

// order returns the order MySQL's filesort gives n rows read in scan
// order, as indexes into them, cut to the plan's LIMIT + OFFSET; ok is
// false when the plan cannot tell (the caller keeps its stable sort).
func (p *filesortPlan) order(n int, less func(a, b int) bool) ([]int, bool) {
	if p.noSort {
		// No sort: the rows in scan order, up to the LIMIT.
		if p.maxRows >= 0 && p.maxRows < n {
			n = p.maxRows
		}
		idx := make([]int, n)
		for i := range idx {
			idx[i] = i
		}
		return idx, true
	}
	if p.maxRows > 0 && float64(p.maxRows) < float64(p.estRows)/3.0 && !p.lob {
		return p.sortBuffer(boundedQueueSlots(n, p.maxRows+1, less), p.maxRows, less)
	}
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	return p.sortBuffer(idx, p.maxRows, less)
}

// sortBuffer is Filesort_buffer::sort_buffer over a (row indexes),
// maxOut < 0 without a LIMIT.
func (p *filesortPlan) sortBuffer(a []int, maxOut int, less func(a, b int) bool) ([]int, bool) {
	if maxOut == 0 {
		return nil, true
	}
	num := len(a)
	useStd := p.varlen == 1 || num <= 100
	if !useStd && p.varlen < 0 {
		return nil, false
	}
	if num > 1 {
		if maxOut > 0 && maxOut < num/2 {
			stdNthElement(a, maxOut-1, less)
			a = a[:maxOut]
		}
		if useStd {
			stdSort(a, less)
		} else {
			slices.SortStableFunc(a, func(x, y int) int {
				switch {
				case less(x, y):
					return -1
				case less(y, x):
					return 1
				}
				return 0
			})
		}
	}
	if maxOut > 0 && len(a) > maxOut {
		a = a[:maxOut]
	}
	return a, true
}

// boundedQueueSlots runs MySQL's Bounded_queue (sql/bounded_queue.h over
// include/priority_queue.h) of capacity cap over rows 0..n-1 and returns
// its slots: a full queue overwrites the slot of its top (largest) row
// with each new row and sifts it down.
func boundedQueueSlots(n, capacity int, less func(a, b int) bool) []int {
	slots := make([]int, 0, capacity)
	heap := make([]int, 0, capacity) // slot numbers
	gt := func(i, j int) bool { return less(slots[heap[i]], slots[heap[j]]) }
	heapify := func(i int) {
		largest := i
		for {
			i = largest
			l, r := 2*i+1, 2*i+2
			if l < len(heap) && gt(i, l) {
				largest = l
			}
			if r < len(heap) && gt(largest, r) {
				largest = r
			}
			if largest == i {
				return
			}
			heap[i], heap[largest] = heap[largest], heap[i]
		}
	}
	for row := 0; row < n; row++ {
		if len(heap) == capacity {
			slots[heap[0]] = row
			heapify(0)
			continue
		}
		slots = append(slots, row)
		heap = append(heap, len(slots)-1)
		for i := len(heap) - 1; i > 0 && !gt(i, (i-1)/2); i = (i - 1) / 2 {
			heap[i], heap[(i-1)/2] = heap[(i-1)/2], heap[i]
		}
	}
	return slots
}

// stdSort is libstdc++'s std::sort (introsort, insertion sort under 17
// elements), whose order of equal elements MySQL's results show.
func stdSort(a []int, less func(a, b int) bool) {
	n := len(a)
	if n < 2 {
		return
	}
	introsortLoop(a, 0, n, 2*(bits.Len(uint(n))-1), less)
	if n > 16 {
		insertionSort(a, 0, 16, less)
		for i := 16; i < n; i++ {
			unguardedLinearInsert(a, i, less)
		}
	} else {
		insertionSort(a, 0, n, less)
	}
}

func introsortLoop(a []int, first, last, depth int, less func(a, b int) bool) {
	for last-first > 16 {
		if depth == 0 {
			heapSelect(a, first, last, last, less)
			for end := last; end-first > 1; {
				end--
				popHeap(a, first, end, end, less)
			}
			return
		}
		depth--
		cut := unguardedPartitionPivot(a, first, last, less)
		introsortLoop(a, cut, last, depth, less)
		last = cut
	}
}

// stdNthElement is libstdc++'s std::nth_element (introselect).
func stdNthElement(a []int, nth int, less func(a, b int) bool) {
	first, last := 0, len(a)
	if first == last || nth == last {
		return
	}
	depth := 2 * (bits.Len(uint(last-first)) - 1)
	for last-first > 3 {
		if depth == 0 {
			heapSelect(a, first, nth+1, last, less)
			a[first], a[nth] = a[nth], a[first]
			return
		}
		depth--
		cut := unguardedPartitionPivot(a, first, last, less)
		if cut <= nth {
			first = cut
		} else {
			last = cut
		}
	}
	insertionSort(a, first, last, less)
}

func unguardedPartitionPivot(a []int, first, last int, less func(a, b int) bool) int {
	mid := first + (last-first)/2
	moveMedianToFirst(a, first, first+1, mid, last-1, less)
	// unguarded partition of [first+1, last) around a[first]
	lo, hi := first+1, last
	for {
		for less(a[lo], a[first]) {
			lo++
		}
		hi--
		for less(a[first], a[hi]) {
			hi--
		}
		if lo >= hi {
			return lo
		}
		a[lo], a[hi] = a[hi], a[lo]
		lo++
	}
}

func moveMedianToFirst(a []int, result, x, y, z int, less func(a, b int) bool) {
	swap := func(i int) { a[result], a[i] = a[i], a[result] }
	switch {
	case less(a[x], a[y]):
		switch {
		case less(a[y], a[z]):
			swap(y)
		case less(a[x], a[z]):
			swap(z)
		default:
			swap(x)
		}
	case less(a[x], a[z]):
		swap(x)
	case less(a[y], a[z]):
		swap(z)
	default:
		swap(y)
	}
}

func insertionSort(a []int, first, last int, less func(a, b int) bool) {
	for i := first + 1; i < last; i++ {
		if less(a[i], a[first]) {
			v := a[i]
			copy(a[first+1:i+1], a[first:i])
			a[first] = v
		} else {
			unguardedLinearInsert(a, i, less)
		}
	}
}

func unguardedLinearInsert(a []int, i int, less func(a, b int) bool) {
	v := a[i]
	for less(v, a[i-1]) {
		a[i] = a[i-1]
		i--
	}
	a[i] = v
}

// heapSelect is libstdc++'s __heap_select: a max-heap of [first, middle)
// keeping the smallest of [first, last).
func heapSelect(a []int, first, middle, last int, less func(a, b int) bool) {
	if length := middle - first; length >= 2 {
		for parent := (length - 2) / 2; ; parent-- {
			adjustHeap(a, first, parent, length, a[first+parent], less)
			if parent == 0 {
				break
			}
		}
	}
	for i := middle; i < last; i++ {
		if less(a[i], a[first]) {
			popHeap(a, first, middle, i, less)
		}
	}
}

func popHeap(a []int, first, last, result int, less func(a, b int) bool) {
	v := a[result]
	a[result] = a[first]
	adjustHeap(a, first, 0, last-first, v, less)
}

func adjustHeap(a []int, first, hole, length, v int, less func(a, b int) bool) {
	top := hole
	child := hole
	for child < (length-1)/2 {
		child = 2 * (child + 1)
		if less(a[first+child], a[first+child-1]) {
			child--
		}
		a[first+hole] = a[first+child]
		hole = child
	}
	if length&1 == 0 && child == (length-2)/2 {
		child = 2 * (child + 1)
		a[first+hole] = a[first+child-1]
		hole = child - 1
	}
	for parent := (hole - 1) / 2; hole > top && less(a[first+parent], v); parent = (hole - 1) / 2 {
		a[first+hole] = a[first+parent]
		hole = parent
	}
	a[first+hole] = v
}

// filesortRows is rows (in scan order) sorted by orderBy in the order
// plan gives them, false without a plan or when it cannot tell.
func (c *Catalog) filesortRows(rows [][]interface{}, selectCols []selectColInfo, orderBy []*query.OrderByExpr, plan *filesortPlan) ([][]interface{}, bool) {
	if plan == nil || len(orderBy) == 0 {
		return nil, false
	}
	order := newRowOrder(selectCols, orderBy)
	n := len(orderBy)
	keys := make([]orderKey, len(rows)*n)
	for r, row := range rows {
		order.keysOf(row, keys[r*n:(r+1)*n])
	}
	less := func(a, b int) bool { return order.compare(keys[a*n:(a+1)*n], keys[b*n:(b+1)*n]) < 0 }
	idx, ok := plan.order(len(rows), less)
	if !ok {
		return nil, false
	}
	sorted := make([][]interface{}, len(idx))
	for i, j := range idx {
		sorted[i] = rows[j]
	}
	return sorted, true
}

// pkRangeRows counts the rows in the primary key ranges stmt's WHERE
// allows (pkKeyRanges), MySQL's row estimate for a range read.
func (c *Catalog) pkRangeRows(table *TableDef, stmt *query.SelectStmt, args []interface{}) (int64, bool) {
	names := []string{refAlias(stmt.From)}
	// pk <> v reads the ranges below and above v (MySQL's range access):
	// the ranges of the other conjuncts less the key v.
	where, excluded := stmt.Where, []int64(nil)
	if len(table.PrimaryKey) == 1 {
		isPK := pkReference(table.PrimaryKey[0], names, true)
		var rest query.Expression
		for _, cj := range andConjuncts(stmt.Where) {
			if b, ok := cj.(*query.BinaryExpr); ok && b.Operator == query.TokenNeq {
				other := b.Right
				if !isPK(b.Left) {
					other = b.Left
				}
				if isPK(b.Left) || isPK(b.Right) {
					if v, ok := exactIntLiteral(c.extractLiteralValue(other, args)); ok {
						excluded = append(excluded, v)
						continue
					}
				}
			}
			if rest == nil {
				rest = cj
			} else {
				rest = &query.BinaryExpr{Left: rest, Operator: query.TokenAnd, Right: cj}
			}
		}
		if len(excluded) > 0 {
			where = rest
		}
	}
	ranges, ok := c.pkKeyRanges(table, where, args, names, true, len(excluded) > 0)
	if !ok {
		return 0, false
	}
	tree, ok := c.tableTreeForRead(table.Name, c.tableTrees[table.Name]).(interface {
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Size() int
	})
	if !ok {
		return 0, false
	}
	var n int64
	for _, r := range ranges {
		lo, hi := r.lo, r.hi
		if r.loInf {
			lo = 0
		}
		if r.hiInf {
			hi = math.MaxInt64
		}
		if hi < lo {
			continue
		}
		keys, ok, err := tree.KeysInRange([]byte(formatKey(lo)), []byte(formatKey(hi)), tree.Size()+1)
		if !ok || err != nil {
			return 0, false
		}
		n += int64(len(keys))
		for _, v := range excluded {
			if v >= lo && v <= hi {
				if k, _, err := tree.KeysInRange([]byte(formatKey(v)), []byte(formatKey(v)), 1); err == nil && len(k) > 0 {
					n--
				}
			}
		}
	}
	return n, true
}

// groupFilesortPlan returns the plan of the sort MySQL groups a
// single-table GROUP BY's rows by when its aggregates need sorted input
// (sortBasedAggregates) and no index groups them (groupIndexRead), or nil.
// Each group then meets its rows in that sort's order, which decides the
// row a non-aggregate item reads (a case-insensitive group's spelling),
// GROUP_CONCAT's order without ORDER BY and floating sums' last digits.
// A WITH ROLLUP level (rollup) sorts by the whole GROUP BY list unless an
// index groups it (groupIndexRead).
func (c *Catalog) groupFilesortPlan(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec, rollup bool) *filesortPlan {
	if filesortTiesOff || table == nil || stmt == nil || stmt.From == nil || len(specs) == 0 ||
		len(stmt.Joins) > 0 || stmt.Rollup || stmt.AsOf != nil || table.Partition != nil ||
		table.Type == "foreign" || (c.enableRLS && c.rlsManager != nil) || !updateSetSequential() {
		return nil
	}
	if !rollup && (!sortBasedAggregates(stmt) || c.groupIndexRead(table, stmt, specs, false) != nil) {
		return nil
	}
	keyCols := make([]*ColumnDef, len(specs))
	for i, spec := range specs {
		switch {
		case spec.index >= 0 && spec.index < len(table.Columns):
			keyCols[i] = &table.Columns[spec.index]
		case spec.expr != nil:
			if q, ok := spec.expr.(*query.QualifiedIdentifier); ok {
				if j := table.GetColumnIndex(q.Column); j >= 0 {
					keyCols[i] = &table.Columns[j]
				}
			}
		}
	}
	// The sort reads the columns of its expression keys too (a rollup
	// level's GROUP BY g % 2 rolled up to the grand total).
	sortStmt := stmt
	for i, spec := range specs {
		if keyCols[i] == nil && spec.expr != nil {
			if sortStmt == stmt {
				cp := *stmt
				cp.Columns = append([]query.Expression(nil), stmt.Columns...)
				sortStmt = &cp
			}
			sortStmt.Columns = append(sortStmt.Columns, spec.expr)
		}
	}
	plan, _ := c.filesortTablePlanFor(table, sortStmt, keyCols, rollup || jsonAggregates(stmt), false)
	return plan
}

// filesortGroupInput puts the rows of a GROUP BY that pass where (safe to
// evaluate twice: wherePrefilterSafe) in the order plan's sort by the
// group key leaves them; dead rows and the others are dropped. It returns
// values unchanged, and false, when the order is not known.
// A nil plan (an index read) or one reading a covering index (keyInput)
// takes the rows in key order, ties in table order.
func (c *Catalog) filesortGroupInput(table *TableDef, stmt *query.SelectStmt, where query.Expression, args []interface{}, specs []groupBySpec, plan *filesortPlan, values [][]byte) ([][]byte, bool) {
	desc := groupSortDesc(stmt)
	live := make([][]byte, 0, len(values))
	keys := make([][]interface{}, 0, len(values))
	for _, v := range values {
		row, ok, err := decodeLiveRow(v, len(table.Columns))
		if err != nil {
			return values, false
		}
		if !ok {
			continue
		}
		if where != nil {
			matched, err := evaluateWhere(c, row, table.Columns, where, args)
			if err != nil {
				return values, false
			}
			if !matched {
				continue
			}
		}
		k, err := c.groupKeyValues(table.Columns, args, specs, row)
		if err != nil {
			return values, false
		}
		live = append(live, v)
		keys = append(keys, k)
	}
	less := func(a, b int) bool {
		ka, kb := keys[a], keys[b]
		for i := 0; i < len(ka) && i < len(kb); i++ {
			if cmp := compareValues(ka[i], kb[i]); cmp != 0 {
				return (cmp < 0) != (i < len(desc) && desc[i])
			}
		}
		return false
	}
	if plan != nil && plan.inputCols != nil {
		// Rows read through an index: in its order, ties in table order.
		cols := make([]int, 0, len(plan.inputCols))
		var descs []bool
		for i, name := range plan.inputCols {
			if j := table.GetColumnIndex(name); j >= 0 {
				cols = append(cols, j)
				descs = append(descs, i < len(plan.inputDesc) && plan.inputDesc[i])
			}
		}
		rowsOf := make([][]interface{}, len(live))
		for i, v := range live {
			rowsOf[i], _, _ = decodeLiveRow(v, len(table.Columns))
		}
		pos := make([]int, len(live))
		for i := range pos {
			pos[i] = i
		}
		slices.SortStableFunc(pos, func(a, b int) int {
			for ci, j := range cols {
				va, vb := rowsOf[a][j], rowsOf[b][j]
				if k := columnFoldKind(&table.Columns[j]); k.on() {
					va, vb = k.fold(va), k.fold(vb)
				}
				if cmp := compareValues(va, vb); cmp != 0 {
					if descs[ci] {
						return -cmp
					}
					return cmp
				}
			}
			return 0
		})
		sortedLive := make([][]byte, len(pos))
		sortedKeys := make([][]interface{}, len(pos))
		for i, j := range pos {
			sortedLive[i], sortedKeys[i] = live[j], keys[j]
		}
		live, keys = sortedLive, sortedKeys
	}
	if plan == nil || plan.keyInput {
		// An index read: key order (a descending part's reversed), ties
		// in table order.
		pos := make([]int, len(live))
		for i := range pos {
			pos[i] = i
		}
		slices.SortStableFunc(pos, func(a, b int) int {
			for i := 0; i < len(keys[a]) && i < len(keys[b]); i++ {
				if cmp := compareValues(keys[a][i], keys[b][i]); cmp != 0 {
					if i < len(specs) && specs[i].desc {
						return -cmp
					}
					return cmp
				}
			}
			return 0
		})
		sortedLive := make([][]byte, len(pos))
		sortedKeys := make([][]interface{}, len(pos))
		for i, j := range pos {
			sortedLive[i], sortedKeys[i] = live[j], keys[j]
		}
		live, keys = sortedLive, sortedKeys
	}
	idx := make([]int, len(live))
	for i := range idx {
		idx[i] = i
	}
	if plan != nil {
		var ok bool
		if idx, ok = plan.order(len(live), less); !ok {
			return values, false
		}
	}
	out := make([][]byte, len(idx))
	for i, j := range idx {
		out[i] = live[j]
	}
	return out, true
}

// filesortMaxRows is LIMIT + OFFSET, -1 without a LIMIT; false when they
// are not constants.
func (c *Catalog) filesortMaxRows(stmt *query.SelectStmt, args []interface{}) (int, bool) {
	if stmt.Limit == nil {
		return -1, true
	}
	v, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
	limit, ok := toInt(v)
	if err != nil || !ok || limit < 0 {
		return 0, false
	}
	offset := 0
	if stmt.Offset != nil {
		v, err := evaluateExpression(c, nil, nil, stmt.Offset, args)
		o, ok := toInt(v)
		if err != nil || !ok || o < 0 {
			return 0, false
		}
		offset = o
	}
	if limit > 1<<30 || offset > 1<<30 {
		return 0, false
	}
	return limit + offset, true
}

// groupSortTiesFollowed reports whether a grouped single-table statement's
// ORDER BY leaves ties as MySQL's filesort of the groups does
// (groupOrderPlan): its groups then enter that sort in MySQL's order,
// key order when its plan sorts them (groupsSortedByKey).
func (c *Catalog) groupSortTiesFollowed(stmt *query.SelectStmt) bool {
	return !filesortTiesOff && len(stmt.OrderBy) > 0 && len(stmt.Joins) == 0 && !stmt.Distinct &&
		!stmt.Rollup && !(c.enableRLS && c.rlsManager != nil) && updateSetSequential()
}

// groupOrderPlan returns the plan of MySQL's filesort of n grouped result
// rows by stmt's ORDER BY, or nil. A temporary table's row estimate is
// unknown, so a LIMIT always takes the bounded queue; groups that come
// sorted (an index read or a sort-based grouping) are followed without a
// LIMIT only.
func (c *Catalog) groupOrderPlan(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec, selectCols []selectColInfo, n int, args []interface{}) *filesortPlan {
	if table == nil || table.Partition != nil || !c.groupSortTiesFollowed(stmt) {
		return nil
	}
	if int64(n)*int64(8+32*len(selectCols)) > filesortSortBufferBytes {
		return nil
	}
	maxRows, ok := c.filesortMaxRows(stmt, args)
	if !ok {
		return nil
	}
	plan := &filesortPlan{estRows: math.MaxInt64, maxRows: maxRows, varlen: -1}
	switch {
	case c.groupsComeSorted(table, stmt, specs):
		if maxRows >= 0 {
			// MySQL estimates such groups from statistics (an index's
			// distinct values, a root of the rows), which decide its
			// bounded queue.
			return nil
		}
		plan.estRows = int64(n)
	case c.groupReadAmbiguous(table, stmt, specs):
		return nil
	}
	return plan
}

// groupPrefixOrderBy is stmt's ORDER BY as MySQL sorts groups by it: an
// ORDER BY naming the first GROUP BY columns, in order, is extended by
// the other GROUP BY columns, ascending (EXPLAIN: `Sort: t.a DESC, t.b`
// for GROUP BY a, b ORDER BY a DESC).
func groupPrefixOrderBy(stmt *query.SelectStmt) []*query.OrderByExpr {
	if len(stmt.OrderBy) >= len(stmt.GroupBy) {
		return stmt.OrderBy
	}
	for i, ob := range stmt.OrderBy {
		a, b := filesortColumnName(ob.Expr), filesortColumnName(stmt.GroupBy[i])
		if a == "" || !strings.EqualFold(a, b) {
			return stmt.OrderBy
		}
	}
	out := append([]*query.OrderByExpr(nil), stmt.OrderBy...)
	for _, gb := range stmt.GroupBy[len(stmt.OrderBy):] {
		if filesortColumnName(gb) == "" {
			return stmt.OrderBy
		}
		out = append(out, &query.OrderByExpr{Expr: gb})
	}
	return out
}

// filesortColumnName is the column a plain column reference names, "".
func filesortColumnName(e query.Expression) string {
	switch x := e.(type) {
	case *query.Identifier:
		return x.Name
	case *query.QualifiedIdentifier:
		return x.Column
	}
	return ""
}

// groupSortDesc is the direction of each GROUP BY column in MySQL's sort
// of a sort-based grouping: an ORDER BY over the GROUP BY columns in their
// order (groupPrefixOrderBy) is that sort's order; nil means ascending.
func groupSortDesc(stmt *query.SelectStmt) []bool {
	ob := groupPrefixOrderBy(stmt)
	if len(ob) != len(stmt.GroupBy) {
		return nil
	}
	desc := make([]bool, len(ob))
	for i, o := range ob {
		a, b := filesortColumnName(o.Expr), filesortColumnName(stmt.GroupBy[i])
		if a == "" || !strings.EqualFold(a, b) || o.NullsSpecified {
			return nil
		}
		desc[i] = o.Desc
	}
	return desc
}

// groupReadAmbiguous reports a grouping whose row order MySQL's costs
// decide: GROUP BY columns that are the leading columns of an index MySQL
// may group by (groupIndexRead did not settle it), or a WHERE on a
// column leading a secondary index, whose range MySQL may read in that
// index's order.
func (c *Catalog) groupReadAmbiguous(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) bool {
	groupCols := map[string]bool{}
	for _, spec := range specs {
		switch {
		case spec.index >= 0 && spec.index < len(table.Columns):
			groupCols[strings.ToLower(table.Columns[spec.index].Name)] = true
		case filesortColumnName(spec.expr) != "":
			groupCols[strings.ToLower(filesortColumnName(spec.expr))] = true
		default:
			groupCols[""] = true // an expression
		}
	}
	where := map[string]bool{}
	if stmt.Where != nil {
		for _, n := range unqualifiedColumnNames(stmt.Where) {
			where[strings.ToLower(n)] = true
		}
	}
	keys := [][]string{}
	if len(table.PrimaryKey) > 0 {
		keys = append(keys, table.PrimaryKey)
	}
	for _, idx := range c.indexes {
		if idx == nil || idx.Invisible || !strings.EqualFold(idx.TableName, table.Name) || len(idx.Columns) == 0 {
			continue
		}
		if where[strings.ToLower(idx.Columns[0])] {
			return true
		}
		keys = append(keys, append(append([]string(nil), idx.Columns...), table.PrimaryKey...))
	}
	for _, k := range keys {
		if len(k) < len(groupCols) {
			continue
		}
		prefix := true
		for _, name := range k[:len(groupCols)] {
			if !groupCols[strings.ToLower(name)] {
				prefix = false
				break
			}
		}
		if prefix {
			return true
		}
	}
	return false
}

// notEqualRead reports a <> or NOT IN comparison among where's
// conjuncts: ranges on both sides of a value.
func notEqualRead(where query.Expression) bool {
	for _, c := range andConjuncts(where) {
		switch x := c.(type) {
		case *query.BinaryExpr:
			if x.Operator == query.TokenNeq {
				return true
			}
		case *query.InExpr:
			if x.Not && x.Subquery == nil {
				return true
			}
		}
	}
	return false
}

// pkRangeConjunct reports a top-level conjunct of where that bounds the
// primary key column pk by constants (a comparison, BETWEEN or IN list):
// MySQL reads its range. id IS NOT NULL of a key, always true, is
// removed instead, leaving the table or an index to read.
func pkRangeConjunct(where query.Expression, pk string) bool {
	isPK := func(e query.Expression) bool {
		return strings.EqualFold(filesortColumnName(e), pk)
	}
	constant := func(e query.Expression) bool {
		switch e.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
			return true
		}
		return false
	}
	for _, c := range andConjuncts(where) {
		switch x := c.(type) {
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte, query.TokenGte:
				if isPK(x.Left) && constant(x.Right) || isPK(x.Right) && constant(x.Left) {
					return true
				}
			}
		case *query.BetweenExpr:
			if !x.Not && isPK(x.Expr) && constant(x.Lower) && constant(x.Upper) {
				return true
			}
		case *query.InExpr:
			if x.Subquery == nil && x.Compare == 0 && isPK(x.Expr) {
				return true
			}
		}
	}
	return false
}

// FilesortTemporaryOrder returns the order MySQL's filesort leaves n rows
// of a temporary table in (a set operation's ORDER BY, the rows in the
// order the table received them), as indexes cut to maxRows (LIMIT +
// OFFSET, -1 without LIMIT); ok is false outside MySQL sessions or when
// the order cannot be told (varlen -1: keys whose variable length is
// unknown, past the 100 rows insertion and introsort handle alike). A
// temporary table's row estimate is unknown, so a LIMIT takes the bounded
// queue unless a sort record holds a TEXT or BLOB value (lob).
func FilesortTemporaryOrder(n, maxRows int, varlen int8, lob bool, less func(a, b int) bool) ([]int, bool) {
	if filesortTiesOff || !updateSetSequential() {
		return nil, false
	}
	est := int64(n)
	if maxRows > 0 {
		est = math.MaxInt64
	}
	p := &filesortPlan{estRows: est, maxRows: maxRows, varlen: varlen, lob: lob}
	return p.order(n, less)
}

// FilesortSortBufferBytes is the sort buffer share a sort's records must
// fit in for FilesortTemporaryOrder to follow MySQL (one chunk).
const FilesortSortBufferBytes = filesortSortBufferBytes

// whereReadsNoKeyRange reports a WHERE no key can be read by ranges for:
// every top-level conjunct is an OR with a side naming no key column, or
// a LIKE whose pattern starts with a wildcard (s LIKE '_' OR id > 0).
// MySQL then scans the table whatever the costs, as without a WHERE.
func whereReadsNoKeyRange(stmt *query.SelectStmt, alias string, table *TableDef, keys [][]string) bool {
	keyCol := map[string]bool{}
	for _, k := range keys {
		for _, name := range k {
			keyCol[strings.ToLower(name)] = true
		}
	}
	var ranged func(e query.Expression) (bool, bool)
	// ranged reports whether e may give a key range, and whether that
	// is known (false: a shape this does not read, treated as ranged).
	ranged = func(e query.Expression) (bool, bool) {
		switch x := e.(type) {
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenAnd:
				l, lok := ranged(x.Left)
				r, rok := ranged(x.Right)
				return l || r, lok && rok
			case query.TokenOr:
				l, lok := ranged(x.Left)
				r, rok := ranged(x.Right)
				if lok && !l || rok && !r {
					return false, true
				}
				return l && r, lok && rok
			}
		case *query.LikeExpr:
			if lit, ok := x.Pattern.(*query.StringLiteral); ok && !x.Not && !lit.Hex && lit.Introducer == "" &&
				(strings.HasPrefix(lit.Value, "%") || strings.HasPrefix(lit.Value, "_")) && filesortColumnName(x.Expr) != "" {
				return false, true
			}
		}
		read := joinReadColumns(&query.SelectStmt{From: stmt.From, Where: e}, alias, table.Columns)
		if read == nil {
			return true, false
		}
		for i, need := range read {
			if need && keyCol[strings.ToLower(table.Columns[i].Name)] {
				return true, true
			}
		}
		return false, true
	}
	r, known := ranged(stmt.Where)
	return known && !r
}
