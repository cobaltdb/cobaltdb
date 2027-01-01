package engine

import (
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ColumnOrigin is the base-table column a result column reads, with the
// key flags MySQL sends in the column's metadata. Clients use it to edit
// rows of a result: phpMyAdmin reported "Current selection does not
// contain a unique column" for every query and disabled editing, since
// CobaltDB sent no table for any column.
type ColumnOrigin struct {
	Table                                                      string // the table's name in the query (its alias)
	OrgTable                                                   string // the table's name
	OrgName                                                    string // the column's name in the table
	NotNull, PrimaryKey, UniqueKey, MultipleKey, AutoIncrement bool
	PartKey, NoDefault                                         bool
	Zerofill                                                   int // ZEROFILL width (0: none)
	// Expression marks a select item that is an expression (CONCAT(t, 'x')),
	// not a column reference: MySQL types its long text by its length.
	Expression bool
	// Computed marks a select item that reads no column as it is (an
	// expression, aggregates and IFNULL/CASE included), and Hybrid one
	// whose type is its arguments' (IFNULL, IF, CASE, COALESCE, NULLIF,
	// MIN/MAX, GREATEST/LEAST): MySQL sends a computed number, and a
	// temporal value that is not hybrid, with the BINARY flag (a derived
	// table's column is never hybrid: MySQL reads it from a temporary table).
	Computed, Hybrid bool
	// ExprItem marks a select item of this statement that is no column
	// reference (a derived column of a literal is not one): MySQL sends a
	// computed string with decimals 31.
	ExprItem bool
	// HexLiteral marks a select item that is a hexadecimal (0x41, x'41')
	// or bit-value (b'1') literal: MySQL sends it with decimals 0, and a
	// hexadecimal one UNSIGNED (HexLiteral 1, bit-value 2).
	HexLiteral int
	// ColumnExtreme marks MIN, MAX or ANY_VALUE of a column: MySQL sends
	// it with the column's display length (MAX(double_col) is 22, where
	// a computed DOUBLE is 23).
	ColumnExtreme bool
	// GroupConcat marks a GROUP_CONCAT item: past 512 characters MySQL
	// sends it as a LONG_BLOB whatever its length (1024 bytes binary).
	GroupConcat bool
	// BinText marks a JSON function's text result (JSON_UNQUOTE and ->>,
	// JSON_QUOTE, JSON_TYPE, JSON_VALUE, JSON_PRETTY): utf8mb4_bin in
	// MySQL, sent with the BINARY flag.
	BinText bool
	// readsColumn marks a derived table's column that reads a column
	// (SELECT x.id FROM (SELECT id FROM t) x): CTAS gives it no implicit
	// DEFAULT 0, as it does an expression.
	readsColumn bool
	// viaView marks a column read through a view (viewColumnOrigins);
	// starOrgTable is the base table a star over the view names for it.
	viaView      bool
	starOrgTable string
	// Wire is the metadata MySQL 8.4 sends for a column of an
	// information_schema or performance_schema table read as it is
	// (informationSchemaWire), and WireTable the table's name in the
	// query: the protocol sends them in place of the column's own.
	Wire      *WireColumn
	WireTable string
}

// WireColumn is a result column's metadata as a MySQL 8.4 server sends
// it: the database (empty for a view's expression column), the table
// MySQL names as the column's original one, the type code, the length
// (four bytes a character for text), decimals and flags, and whether its
// collation is binary rather than the result character set.
type WireColumn struct {
	Name, Schema, OrgTable string
	Type                   byte
	Length                 uint32
	Decimals               byte
	Flags                  uint16
	Binary                 bool
}

// wireColumnOf is informationSchemaWire's entry of a table's column.
func wireColumnOf(table, column string) *WireColumn {
	cols := informationSchemaWire[table]
	for i := range cols {
		if strings.EqualFold(cols[i].Name, column) {
			return &cols[i]
		}
	}
	return nil
}

// dropWireOrigins leaves out the information_schema metadata of r's
// columns (ColumnOrigin.Wire): SHOW statements read information_schema,
// but MySQL describes their columns as its own result's.
func (r *Rows) dropWireOrigins() {
	if r == nil {
		return
	}
	if fn := r.originsFn; fn != nil {
		r.originsFn = func() []ColumnOrigin {
			origins := fn()
			for i := range origins {
				origins[i].Wire, origins[i].WireTable = nil, ""
			}
			return origins
		}
		return
	}
	for i := range r.origins {
		r.origins[i].Wire, r.origins[i].WireTable = nil, ""
	}
}

// ColumnOrigins returns each result column's origin (zero for columns that
// are not a plain base-table column), or nil when none is known.
func (r *Rows) ColumnOrigins() []ColumnOrigin {
	if r == nil {
		return nil
	}
	if r.originsFn != nil {
		r.origins, r.originsFn = r.originsFn(), nil
	}
	return r.origins
}

// resultColumnOrigins works out the origins of a SELECT's result columns:
// plain references (qualified or not) to a column of a base table in FROM
// or a JOIN, and the columns a * expands to. It returns nil when the
// result columns cannot be matched one to one.
func (db *DB) resultColumnOrigins(stmt *query.SelectStmt, columns []string) []ColumnOrigin {
	return db.resultColumnOriginsPlanned(stmt, columns, true)
}

// resultColumnOriginsPlanned is resultColumnOrigins; planned false leaves
// out what MySQL's temporary table changes, as its prepare metadata does.
func (db *DB) resultColumnOriginsPlanned(stmt *query.SelectStmt, columns []string, planned bool) []ColumnOrigin {
	if stmt == nil {
		return nil
	}
	var sources []originSource
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		if ref.Subquery != nil && ref.SubqueryStmt == nil && ref.JoinGroup == nil && ref.JSONTable == nil {
			if cols, ok := db.derivedColumnOrigins(ref.Subquery); ok {
				sources = append(sources, originSource{alias: alias, cols: cols, base: true})
				return
			}
		}
		if u, ok := ref.SubqueryStmt.(*query.UnionStmt); ok && ref.JoinGroup == nil && ref.JSONTable == nil {
			if cols := db.setOpColumnOrigins(u, false); cols != nil {
				sources = append(sources, originSource{alias: alias, cols: cols, base: true})
				return
			}
		}
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Name == "" {
			sources = append(sources, originSource{alias: alias})
			return
		}
		if isCols, ok := informationSchemaColumnsOf(ref.Name); ok {
			cols := make([]ColumnOrigin, len(isCols))
			// performance_schema's tables are tables in MySQL, their
			// LONGTEXT columns BLOB fields (DIGEST_TEXT).
			table := strings.ToLower(ref.Name[len("information_schema."):])
			_, perfSchema := query.PerformanceSchemaTables[table]
			wireTable := ref.Alias
			if wireTable == "" {
				wireTable = table // the parser keeps the name lowercase
			}
			for i, c := range isCols {
				// Expression: a LONGTEXT goes out as MySQL's LONG_BLOB
				// (DATA_TYPE), not as a table column's BLOB.
				cols[i] = ColumnOrigin{OrgName: c.name, NotNull: c.notNull, readsColumn: true, Expression: !perfSchema}
				// In a join MySQL reads the view's columns through its
				// materialization: they keep only their database and
				// table alias, which the engine's metadata lacks anyway.
				if w := wireColumnOf(table, c.name); w != nil && len(stmt.Joins) == 0 {
					cols[i].Wire, cols[i].WireTable = w, wireTable
					cols[i].NotNull = w.Flags&1 != 0 // NOT_NULL as MySQL's view has it
				}
			}
			sources = append(sources, originSource{alias: alias, cols: cols, base: true})
			return
		}
		infos, ok := db.catalog.ColumnKeyInfos(ref.Name)
		if !ok {
			if cols, ok := db.viewColumnOrigins(ref.Name, alias, len(stmt.Joins) == 0); ok {
				sources = append(sources, originSource{alias: alias, name: ref.Name, cols: cols, base: true})
				return
			}
			sources = append(sources, originSource{alias: alias, name: ref.Name})
			return
		}
		cols := make([]ColumnOrigin, len(infos))
		for i, in := range infos {
			cols[i] = ColumnOrigin{Table: alias, OrgTable: ref.Name, OrgName: in.Name, NotNull: in.NotNull,
				PrimaryKey: in.PrimaryKey, UniqueKey: in.UniqueKey, MultipleKey: in.MultipleKey, AutoIncrement: in.AutoIncrement,
				PartKey: in.PartKey, NoDefault: in.NoDefault, Zerofill: in.Zerofill}

		}
		sources = append(sources, originSource{alias: alias, name: ref.Name, cols: cols, base: true})
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		if j == nil {
			continue
		}
		before := len(sources)
		add(j.Table)
		// The outer-joined side's columns may be NULL in the result.
		switch j.Type {
		case query.TokenLeft:
			clearNotNull(sources[before:])
		case query.TokenRight:
			clearNotNull(sources[:before])
		case query.TokenFull:
			clearNotNull(sources)
		}
	}
	matches := func(s originSource, qualifier string) bool {
		return qualifier == "" || strings.EqualFold(qualifier, s.alias)
	}
	lookup := func(qualifier, column string) ColumnOrigin {
		var found ColumnOrigin
		n := 0
		for _, s := range sources {
			if !matches(s, qualifier) {
				continue
			}
			if !s.base {
				return ColumnOrigin{} // a source with unknown columns may hold it
			}
			for _, c := range s.cols {
				if strings.EqualFold(c.OrgName, column) {
					found = c
					n++
				}
			}
		}
		if n != 1 {
			return ColumnOrigin{}
		}
		return found
	}
	var out []ColumnOrigin
	known := false
	correlatedAggregate := correlatedAggregateItem(stmt)
	// open is where the one star over a source of unknown columns (a
	// derived table) goes; its columns are those the other items leave.
	open := -1
	for _, expr := range stmt.Columns {
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		switch e := expr.(type) {
		case *query.StarExpr:
			for _, s := range sources {
				if !matches(s, e.Table) {
					continue
				}
				if !s.base {
					if open >= 0 || e.Table == "" && len(sources) > 1 {
						return nil // its column count is unknown
					}
					open = len(out)
					continue
				}
				for _, c := range s.cols {
					if c.starOrgTable != "" {
						c.OrgTable = c.starOrgTable // SELECT * FROM v: v's base table
					}
					out = append(out, c)
				}
				known = known || len(s.cols) > 0
			}
		case *query.Identifier:
			if strings.HasPrefix(e.Name, "@@") {
				// A system variable: a nullable computed value (BINARY
				// numbers), as MySQL describes it.
				out = append(out, ColumnOrigin{Expression: true, Computed: true, ExprItem: true})
				known = true
				continue
			}
			o := lookup("", e.Name)
			known = known || o.OrgTable != "" || o.NotNull || o.Computed || o.readsColumn
			o.NotNull = o.NotNull && !correlatedAggregate
			out = append(out, o)
		case *query.QualifiedIdentifier:
			o := lookup(e.Table, e.Column)
			known = known || o.OrgTable != "" || o.NotNull || o.Computed || o.readsColumn
			o.NotNull = o.NotNull && !correlatedAggregate
			out = append(out, o)
		default:
			// COUNT(*), a + 1 of NOT NULL columns, literals, ...: MySQL marks
			// an expression NOT NULL when it cannot be NULL
			// (exprNotNull).
			// An item with a window function is read from MySQL's window
			// temporary table: numbers without the BINARY flag, temporal
			// values with it.
			// MySQL's prepare metadata precedes the window's temporary
			// table: COUNT(*) OVER () is a computed number there (BINARY).
			window := planned && exprHasWindow(expr)
			o := ColumnOrigin{NotNull: exprNotNull(expr, lookup, 0), Expression: !typeAggregatingExpr(expr),
				Computed: !window, Hybrid: !window && hybridTypedExpr(expr), ExprItem: true}
			if fc, isCall := expr.(*query.FunctionCall); isCall {
				switch strings.ToUpper(fc.Name) {
				case "GROUP_CONCAT":
					o.GroupConcat = true
				case "JSON_UNQUOTE", "JSON_QUOTE", "JSON_TYPE", "JSON_VALUE", "JSON_PRETTY":
					o.BinText = true
				}
			}
			if we, isWin := expr.(*query.WindowExpr); isWin && len(we.Args) >= 1 {
				// MIN/MAX/FIRST_VALUE/LAST_VALUE/NTH_VALUE OVER (...) of a
				// column hold its field (a DOUBLE's length 22), where
				// LAG/LEAD compute theirs (23).
				switch strings.ToUpper(we.Function) {
				case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
					switch we.Args[0].(type) {
					case *query.Identifier, *query.QualifiedIdentifier:
						o.ColumnExtreme = true
					}
				}
			}
			if jp, isPath := expr.(*query.JSONPathExpr); isPath && jp.AsText {
				o.BinText = true // col->>'$.k'
			}
			if fc, isCall := expr.(*query.FunctionCall); isCall && len(fc.Args) == 1 {
				switch strings.ToUpper(fc.Name) {
				case "MIN", "MAX", "ANY_VALUE":
					switch fc.Args[0].(type) {
					case *query.Identifier, *query.QualifiedIdentifier:
						o.ColumnExtreme = true
					}
				}
			}
			if sq, isSub := expr.(*query.SubqueryExpr); isSub && sq.Query != nil && len(sq.Query.Columns) == 1 {
				// A scalar subquery's item gives it its type: a column's
				// (or MIN/MAX of one) stays the column's, GROUP_CONCAT a
				// LONG_BLOB.
				item := sq.Query.Columns[0]
				if a, ok := item.(*query.AliasExpr); ok {
					item = a.Expr
				}
				switch x := item.(type) {
				case *query.Identifier, *query.QualifiedIdentifier:
					o.ColumnExtreme = true
				case *query.FunctionCall:
					switch strings.ToUpper(x.Name) {
					case "GROUP_CONCAT":
						o.GroupConcat = true
					case "MIN", "MAX", "ANY_VALUE":
						if len(x.Args) == 1 {
							switch x.Args[0].(type) {
							case *query.Identifier, *query.QualifiedIdentifier:
								o.ColumnExtreme = true
							}
						}
					}
				}
			}
			if lit, isLit := expr.(*query.StringLiteral); isLit && lit.Hex && lit.Introducer == "" {
				o.HexLiteral = 1
				if lit.Bit {
					o.HexLiteral = 2
				}
			}
			known = true
			out = append(out, o)
		}
	}
	if open >= 0 {
		n := len(columns) - len(out)
		if n < 0 {
			return nil
		}
		out = append(out[:open], append(make([]ColumnOrigin, n), out[open:]...)...)
	}
	if !known || columns != nil && len(out) != len(columns) {
		return nil
	}
	if planned && db.storesInTemporaryTable(stmt) {
		// Items read back from MySQL's temporary table (DISTINCT, a
		// grouping through one, windows) are its fields: numbers without
		// the BINARY flag, temporal values with it.
		for i := range out {
			out[i].Computed, out[i].Hybrid = false, false
		}
	}
	if stmt.Rollup {
		rollupColumnOrigins(stmt, out)
	}
	return out
}

// rollupColumnOrigins gives a WITH ROLLUP query's columns MySQL's
// metadata: every column is an expression of the rollup's temporary
// result (no table or column name), and one reading a column outside an
// aggregate may be NULL, as the super-aggregate rows hold NULL there (the
// group columns were sent NOT NULL with NULL values).
func rollupColumnOrigins(stmt *query.SelectStmt, out []ColumnOrigin) {
	star := false
	for _, col := range stmt.Columns {
		if _, ok := col.(*query.StarExpr); ok {
			star = true
		}
	}
	for i := range out {
		nullable := star || i >= len(stmt.Columns) || readsColumnOutsideAggregates(stmt.Columns[i])
		// A rolled-up group column is computed (MySQL's rollup group
		// item): a number goes out with the BINARY flag.
		// A string goes out with decimals 31 (ExprItem), as MySQL sends a
		// rolled-up ENUM or VARCHAR column.
		out[i] = ColumnOrigin{Expression: true, NotNull: out[i].NotNull && !nullable, Computed: out[i].Computed || nullable && !star, Hybrid: out[i].Hybrid, ExprItem: out[i].ExprItem || nullable && !star}
	}
}

// exprHasWindow reports a window function in e outside subqueries.
func exprHasWindow(e query.Expression) bool {
	found := false
	walkUpsertColumns(reflect.ValueOf(&e).Elem(), func(v reflect.Value) bool {
		switch v.Interface().(query.Expression).(type) {
		case *query.WindowExpr:
			found = true
			return true
		case *query.SubqueryExpr, *query.ExistsExpr:
			return true
		}
		return found
	})
	return found
}

// readsColumnOutsideAggregates reports whether e reads a column other
// than inside an aggregate's arguments (a + 1, not COUNT(a)).
func readsColumnOutsideAggregates(e query.Expression) bool {
	found := false
	walkUpsertColumns(reflect.ValueOf(&e).Elem(), func(v reflect.Value) bool {
		x := v.Interface().(query.Expression)
		if fc, ok := x.(*query.FunctionCall); ok && isWhereAggregate(fc) {
			return true
		}
		if _, column := columnRefParts(x); column != "" {
			found = true
			return true
		}
		return false
	})
	return found
}

// derivedColumnOrigins is a derived table's columns as an origin source:
// each named after its select item, carrying only whether it is NOT NULL
// (SELECT x.* FROM (SELECT id FROM t) x keeps id's NOT NULL flag, as
// MySQL's merged derived table does). ok is false when the columns are
// not known one by one.
func (db *DB) derivedColumnOrigins(sub *query.SelectStmt) ([]ColumnOrigin, bool) {
	if sub == nil || len(sub.Columns) == 0 {
		return nil, false
	}
	return db.derivedColumnOriginsOf(sub, db.resultColumnOrigins(sub, nil))
}

// derivedColumnOriginsOf is derivedColumnOrigins given sub's own result
// origins (viewColumnOrigins has them already: worked out twice per view,
// a chain of views each joining the one before twice cost 4^depth).
func (db *DB) derivedColumnOriginsOf(sub *query.SelectStmt, inner []ColumnOrigin) ([]ColumnOrigin, bool) {
	if sub == nil || len(sub.Columns) == 0 || inner == nil {
		return nil, false
	}
	var names []string
	var reads []bool
	stars := 0
	for _, item := range sub.Columns {
		if _, ok := item.(*query.StarExpr); ok {
			stars++
		}
	}
	if stars > 1 {
		return nil, false // the stars' shares of the columns are not tracked
	}
	for _, item := range sub.Columns {
		if _, ok := item.(*query.StarExpr); ok {
			// One star: its columns are those the other items leave,
			// named as the inner query's origins name them.
			n := len(inner) - (len(sub.Columns) - 1)
			if n < 0 {
				return nil, false
			}
			for k := 0; k < n; k++ { // an unnamed one (SELECT 4) is found by position only
				names = append(names, inner[len(names)].OrgName)
				reads = append(reads, true)
			}
			continue
		}
		expr := item
		if a, ok := item.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		switch expr.(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			reads = append(reads, true)
		default:
			reads = append(reads, false)
		}
		switch x := item.(type) {
		case *query.AliasExpr:
			names = append(names, x.Alias)
		case *query.Identifier:
			names = append(names, x.Name)
		case *query.QualifiedIdentifier:
			names = append(names, x.Column)
		default:
			names = append(names, "")
		}
	}
	if len(names) != len(inner) {
		return nil, false
	}
	cols := make([]ColumnOrigin, len(inner))
	for i, o := range inner {
		cols[i] = ColumnOrigin{OrgName: names[i], NotNull: o.NotNull, readsColumn: reads[i], Computed: o.Computed}
	}
	return cols, true
}

// setOpColumnOrigins is a set operation's columns as MySQL describes
// them: a column is NOT NULL when every branch's is (SELECT a FROM t
// UNION SELECT 3), with no table; names are the first branch's (OrgName,
// for a derived set operation's columns). nil when a branch's columns are
// unknown or no column is NOT NULL.
func (db *DB) setOpColumnOrigins(stmt query.Statement, topLevel bool) []ColumnOrigin {
	// top is the operator chain MySQL makes the result's own node of: the
	// outermost set operation and its left operands of the same operator
	// (a UNION b UNION c is one node); nested ones are materialized.
	var walk func(s query.Statement, top, flat bool) ([]ColumnOrigin, bool)
	walk = func(s query.Statement, top, flat bool) ([]ColumnOrigin, bool) {
		switch x := s.(type) {
		case *query.SelectStmt:
			if inner := parenthesizedBranch(x); inner != nil {
				if _, isSetOp := inner.(*query.UnionStmt); isSetOp {
					return walk(inner, top, flat) // (a INTERSECT b) EXCEPT c
				}
			}
			return db.derivedColumnOrigins(x)
		case *query.UnionStmt:
			// Under a top-level INTERSECT or EXCEPT every nested
			// operation counts as its branches do (NOT NULL only where
			// all are); under a top-level UNION a nested one follows its
			// operator, as MySQL's result metadata says.
			flat = flat || top && x.Op != query.SetOpUnion
			leftTop := flat
			if l, ok := x.Left.(*query.UnionStmt); ok && top && l.Op == x.Op {
				leftTop = true
			}
			left, ok := walk(x.Left, leftTop, flat)
			if !ok {
				return nil, false
			}
			right, ok := walk(x.Right, flat, flat)
			if !ok || len(right) != len(left) {
				return nil, false
			}
			// UNION is NOT NULL where both sides are, INTERSECT where
			// either is (a row exists on both), EXCEPT where its left side
			// is, as MySQL types them.
			out := make([]ColumnOrigin, len(left))
			for i := range left {
				notNull := left[i].NotNull && right[i].NotNull
				switch {
				case top:
					// A top-level result's metadata says NOT NULL only
					// where every branch's column is, whatever the
					// operator (MySQL's result columns; CREATE TABLE ...
					// SELECT and derived tables follow the operator).
				case x.Op == query.SetOpIntersect:
					notNull = left[i].NotNull || right[i].NotNull
				case x.Op == query.SetOpExcept:
					notNull = left[i].NotNull
				}
				out[i] = ColumnOrigin{OrgName: left[i].OrgName, NotNull: notNull}
			}
			return out, true
		}
		return nil, false
	}
	cols, ok := walk(stmt, topLevel, false)
	if !ok {
		return nil
	}
	for _, c := range cols {
		if c.NotNull {
			return cols
		}
	}
	return nil
}

// viewColumnOrigins is a view's columns as an origin source: MySQL sends
// them as columns of the view, NOT NULL and NO_DEFAULT_VALUE as the
// columns they read have them (an expression's NOT NULL as it can be
// NULL), without key flags. They went out with no flags at all. Read
// alone (single) through a star, a view column that is a base table's
// column names that table as its original table, as MySQL's merged view
// does (SELECT * FROM v; SELECT a FROM v names v).
func (db *DB) viewColumnOrigins(name, alias string, single bool) ([]ColumnOrigin, bool) {
	body, err := db.catalog.GetView(name)
	if err != nil || body == nil || len(body.Columns) == 0 {
		return nil, false
	}
	inner := db.resultColumnOrigins(body, nil)
	if inner == nil {
		return nil, false
	}
	cols, ok := db.derivedColumnOriginsOf(body, inner)
	if !ok || len(cols) != len(inner) {
		return nil, false
	}
	for i := range cols {
		cols[i].Table, cols[i].OrgTable, cols[i].viaView = alias, name, true
		if single && cols[i].readsColumn && inner[i].OrgTable != "" && !inner[i].viaView {
			cols[i].starOrgTable = inner[i].OrgTable
		}
		cols[i].NoDefault = inner[i].NoDefault && cols[i].readsColumn
	}
	return cols, true
}

// typeAggregatingExpr reports expressions whose MySQL field type comes
// from their arguments' types (IFNULL(text_col, 'a') stays a BLOB-typed
// text), not from their length.
func typeAggregatingExpr(e query.Expression) bool {
	switch x := e.(type) {
	case *query.CaseExpr:
		return true
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IFNULL", "COALESCE", "IF", "IIF", "NULLIF":
			return true
		}
	}
	return false
}

// hybridTypedExpr reports expressions MySQL types from their arguments'
// types, temporal ones included (ColumnOrigin.Hybrid).
func hybridTypedExpr(e query.Expression) bool {
	if typeAggregatingExpr(e) {
		return true
	}
	switch x := e.(type) {
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "MIN", "MAX", "GREATEST", "LEAST", "ANY_VALUE":
			return true
		}
	case *query.SubqueryExpr:
		return true // a scalar subquery's temporal value is a string item in MySQL
	case *query.WindowExpr:
		// MAX(t) OVER (...): hybrid in MySQL's prepare metadata (the
		// executed result reads it from the window's temporary table).
		switch strings.ToUpper(x.Function) {
		case "MIN", "MAX":
			return true
		}
	}
	return false
}

// exprNotNull reports an expression MySQL types NOT NULL: literals, NOT
// NULL columns, + - * and comparisons of such operands (not / DIV %,
// NULL on a zero divisor), COUNT, ISNULL, COALESCE/IFNULL with such an
// argument, IF/CASE whose results all are, and ABS/ROUND/LENGTH/... of
// such arguments. String functions such as CONCAT and UPPER are nullable
// in MySQL (a result past max_allowed_packet is NULL).
func exprNotNull(e query.Expression, lookup func(qualifier, column string) ColumnOrigin, depth int) bool {
	if depth > 32 {
		return false
	}
	all := func(items []query.Expression) bool {
		for _, it := range items {
			if !exprNotNull(it, lookup, depth+1) {
				return false
			}
		}
		return true
	}
	if _, nullable, ok := sessionFunctionType(e); ok {
		return !nullable // DATABASE() is NULL without a database
	}
	switch x := e.(type) {
	case *query.UserVarAssign:
		return exprNotNull(x.Value, lookup, depth+1) // @x := e is e
	case *query.NumberLiteral:
		return x.SysVar == "" && x.UserVar == "" // @@autocommit and @v are nullable in MySQL
	case *query.StringLiteral:
		return x.SysVar == "" && x.UserVar == ""
	case *query.BooleanLiteral, *query.IsNullExpr, *query.ExistsExpr:
		return true // EXISTS (...) is 1 or 0
	case *query.Identifier:
		return lookup("", x.Name).NotNull
	case *query.QualifiedIdentifier:
		return lookup(x.Table, x.Column).NotNull
	case *query.AliasExpr:
		return exprNotNull(x.Expr, lookup, depth+1)
	case *query.UnaryExpr:
		switch x.Operator {
		case query.TokenMinus, query.TokenPlus, query.TokenNot, query.TokenBitNot:
			return exprNotNull(x.Expr, lookup, depth+1)
		}
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenNullSafeEq:
			return true
		case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenEq, query.TokenNeq,
			query.TokenLt, query.TokenGt, query.TokenLte, query.TokenGte, query.TokenAnd, query.TokenOr,
			query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor, query.TokenShiftLeft, query.TokenShiftRight:
			return all([]query.Expression{x.Left, x.Right})
		}
	case *query.BetweenExpr:
		return all([]query.Expression{x.Expr, x.Lower, x.Upper})
	case *query.LikeExpr:
		items := []query.Expression{x.Expr, x.Pattern}
		if x.Escape != nil {
			items = append(items, x.Escape)
		}
		return all(items)
	case *query.InExpr:
		// An IN list of NOT NULL values; a subquery may hold a NULL.
		return x.Subquery == nil && len(x.List) > 0 && all(append([]query.Expression{x.Expr}, x.List...))
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "SIGNED", "UNSIGNED", "DECIMAL", "DOUBLE", "FLOAT", "REAL":
			// A number cast reads text as its leading number: never NULL.
			return !x.Array && exprNotNull(x.Expr, lookup, depth+1)
		}
	case *query.WindowExpr:
		switch strings.ToUpper(x.Function) {
		case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT", "PERCENT_RANK", "CUME_DIST", "BIT_AND", "BIT_OR", "BIT_XOR":
			return true // never NULL, as MySQL declares them
		}
	case *query.CaseExpr:
		if x.Else == nil {
			return false
		}
		results := []query.Expression{x.Else}
		for _, w := range x.Whens {
			results = append(results, w.Result)
		}
		return all(results)
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "COUNT", "ISNULL", "BIT_AND", "BIT_OR", "BIT_XOR", "IS_TRUE", "IS_FALSE", "IS_UNKNOWN":
			return true // BIT_OR over no rows is 0, BIT_AND all ones; x IS TRUE is never NULL
		case "NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE", "UTC_TIMESTAMP",
			"CURDATE", "CURRENT_DATE", "UTC_DATE", "CURTIME", "CURRENT_TIME", "UTC_TIME",
			"CONNECTION_ID", "PI", "RAND", "COERCIBILITY", "ICU_VERSION",
			"FIELD", "INTERVAL", // FIELD(NULL, ...) is 0, INTERVAL(NULL, ...) -1
			"IS_IPV4", "IS_IPV6", "IS_IPV4_COMPAT", "IS_IPV4_MAPPED":
			return true // never NULL: MySQL's CTAS makes them NOT NULL
		case "UNIX_TIMESTAMP":
			// Out of range is 0, not NULL: UNIX_TIMESTAMP(not_null) is NOT NULL.
			return len(x.Args) == 0 || len(x.Args) == 1 && all(x.Args)
		case "ANY_VALUE":
			return len(x.Args) == 1 && all(x.Args)
		case "COALESCE", "IFNULL":
			for _, a := range x.Args {
				if exprNotNull(a, lookup, depth+1) {
					return true
				}
			}
		case "IF":
			return len(x.Args) == 3 && all(x.Args[1:])
		case "ABS", "ROUND", "TRUNCATE", "CEIL", "CEILING", "FLOOR", "SIGN", "GREATEST", "LEAST",
			"LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "BIT_LENGTH", "ASCII",
			"MEMBER_OF", "JSON_OVERLAPS", "XOR", // 1 MEMBER OF (not_null_json) is NOT NULL
			"FIND_IN_SET", "INSTR", "LOCATE", "POSITION", "STRCMP", "ORD", "CRC32", "BIT_COUNT",
			"REGEXP_INSTR", "REGEXP_LIKE", "MAKE_SET", "PERIOD_ADD", "PERIOD_DIFF", "FROM_DAYS", "GTID_SUBSET":
			return len(x.Args) > 0 && all(x.Args)
		}
	}
	return false
}

// originSource is a FROM or JOIN source of resultColumnOrigins.
type originSource struct {
	alias, name string
	cols        []ColumnOrigin
	base        bool // a base table; anything else has unknown columns
}

// clearNotNull drops NOT NULL from the columns of outer-joined sources.
func clearNotNull(sources []originSource) {
	for i := range sources {
		for j := range sources[i].cols {
			sources[i].cols[j].NotNull = false
		}
	}
}

// cteOriginStatement is stmt's main query with each reference to a plain
// CTE (not recursive, a single SELECT) standing for its query as a
// derived table, so resultColumnOrigins traces the CTE's columns as it
// traces a derived table's: WITH c AS (SELECT id FROM t) SELECT * FROM c
// sends id NOT NULL, as MySQL does (it went out with no flags at all). A
// CTE reading an earlier one reads it so too, and a column list names
// the query's items.
func cteOriginStatement(stmt *query.SelectStmtWithCTE) *query.SelectStmt {
	plain := map[string]*query.SelectStmt{}
	for _, cte := range stmt.CTEs {
		if cte == nil {
			continue
		}
		name := strings.ToLower(cte.Name)
		sel, ok := cte.Query.(*query.SelectStmt)
		if u, isSetOp := cte.Query.(*query.UnionStmt); isSetOp && len(cte.Columns) == 0 {
			// A set operation body reads as SELECT * of it (its branches'
			// references to earlier CTEs stay unknown).
			sel, ok = &query.SelectStmt{
				Columns: []query.Expression{&query.StarExpr{}},
				From:    &query.TableRef{SubqueryStmt: u, Alias: cte.Name},
			}, true
		}
		if !ok || cte.IsRecursive {
			delete(plain, name) // a later CTE of the name hides an earlier one
			continue
		}
		sel = withCTEDerived(sel, plain)
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(sel.Columns) {
				delete(plain, name)
				continue
			}
			named := *sel
			named.Columns = make([]query.Expression, len(sel.Columns))
			for k, item := range sel.Columns {
				if a, isAlias := item.(*query.AliasExpr); isAlias {
					item = a.Expr
				}
				if _, star := item.(*query.StarExpr); star {
					named.Columns = nil
					break
				}
				named.Columns[k] = &query.AliasExpr{Expr: item, Alias: cte.Columns[k]}
			}
			if named.Columns == nil {
				delete(plain, name)
				continue
			}
			sel = &named
		}
		plain[name] = sel
	}
	if len(plain) == 0 {
		return stmt.Select
	}
	return withCTEDerived(stmt.Select, plain)
}

// withCTEDerived is sel with its FROM and JOIN references to the CTEs in
// plain (lower-case names) replaced by derived tables of their queries.
func withCTEDerived(sel *query.SelectStmt, plain map[string]*query.SelectStmt) *query.SelectStmt {
	if sel == nil || len(plain) == 0 {
		return sel
	}
	derived := func(ref *query.TableRef) *query.TableRef {
		if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			return ref
		}
		q, ok := plain[strings.ToLower(ref.Name)]
		if !ok {
			return ref
		}
		cp := *ref
		if cp.Alias == "" {
			cp.Alias = ref.Name
		}
		cp.Name, cp.Subquery = "", q
		return &cp
	}
	cp := *sel
	cp.From = derived(sel.From)
	if len(sel.Joins) > 0 {
		cp.Joins = make([]*query.JoinClause, len(sel.Joins))
		for i, j := range sel.Joins {
			if j == nil {
				continue
			}
			jc := *j
			jc.Table = derived(j.Table)
			cp.Joins[i] = &jc
		}
	}
	return &cp
}
