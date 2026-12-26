package engine

import (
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
	// readsColumn marks a derived table's column that reads a column
	// (SELECT x.id FROM (SELECT id FROM t) x): CTAS gives it no implicit
	// DEFAULT 0, as it does an expression.
	readsColumn bool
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
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil || ref.Name == "" {
			sources = append(sources, originSource{alias: alias})
			return
		}
		if isCols, ok := informationSchemaColumnsOf(ref.Name); ok {
			cols := make([]ColumnOrigin, len(isCols))
			for i, c := range isCols {
				// Expression: a LONGTEXT goes out as MySQL's LONG_BLOB
				// (DATA_TYPE), not as a table column's BLOB.
				cols[i] = ColumnOrigin{OrgName: c.name, NotNull: c.notNull, readsColumn: true, Expression: true}
			}
			sources = append(sources, originSource{alias: alias, cols: cols, base: true})
			return
		}
		infos, ok := db.catalog.ColumnKeyInfos(ref.Name)
		if !ok {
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
				out = append(out, s.cols...)
				known = known || len(s.cols) > 0
			}
		case *query.Identifier:
			o := lookup("", e.Name)
			known = known || o.OrgTable != "" || o.NotNull
			out = append(out, o)
		case *query.QualifiedIdentifier:
			o := lookup(e.Table, e.Column)
			known = known || o.OrgTable != "" || o.NotNull
			out = append(out, o)
		default:
			// COUNT(*), a + 1 of NOT NULL columns, literals, ...: MySQL marks
			// an expression NOT NULL when it cannot be NULL
			// (exprNotNull).
			o := ColumnOrigin{NotNull: exprNotNull(expr, lookup, 0), Expression: !typeAggregatingExpr(expr)}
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
	return out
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
	inner := db.resultColumnOrigins(sub, nil)
	if inner == nil {
		return nil, false
	}
	var names []string
	var reads []bool
	for _, item := range sub.Columns {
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
		case *query.StarExpr:
			return nil, false // expanded names are not tracked here
		default:
			names = append(names, "")
		}
	}
	if len(names) != len(inner) {
		return nil, false
	}
	cols := make([]ColumnOrigin, len(inner))
	for i, o := range inner {
		cols[i] = ColumnOrigin{OrgName: names[i], NotNull: o.NotNull, readsColumn: reads[i]}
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
	case *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral, *query.IsNullExpr:
		return true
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
		case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "COUNT", "PERCENT_RANK", "CUME_DIST":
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
		case "COUNT", "ISNULL", "BIT_AND", "BIT_OR", "BIT_XOR":
			return true // BIT_OR over no rows is 0, BIT_AND all ones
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
			"MEMBER_OF", "JSON_OVERLAPS", // 1 MEMBER OF (not_null_json) is NOT NULL
			"FIND_IN_SET", "INSTR", "LOCATE", "POSITION", "STRCMP", "ORD", "CRC32", "BIT_COUNT",
			"REGEXP_INSTR", "REGEXP_LIKE", "MAKE_SET", "PERIOD_ADD", "PERIOD_DIFF", "FROM_DAYS":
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
