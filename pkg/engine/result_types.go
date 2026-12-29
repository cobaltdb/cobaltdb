package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Declared types of result columns. The MySQL protocol declared every
// column by the Go types of its values, and dates and JSON are stored as
// text, so a DATETIME column reached clients as a string column: Node's
// mysql2 returned strings instead of Date objects, Connector/J's getObject
// a String instead of a Timestamp. A result column that is a plain
// reference to a table column now carries the column's declared type, and
// ColumnTypeHints reports it for temporal and JSON columns whose values
// all have that form.

// resultSource is a table, derived table or CTE a SELECT reads, with the
// declared types of its columns.
type resultSource struct {
	name, alias string
	cols, types []string
	invisible   []bool // INVISIBLE columns, left out of *
	// lengths are a derived table's integer items' display lengths
	// (COUNT(*) AS c is 21), which a column reference to them keeps.
	lengths []int
	// derived memoizes derivedResultSource per select node (only on the
	// derivedMemoKey entry).
	derived map[*query.SelectStmt]derivedMemo
}

type derivedMemo struct {
	src resultSource
	ok  bool
}

// derivedMemoKey is a pseudo CTE entry holding derivedResultSource's memo:
// a derived table is typed for its star (starOfOneTable) and again as a
// source of the query reading it, so N nested derived tables were typed
// 2^N times (a 20-deep SELECT * nest took seconds, 40 never finished).
const derivedMemoKey = "\x00derived memo"

// declaredResultTypesWith returns the declared type of each result column
// of stmt that names a table column ("" for others), or nil when the
// result columns cannot be matched to the select list; ctes holds the
// columns of the statement's CTEs (by lower-case name). Derived tables and
// CTEs whose body is a plain SELECT are typed by their own result columns,
// so SUM(price) read through them keeps its DECIMAL scale.
func (db *DB) declaredResultTypesWith(stmt *query.SelectStmt, columns []string, ctes map[string]resultSource) []string {
	return db.declaredResultInfo(stmt, columns, ctes).types
}

// declaredResult is what declaredResultInfo learns of a SELECT's result
// columns.
type declaredResult struct {
	types []string // declaredResultTypesWith's types
	// nulls marks the result columns of bare NULL select items (aliased or
	// not), which MySQL sends with its NULL column type (#89). The mark is
	// kept apart from the declared types, which derived tables, set
	// operations and CREATE TABLE ... AS SELECT read, where MySQL types
	// such a column otherwise (VARBINARY(0), the other branch's type).
	nulls []bool
	// slots is the result column each written select item starts at,
	// stars expanded as the types expand them (#93): resultColumnNames
	// names the items after their text there.
	slots []int
	// lengths is the display length MySQL sends for an integer
	// expression item at its result column (v + 1 of an INT is 12), or 0.
	lengths []int
	// holders are the types MySQL's prepare response gives a result
	// column where they differ from the executed result's, or "".
	holders []string
}

// outerResultScope holds one enclosing query's sources so correlated scalar
// subqueries can inherit the declared type of an outer column.
type outerResultScope struct {
	sources []resultSource
	unknown bool
}

// declaredResultInfo is declaredResultTypesWith with the columns of bare
// NULL items and each item's result column.
func (db *DB) declaredResultInfo(stmt *query.SelectStmt, columns []string, ctes map[string]resultSource) declaredResult {
	decl := db.declaredResultInfoWithOuter(stmt, columns, ctes, nil)
	if stmt != nil && stmt.Rollup {
		rollupEnumTypes(stmt, decl.types)
	}
	return decl
}

// rollupEnumTypes types a WITH ROLLUP query's ENUM and SET columns as
// MySQL 8.4 sends them: CHAR of the column's display length (no ENUM or
// SET flag), VARCHAR when an ORDER BY sorts the rollup's rows.
func rollupEnumTypes(stmt *query.SelectStmt, types []string) {
	for i, typ := range types {
		switch hintBase(strings.ToUpper(strings.TrimSpace(typ))) {
		case "ENUM", "SET":
			hint := declaredHint(typ)
			if open := strings.IndexByte(hint, '('); open > 0 {
				if len(stmt.OrderBy) > 0 {
					types[i] = "VARCHAR" + hint[open:]
				} else {
					types[i] = "CHAR" + hint[open:]
				}
			}
		}
	}
}

func (db *DB) declaredResultInfoWithOuter(stmt *query.SelectStmt, columns []string, ctes map[string]resultSource, outerScopes []outerResultScope) declaredResult {
	// A derived table sharing a base table's alias is renamed as the
	// catalog renames it before reading (catalog.ExpandSharedAliases).
	if expanded, err := catalog.ExpandSharedAliases(stmt, func(ref *query.TableRef) ([]string, bool) {
		names, _, _, ok := db.catalog.DeclaredColumnTypes(ref.Name)
		return names, ok
	}); err == nil {
		stmt = expanded
	}
	type source = resultSource
	var sources []source
	// unknown is set when a source's columns are not known (a derived
	// table): an unqualified name might be one of them, so only qualified
	// references get a type then.
	unknown := false
	var addTable func(ref *query.TableRef)
	addTable = func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if g := ref.JoinGroup; g != nil {
			// A parenthesized join: its tables keep their aliases.
			addTable(g.From)
			for _, j := range g.Joins {
				addTable(j.Table)
			}
			return
		}
		if jt := ref.JSONTable; jt != nil {
			// JSON_TABLE columns have their declared types (a DECIMAL(6,2)
			// column keeps its scale on the wire).
			var names, types []string
			var walk func(t *query.JSONTable)
			walk = func(t *query.JSONTable) {
				for _, c := range t.Columns {
					switch {
					case c.Nested != nil:
						walk(c.Nested)
					case c.Ordinality:
						names, types = append(names, c.Name), append(types, "INT UNSIGNED")
					case c.Exists:
						names, types = append(names, c.Name), append(types, c.Type)
					default:
						names, types = append(names, c.Name), append(types, c.Type)
					}
				}
			}
			walk(jt)
			sources = append(sources, source{name: ref.Alias, alias: ref.Alias, cols: names, types: types})
			return
		}
		if ref.Subquery != nil && ref.SubqueryStmt == nil {
			if src, ok := db.derivedResultSource(ref.Subquery, ctes); ok {
				src.name, src.alias = ref.Alias, ref.Alias
				sources = append(sources, src)
				return
			}
		}
		if u, isSetOp := ref.SubqueryStmt.(*query.UnionStmt); isSetOp && ref.Subquery == nil {
			if src, ok := db.setOpResultSource(u, ctes); ok {
				src.name, src.alias = ref.Alias, ref.Alias
				sources = append(sources, src)
				return
			}
		}
		if ref.Subquery != nil || ref.SubqueryStmt != nil || ref.Name == "" {
			unknown = true
			return
		}
		if cte, ok := ctes[strings.ToLower(ref.Name)]; ok {
			cte.alias = ref.Alias
			sources = append(sources, cte)
			return
		}
		if isCols, ok := informationSchemaColumnsOf(ref.Name); ok {
			names, types := make([]string, len(isCols)), make([]string, len(isCols))
			for i, c := range isCols {
				names[i], types[i] = c.name, c.typ
			}
			sources = append(sources, source{name: ref.Name, alias: ref.Alias, cols: names, types: types})
			return
		}
		names, types, invisible, ok := db.catalog.DeclaredColumnTypes(ref.Name)
		if !ok {
			// A view is typed by its body like a derived table, so
			// SELECT total FROM v keeps the DECIMAL scale (10.00).
			if body, err := db.catalog.GetView(ref.Name); err == nil && body != nil && viewTypingDepth(ctes) < maxViewTypingDepth {
				if src, ok := db.derivedResultSource(body, withViewDepth(ctes)); ok {
					src.name, src.alias = ref.Name, ref.Alias
					sources = append(sources, src)
					return
				}
			}
			unknown = true
			return
		}
		sources = append(sources, source{name: ref.Name, alias: ref.Alias, cols: names, types: types, invisible: invisible})
	}
	addTable(stmt.From)
	for _, j := range stmt.Joins {
		addTable(j.Table)
	}
	if len(sources) == 0 && !unknown && (stmt.From != nil || len(stmt.Joins) > 0) {
		return declaredResult{}
	}
	// With only sources of unknown columns, column references stay
	// untyped (lookup), while expressions that do not depend on them
	// are typed: COUNT(*) over a view the pass cannot type was a VARCHAR
	// in a COM_STMT_PREPARE response.
	matches := func(s source, qualifier string) bool {
		return qualifier == "" || strings.EqualFold(qualifier, s.alias) || (s.alias == "" && strings.EqualFold(qualifier, s.name))
	}
	subqueries := map[string]*query.SubqueryExpr{}
	for _, expr := range stmt.Columns {
		collectScalarSubqueries(expr, subqueries, 0)
	}
	innerOuter := make([]outerResultScope, 0, len(outerScopes)+1)
	innerOuter = append(innerOuter, outerResultScope{sources: sources, unknown: unknown})
	innerOuter = append(innerOuter, outerScopes...)
	lookupIn := func(srcs []source, qualifier, column string) (int, string) {
		found, typ := 0, ""
		for _, s := range srcs {
			if !matches(s, qualifier) {
				continue
			}
			for i, c := range s.cols {
				if strings.EqualFold(c, column) {
					found++
					typ = s.types[i]
				}
			}
		}
		return found, typ
	}
	lookup := func(qualifier, column string) string {
		if qualifier == subqueryQualifier {
			return db.scalarSubqueryType(subqueries[column], ctes, innerOuter)
		}
		if qualifier == paramQualifier {
			// A placeholder bound to an integer is an integer operand:
			// price * ? with 2 is DECIMAL 25.00, as MySQL types it.
			types := ctes[paramTypesKey].types
			if i, err := strconv.Atoi(column); err == nil && i >= 0 && i < len(types) {
				return types[i]
			}
			return ""
		}
		if qualifier == "" && unknown {
			return ""
		}
		if found, typ := lookupIn(sources, qualifier, column); found > 0 {
			if found != 1 {
				return ""
			}
			return typ
		}
		for _, os := range outerScopes {
			if qualifier == "" && os.unknown {
				return ""
			}
			if found, typ := lookupIn(os.sources, qualifier, column); found > 0 {
				if found != 1 {
					return ""
				}
				return typ
			}
		}
		return ""
	}

	var out []string
	var nullAt []int
	slots := make([]int, 0, len(stmt.Columns))
	for _, expr := range stmt.Columns {
		slots = append(slots, len(out))
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		// @x := e has e's type, as in MySQL.
		for {
			u, ok := expr.(*query.UserVarAssign)
			if !ok {
				break
			}
			expr = u.Value
		}
		if nullTyped(expr) {
			nullAt = append(nullAt, len(out)) // NULL, IFNULL(NULL, NULL), MAX(NULL)
		}
		if typ, ok := nullOperandType(expr); ok {
			out = append(out, typ) // NULL + 1 is DOUBLE
			continue
		}
		if cast := query.JSONValueReturning(expr); cast != nil {
			expr = cast // JSON_VALUE(... RETURNING t) has type t
		}
		if d, ok := query.FixedDoubleDecimals(expr); ok {
			// PI() + 0 is 3.141593: PI()'s 6 decimals carry through.
			out = append(out, fmt.Sprintf("DOUBLE(53,%d)", d))
			continue
		}
		if typ, _, ok := sessionFunctionType(expr); ok {
			out = append(out, typ) // DATABASE() is VARCHAR(64)
			continue
		}
		if typ, ok := systemVariableDecl(expr); ok {
			out = append(out, typ) // @@autocommit is LONGLONG(1), nullable
			continue
		}
		switch e := expr.(type) {
		case *query.StarExpr:
			if e.Table == "" && !unknown {
				if types, ok := coalescedStarTypes(stmt, sources); ok {
					out = append(out, types...)
					continue
				}
			}
			for _, s := range sources {
				if matches(s, e.Table) {
					for i, typ := range s.types {
						if i < len(s.invisible) && s.invisible[i] {
							continue // not in SELECT * (INVISIBLE)
						}
						out = append(out, typ)
					}
				}
			}
		case *query.Identifier:
			out = append(out, lookup("", e.Name))
		case *query.QualifiedIdentifier:
			out = append(out, lookup(e.Table, e.Column))
		case *query.ColumnRef:
			if e.Column == "*" {
				return declaredResult{}
			}
			out = append(out, lookup(e.Table, e.Column))
		case *query.SubqueryExpr:
			// A scalar subquery has its single column's type, including
			// correlated references to enclosing scopes (#36).
			typ := ""
			if e.Query != nil && len(e.Query.Columns) == 1 {
				if inner := db.declaredResultInfoWithOuter(e.Query, []string{""}, ctes, innerOuter).types; len(inner) == 1 {
					typ = inner[0]
				}
			}
			out = append(out, typ)
		case *query.JSONPathExpr:
			if e.AsText {
				out = append(out, "LONGTEXT") // j->>'$.k' is a LONGTEXT, as in MySQL
			} else {
				out = append(out, jsonExtractDecl)
			}
		case *query.FunctionCall:
			if strings.EqualFold(e.Name, "JSON_EXTRACT") {
				out = append(out, jsonExtractDecl)
			} else if jsonResultFunctions[strings.ToUpper(e.Name)] {
				out = append(out, "JSON")
			} else if t, ok := spatialFunctionType(e); ok {
				out = append(out, t) // POINT(1, 2) is a GEOMETRY, ST_X a DOUBLE
			} else if minMaxOfJSONExtraction(e) {
				// MAX(j->'$.k') is JSON: its strings reach clients quoted.
				out = append(out, jsonExtractDecl)
			} else if typ, ok := minMaxColumnType(e, lookup); ok && len(stmt.GroupBy) == 0 && hintBase(strings.ToUpper(typ)) == "YEAR" && !strings.EqualFold(e.Name, "ANY_VALUE") {
				// Of a YEAR column without GROUP BY MySQL sends a YEAR
				// without ZEROFILL (0, not 0000); CTAS makes it a year.
				out = append(out, yearColumnAggDecl)
			} else if typ, ok := minMaxColumnType(e, lookup); ok && (len(stmt.GroupBy) > 0 || hintBase(strings.ToUpper(typ)) != "YEAR" || strings.EqualFold(e.Name, "ANY_VALUE")) {
				// MIN/MAX of a column has the column's type (a DATETIME
				// reached clients as a string). Of a YEAR column without
				// GROUP BY MySQL sends a YEAR without ZEROFILL (0, not
				// 0000): a plain number here. ANY_VALUE is no aggregate: a
				// temporary table stores an integer one as a BIGINT.
				if base := hintBase(strings.ToUpper(typ)); base == "ENUM" || base == "SET" {
					// MySQL keeps the ENUM/SET flag only for a grouped
					// MIN/MAX: without GROUP BY, or grouped by a sort for
					// GROUP_CONCAT, JSON_ARRAYAGG or a DISTINCT aggregate,
					// it is a CHAR(n), and ANY_VALUE a VARCHAR(n).
					hint := declaredHint(typ)
					if open := strings.IndexByte(hint, '('); open > 0 {
						switch {
						case strings.EqualFold(e.Name, "ANY_VALUE"):
							typ = "VARCHAR" + hint[open:]
						case len(stmt.GroupBy) == 0 || catalog.SortBasedAggregates(stmt):
							typ = "CHAR" + hint[open:]
						}
					}
				}
				if _, integer := integerColumnRank[hintBase(strings.ToUpper(typ))]; integer && strings.EqualFold(e.Name, "ANY_VALUE") && db.catalog.GroupsThroughTemporaryTable(stmt) {
					if strings.Contains(strings.ToUpper(typ), "UNSIGNED") {
						typ = "BIGINT UNSIGNED"
					} else {
						typ = "BIGINT"
					}
				}
				out = append(out, typ)
			} else if typ, ok := fixedFloatAggregateType(e, lookup); ok {
				out = append(out, typ)
			} else if strings.EqualFold(e.Name, "PI") && len(e.Args) == 0 {
				// PI() is a DOUBLE with 6 decimals: MySQL prints 3.141593.
				out = append(out, "DOUBLE(53,6)")
			} else if ret := db.catalog.StoredFunctionReturnType(e.Name); ret != "" {
				// A stored function's results have its RETURNS type.
				out = append(out, ret)
			} else if typ, ok := branchColumnType(expr, lookup); ok {
				// IF(c, d, NULL) is a DATE even when every value is NULL.
				out = append(out, typ)
			} else if typ, ok := mixedDateDatetimeType(expr, lookup); ok {
				// COALESCE(d, dt) of a DATE and a DATETIME is a DATETIME:
				// its DATE values read with a midnight time (widenSetOpDates).
				out = append(out, typ)
			} else if typ, ok := strToDateType(e); ok {
				// STR_TO_DATE's type comes from its format, NULL results
				// included (MySQL's DATE for '%Y-%m-%d').
				out = append(out, typ)
			} else if typ, ok := currentTimeFunctionType(e); ok {
				// NOW() is a DATETIME, CURDATE() a DATE, also with no rows
				// to read the kind from (a COM_STMT_PREPARE probe).
				out = append(out, typ)
			} else if dateArithmeticString(expr, lookup) {
				out = append(out, temporalStringDecl)
			} else if temporalExpr(expr, lookup) {
				out = append(out, temporalDeclFor(expr, lookup))
			} else if mixedTimeExtreme(e, lookup) {
				out = append(out, mixedTimeExtremeType(e, lookup))
			} else if typ, ok := stringBranchType(e, lookup); ok {
				out = append(out, typ) // IF(c, s, id): VARCHAR of the longest branch
			} else if typ, ok := stringFunctionType(e, lookup); ok {
				// CONCAT(v, c) is VARCHAR(13): CTAS columns and metadata.
				out = append(out, typ)
			} else if scale, ok := decimalScale(expr, lookup); ok {
				out = append(out, decimalType(expr, lookup, scale))
			} else if typ, ok := integerResultType(e, lookup); ok {
				if typ == yearAggDecl && db.catalog.GroupsThroughTemporaryTable(stmt) {
					// MySQL's temporary table makes MAX(YEAR(d)) a LONGLONG.
					typ = "BIGINT UNSIGNED"
				}
				if typ == intUnsignedDecl && yearCall(e) {
					typ = db.yearFunctionDecl(stmt)
				}
				if typ == intDecl && readsColumn(e) && db.storesInTemporaryTable(stmt) {
					if p, ok := decimalPrecision(e, lookup, 0); ok && p < 9 {
						// A temporary table stores MONTH(d) as an INT:
						// SELECT DISTINCT MONTH(d) sends a LONG.
						typ = "INT"
					}
				}
				out = append(out, typ) // LENGTH(s), JSON_LENGTH(j), ...
			} else if typ, ok := stringLiteralType(e); ok {
				out = append(out, typ) // IF(c, 'yes', 'no') is VARCHAR(3)
			} else {
				out = append(out, "")
			}
		case *query.CastExpr:
			// CAST(x AS DATE|DATETIME|TIME) has that type.
			switch t := strings.ToUpper(e.TypeName); t {
			case "DATE", "DATETIME", "TIME":
				if e.Length > 0 && t != "DATE" {
					t = fmt.Sprintf("%s(%d)", t, e.Length)
				}
				out = append(out, t)
			case "JSON":
				// CAST(x AS JSON) is JSON: clients get MySQL's canonical
				// text ([1, 2], not [1,2]).
				out = append(out, "JSON")
			case "BINARY":
				// CAST(x AS BINARY[(n)]) is a binary string (VARBINARY):
				// drivers read its bytes instead of decoding text.
				n := e.Length
				if n <= 0 {
					if l, ok := operandLength(e.Expr, lookup, 0); ok {
						n = l
						if !binaryOperand(e.Expr, lookup) {
							n *= 4 // utf8mb4 characters as bytes, as MySQL counts them
						}
					}
				}
				switch {
				case n > 0 && n <= 65535:
					out = append(out, fmt.Sprintf("VARBINARY(%d)", n))
				case n > 65535:
					out = append(out, "LONGBLOB")
				default:
					out = append(out, "BLOB")
				}
			case "CHAR", "NCHAR", "VARCHAR":
				// CAST(x AS CHAR[(n)]) is a VARCHAR of n characters, else of
				// x's display length (CAST(int_col AS CHAR) is VARCHAR(11)).
				n, known := e.Length, e.Length > 0
				if n <= 0 {
					if l, ok := operandLength(e.Expr, lookup, 0); ok {
						n, known = l, true // CONVERT(SPACE(NULL) USING utf8mb4) is VARCHAR(0)
					}
				}
				switch {
				case known && n <= maxVarcharChars:
					out = append(out, fmt.Sprintf("VARCHAR(%d)", n))
				case n > maxVarcharChars:
					out = append(out, longTextDecl(n)) // sent with its length; CTAS: ctasCastTextType
				default:
					out = append(out, "")
				}
			case "SIGNED", "UNSIGNED":
				// CAST AS UNSIGNED is BIGINT UNSIGNED (drivers read uint64).
				if strings.EqualFold(e.TypeName, "UNSIGNED") {
					out = append(out, "BIGINT UNSIGNED")
				} else {
					out = append(out, "BIGINT")
				}
			case "DOUBLE", "REAL":
				out = append(out, "DOUBLE") // also over no rows (was VARCHAR)
			case "FLOAT":
				// Single precision, written with six digits (123457000).
				if e.Length <= 24 {
					out = append(out, "FLOAT")
				} else {
					out = append(out, "DOUBLE")
				}
			default:
				if scale, ok := decimalScale(expr, lookup); ok {
					out = append(out, decimalType(expr, lookup, scale))
				} else {
					out = append(out, "")
				}
			}
		case *query.WindowExpr:
			// MAX(j->'$.k') OVER (...), LAG(j->'$.k') ... return the
			// extracted values: JSON whose strings reach clients quoted.
			switch strings.ToUpper(e.Function) {
			case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE", "LAG", "LEAD":
				if len(e.Args) > 0 && query.JSONOperandKind(e.Args[0]) == 2 {
					out = append(out, jsonExtractDecl)
					continue
				}
				// Of a FLOAT column: a FLOAT, written with six digits
				// (MAX(f) OVER () is 1e16, not 1.0000000272564224e16).
				if len(e.Args) > 0 {
					var typ string
					switch a := e.Args[0].(type) {
					case *query.Identifier:
						typ = lookup("", a.Name)
					case *query.QualifiedIdentifier:
						typ = lookup(a.Table, a.Column)
					}
					if typ != "" && declaredHint(typ) == "FLOAT" {
						out = append(out, typ)
						continue
					}
				}
				if typ, ok := windowValueColumnType(e, lookup); ok {
					out = append(out, typ)
					continue
				}
			}
			switch strings.ToUpper(e.Function) {
			case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "BIT_AND", "BIT_OR", "BIT_XOR":
				// MySQL's ranking functions and BIT_* are BIGINT UNSIGNED.
				out = append(out, "BIGINT UNSIGNED")
				continue
			case "COUNT":
				// COUNT(...) OVER (...) is BIGINT like the aggregate
				// (integerFunctionTypes), also with no rows to infer it
				// from: an empty result and every COM_STMT_PREPARE probe
				// typed it VARCHAR (#70).
				out = append(out, integerFunctionTypes["COUNT"])
				continue
			case "PERCENT_RANK", "CUME_DIST", "STD", "STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VARIANCE", "VAR_POP", "VAR_SAMP":
				// DOUBLE in MySQL, also without rows (a COM_STMT_PREPARE
				// probe typed them VARCHAR).
				out = append(out, "DOUBLE")
				continue
			}
			if scale, ok := decimalScale(expr, lookup); ok {
				out = append(out, decimalType(expr, lookup, scale))
			} else if typ, ok := integerResultType(expr, lookup); ok {
				out = append(out, typ)
			} else {
				out = append(out, "")
			}
		default:
			if typ, ok := branchColumnType(expr, lookup); ok {
				out = append(out, typ) // CASE WHEN ... THEN d END: d's type
			} else if typ, ok := mixedDateDatetimeType(expr, lookup); ok {
				out = append(out, typ) // CASE of a DATE and a DATETIME
			} else if d, ok := fixedFloatArithmeticDecimals(expr, lookup, 0); ok {
				out = append(out, fmt.Sprintf("DOUBLE(53,%d)", d))
			} else if dateArithmeticString(expr, lookup) {
				out = append(out, temporalStringDecl)
			} else if temporalExpr(expr, lookup) {
				out = append(out, temporalDeclFor(expr, lookup))
			} else if typ, ok := stringBranchType(expr, lookup); ok {
				out = append(out, typ) // CASE ... THEN s ELSE id END
			} else if scale, ok := decimalScale(expr, lookup); ok {
				out = append(out, decimalType(expr, lookup, scale))
			} else if typ, ok := integerResultType(expr, lookup); ok {
				if typ == intDecl && readsColumn(expr) && db.storesInTemporaryTable(stmt) {
					if p, ok := decimalPrecision(expr, lookup, 0); ok && p < 9 {
						typ = "INT" // SELECT DISTINCT MONTH(d) + 1 sends a LONG
					}
				}
				out = append(out, typ) // a = b, x IN (...), NOT x, ...
			} else if typ, ok := stringLiteralType(expr); ok {
				out = append(out, typ) // 'abc' is VARCHAR(3)
			} else {
				out = append(out, "")
			}
		}
	}
	if len(out) != len(columns) {
		return declaredResult{}
	}
	for i, typ := range out {
		if typ == informationSchemaNullType {
			out[i] = "" // SELECT SQL_PATH FROM information_schema.SCHEMATA
			nullAt = append(nullAt, i)
		}
	}
	var nulls []bool
	for _, i := range nullAt {
		if nulls == nil {
			nulls = make([]bool, len(out))
		}
		nulls[i] = true
	}
	var lengths []int
	var holders []string
	for j, expr := range stmt.Columns {
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		if _, star := expr.(*query.StarExpr); star || j >= len(slots) || slots[j] >= len(out) {
			continue
		}
		if w, ok := expr.(*query.WindowExpr); ok {
			if h := windowValueHolderType(w, lookup); h != "" {
				if holders == nil {
					holders = make([]string, len(out))
				}
				holders[slots[j]] = h
			}
		}
		n, ok := integerDisplayLength(expr, lookup)
		if !ok {
			n, ok = derivedColumnLength(expr, sources, matches)
		}
		if ok {
			if lengths == nil {
				lengths = make([]int, len(out))
			}
			lengths[slots[j]] = n
		}
	}
	return declaredResult{types: out, nulls: nulls, slots: slots, lengths: lengths, holders: holders}
}

// windowValueHolderType is the type MySQL's prepare response gives a
// window function returning a value of its integer or YEAR column
// argument: the column's own type (FIRST_VALUE(tinyint_col) is a TINY,
// LAG(int_col) a LONG), where the executed result reads the window's
// temporary table field, an INT or BIGINT (windowValueColumnType); ""
// for other items.
func windowValueHolderType(e *query.WindowExpr, lookup func(qualifier, column string) string) string {
	switch strings.ToUpper(e.Function) {
	case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE":
		if len(e.Args) != 1 {
			return ""
		}
	case "NTH_VALUE", "LAG", "LEAD":
		if len(e.Args) < 1 || len(e.Args) > 3 {
			return ""
		}
		if len(e.Args) == 3 {
			if _, null := e.Args[2].(*query.NullLiteral); !null {
				return ""
			}
		}
	default:
		return ""
	}
	var typ string
	switch a := e.Args[0].(type) {
	case *query.Identifier:
		typ = lookup("", a.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(a.Table, a.Column)
	}
	upper := strings.ToUpper(strings.TrimSpace(typ))
	if upper == "" || strings.HasPrefix(upper, "\x00") || strings.Contains(upper, "ZEROFILL") {
		return ""
	}
	unsigned := ""
	if strings.Contains(upper, "UNSIGNED") {
		unsigned = " UNSIGNED"
	}
	switch hintBase(upper) {
	case "TINYINT", "BOOLEAN", "BOOL":
		return "TINYINT" + unsigned
	case "SMALLINT":
		return "SMALLINT" + unsigned
	case "MEDIUMINT":
		return "MEDIUMINT" + unsigned
	case "INT", "INTEGER":
		return "INT" + unsigned
	case "YEAR":
		return "YEAR"
	}
	return ""
}

// branchColumnType is the type of IF/IFNULL/COALESCE/NULLIF/CASE whose
// value branches are all columns of one temporal, ENUM or SET type: the
// temporal type itself (so a column of NULLs keeps it, as in MySQL) and
// VARCHAR of the display length for ENUM/SET (MySQL returns their text).
func branchColumnType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	branches, ok := valueBranches(e)
	if c, isCase := e.(*query.CaseExpr); isCase && c.Else == nil {
		branches, ok = nil, true // a missing ELSE is NULL: the results' type
		for _, w := range c.Whens {
			if _, isNull := w.Result.(*query.NullLiteral); !isNull {
				branches = append(branches, w.Result)
			}
		}
	}
	if !ok || len(branches) == 0 {
		return "", false
	}
	typ := ""
	spatial := true // IFNULL(point_col, geometry_col) is a GEOMETRY
	integers := true
	widest := ""
	for _, b := range branches {
		var t string
		switch x := b.(type) {
		case *query.Identifier:
			t = lookup("", x.Name)
		case *query.QualifiedIdentifier:
			t = lookup(x.Table, x.Column)
		default:
			return "", false
		}
		spatial = spatial && declaredHint(t) == "GEOMETRY"
		if t == "" {
			return "", false
		}
		if w, ok := widerIntegerColumn(widest, t); ok && integers {
			widest = w
		} else {
			integers = false
		}
		if typ != "" && !strings.EqualFold(t, typ) && !spatial {
			typ = "\x00mixed"
			continue
		}
		if typ == "" {
			typ = t
		}
	}
	if spatial {
		return "GEOMETRY", true
	}
	if fc, ok := e.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "IFNULL") {
		integers = false // IFNULL aggregates integer types itself (IFNULL(b, b) is a TINYINT)
	}
	if integers && widest != "" {
		// IF(c, i, t) of an INT and a TINYINT is an INT, as MySQL
		// aggregates them (it was BIGINT). Narrower ones are INT too:
		// MySQL's metadata says TINY, but CREATE TABLE ... AS SELECT
		// makes a function's integer column int.
		switch hintBase(widest) {
		case "TINYINT", "SMALLINT", "MEDIUMINT":
			widest = strings.Replace(widest, hintBase(widest), "INT", 1)
		}
		return widest, true
	}
	if typ == "\x00mixed" {
		return "", false
	}
	upper := strings.ToUpper(strings.TrimSpace(typ))
	nullif, extreme := false, false
	if fc, ok := e.(*query.FunctionCall); ok {
		nullif = strings.EqualFold(fc.Name, "NULLIF")
		extreme = strings.EqualFold(fc.Name, "GREATEST") || strings.EqualFold(fc.Name, "LEAST")
	}
	switch hintBase(upper) {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		if nullif {
			// NULLIF of a temporal column is a string in MySQL, as long
			// as the value's text.
			kind, fsp := temporalKindFSP(upper)
			n := map[string]int{"DATE": 10, "DATETIME": 19, "TIME": 10}[kind]
			if fsp > 0 {
				n += fsp + 1
			}
			return fmt.Sprintf("VARCHAR(%d)", n), true
		}
		return upper, true
	case "ENUM", "SET":
		hint := declaredHint(typ)
		if open := strings.IndexByte(hint, '('); open > 0 {
			// MySQL's metadata says CHAR, ENUM or SET, but CREATE TABLE
			// ... AS SELECT makes the column a VARCHAR(n).
			return "VARCHAR" + hint[open:], true
		}
	case "VARCHAR":
		return upper, true // NULLIF(name, 'x') is the column's VARCHAR(n)
	case "CHAR":
		// IF(c, code, NULL) of a CHAR(5) is a VARCHAR(5) in CREATE TABLE
		// ... AS SELECT (MySQL's metadata says CHAR).
		return "VARCHAR" + strings.TrimPrefix(upper, "CHAR"), true
	case "BINARY", "VARBINARY":
		return "VARBINARY" + strings.TrimPrefix(strings.TrimPrefix(upper, "VAR"), "BINARY"), true
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT":
		// IF(c, body, NULL) is a LONGTEXT, sent with the TEXT type's
		// length (a TEXT's 65,535 characters: 1,048,560 in utf8mb4
		// results, as MySQL sends it).
		if n, ok := declaredStringLength(upper); ok {
			return longTextDecl(n), true
		}
		return "LONGTEXT", true
	case "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
		return "LONGBLOB", true
	case "JSON":
		if !extreme {
			return upper, true // IF(c, j, NULL) is JSON; GREATEST(j, j) a string
		}
	case "FLOAT", "YEAR":
		// IFNULL(f, f2) is a FLOAT printed with its six digits (it was a DOUBLE: 1.100000023841858), YEAR stays
		// so. (BIT branches MySQL describes as BIT but sends as decimal
		// text, which the BIT type's bytes would not be.)
		return upper, true
	}
	return "", false
}

// widerIntegerColumn is the wider of the integer column types have and t
// of one signedness (have "" for none), as MySQL aggregates IF/CASE/
// COALESCE branches; ok is false when t is no integer type or the
// signedness differs.
func widerIntegerColumn(have, t string) (string, bool) {
	rank := map[string]int{"TINYINT": 1, "SMALLINT": 2, "MEDIUMINT": 3, "INT": 4, "INTEGER": 4, "BIGINT": 5}
	upper := strings.ToUpper(strings.TrimSpace(t))
	r, ok := rank[hintBase(upper)]
	if !ok || strings.Contains(upper, "ZEROFILL") || upper == "TINYINT(1)" {
		return "", false
	}
	unsigned := strings.Contains(upper, "UNSIGNED")
	norm := hintBase(upper)
	if norm == "INTEGER" {
		norm = "INT"
	}
	if unsigned {
		norm += " UNSIGNED"
	}
	if have == "" {
		return norm, true
	}
	if strings.Contains(have, "UNSIGNED") != unsigned {
		// Signed next to unsigned merges by field type, signed, as MySQL
		// does up to INT (IF(c, tinyint_col, int_unsigned_col) is int);
		// BIGINT UNSIGNED next to a signed type is a DECIMAL.
		hb := hintBase(have)
		if hb == "INTEGER" {
			hb = "INT"
		}
		if rank[hb] == 5 || r == 5 {
			return "", false
		}
		if rank[hb] >= r {
			return hb, true
		}
		return hintBase(norm), true
	}
	if rank[hintBase(have)] >= r {
		return have, true
	}
	return norm, true
}

// declaredHint returns the type hint for a declared type that values are
// reported as (with its fractional-second precision, e.g. DATETIME(6)), or
// "" when values keep the hint of their Go type.
func declaredHint(sqlType string) string {
	if h, ok := integerDeclHint(sqlType); ok {
		return h
	}
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	switch hintBase(upper) {
	case "DATE", "JSON":
		return hintBase(upper)
	case "BIGINT":
		// BIGINT UNSIGNED values past 2^63 are uint64s: without the
		// UNSIGNED flag the binary protocol sent 18446744073709551615 as
		// -1 (and as a double when a NULL left the column untyped).
		if strings.Contains(upper, "UNSIGNED") {
			return "BIGINT UNSIGNED"
		}
		return "BIGINT" // also when every value is NULL (it was VARCHAR)
	case "TINYBLOB", "MEDIUMBLOB", "LONGBLOB":
		if plainLongText(upper) != upper {
			return upper // LONGBLOB(n) of a binary string function: sent with its length
		}
		return hintBase(upper) // sent with their byte limits, as MySQL does
	case "BINARY", "VARBINARY":
		// MySQL's (VAR)STRING type with the binary character set and n
		// bytes (VARBINARY(4) was described as a BLOB).
		if n, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.SplitN(upper, "(", 2)[len(strings.SplitN(upper, "(", 2))-1], ")"))); err == nil && strings.Contains(upper, "(") {
			return fmt.Sprintf("%s(%d)", hintBase(upper), n)
		}
		if hintBase(upper) == "BINARY" {
			return "BINARY(1)"
		}
		return "BLOB"
	case "BLOB":
		// Binary strings: the protocol sends them with the binary
		// character set, so drivers return bytes instead of decoding
		// them as UTF-8, and mysqldump --hex-blob writes them as 0x...
		return "BLOB"
	case "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING",
		"MULTIPOLYGON", "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		// Spatial values: binary strings MySQL sends as its GEOMETRY type.
		return "GEOMETRY"
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		// Sent as NEWDECIMAL with the column's scale ("2.50"), as MySQL
		// does; clients and ORMs read DECIMAL as exact strings.
		p, s := int64(10), int64(0)
		if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open > 0 && end > open {
			parts := strings.Split(upper[open+1:end], ",")
			if n, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64); err == nil {
				p = n
			}
			if len(parts) > 1 {
				if n, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64); err == nil {
					s = n
				}
			}
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", p, s)
	case "DATETIME", "TIMESTAMP", "TIME":
		return upper
	case "YEAR":
		return "YEAR" // MySQL sends YEAR zero-filled to four digits: 0000
	case "VARCHAR", "CHAR", "NVARCHAR", "NCHAR", "CHARACTER":
		// Character columns are declared with their length, as MySQL
		// sends them (Connector/J's getPrecision was 21845 for every one).
		n := int64(1)
		if base := hintBase(upper); base == "VARCHAR" || base == "NVARCHAR" {
			n = 255
		}
		if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open > 0 && end > open {
			if v, err := strconv.ParseInt(strings.TrimSpace(upper[open+1:end]), 10, 64); err == nil && v >= 0 {
				n = v
			}
		}
		if base := hintBase(upper); base == "VARCHAR" || base == "NVARCHAR" {
			return fmt.Sprintf("VARCHAR(%d)", n)
		}
		return fmt.Sprintf("CHAR(%d)", n)
	case "TINYTEXT", "MEDIUMTEXT", "LONGTEXT":
		if plainLongText(upper) != upper {
			return upper // LONGTEXT(n), longTextDecl: sent with its length
		}
		return hintBase(upper)
	case "TEXT":
		return "DECLTEXT" // a declared TEXT column (protocol: BLOB type, text charset)
	case "ENUM", "SET":
		// The display length: an ENUM's longest member, a SET's members
		// joined by commas (its longest value).
		longest, total := 1, 0
		if open, end := strings.IndexByte(sqlType, '('), strings.LastIndexByte(sqlType, ')'); open > 0 && end > open {
			members := strings.Split(sqlType[open+1:end], ",")
			for _, member := range members {
				n := utf8.RuneCountInString(strings.Trim(strings.TrimSpace(member), "'"))
				if n > longest {
					longest = n
				}
				total += n
			}
			total += len(members) - 1
		}
		if hintBase(upper) == "SET" && total > 0 {
			longest = total
		}
		return fmt.Sprintf("%s(%d)", hintBase(upper), longest)
	case "FLOAT", "DOUBLE", "REAL":
		// FLOAT(M,D)/DOUBLE(M,D): fixed decimals, which text results write
		// out as MySQL does (Dolibarr's double(24,8) prices).
		if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open > 0 && end > open && strings.Contains(upper[open:end], ",") {
			base := "DOUBLE"
			if hintBase(upper) == "FLOAT" {
				base = "FLOAT"
			}
			return base + strings.ReplaceAll(upper[open:end+1], " ", "")
		}
		// A DOUBLE column is DOUBLE whatever its values: a column of NULLs
		// was typed VARCHAR. A single-precision FLOAT (FLOAT, FLOAT(p)
		// with p <= 24) is MySQL's FLOAT: text results write its values
		// with six significant digits, binary ones as 4-byte floats.
		if hintBase(upper) == "FLOAT" {
			if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open < 0 || end < open {
				return "FLOAT"
			} else if p, err := strconv.Atoi(strings.TrimSpace(upper[open+1 : end])); err == nil && p <= 24 {
				return "FLOAT"
			}
		}
		return "DOUBLE"
	case "BIT":
		// Sent as MySQL's BIT type with the value's bytes (b'1' is
		// "\x01"): JDBC reads BIT(1) as a Boolean. As an integer 0 it was
		// truthy to Clojure, so Metabase took every user created through
		// its API for a superuser and made them an administrator.
		bits := int64(1)
		if open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')'); open > 0 && end > open {
			if n, err := strconv.ParseInt(strings.TrimSpace(upper[open+1:end]), 10, 64); err == nil && n >= 1 && n <= 64 {
				bits = n
			}
		}
		return fmt.Sprintf("BIT(%d)", bits)
	case "TINYINT", "BOOL", "BOOLEAN", "SMALLINT", "MEDIUMINT", "INT", "INTEGER":
		// MySQL sends INT columns as LONG (and so on): with LONGLONG,
		// clients that read BIGINT as strings (mysql2's bigNumberStrings,
		// TypeORM's default) returned "20" for an INT column. Values keep
		// the engine's 64-bit range, so the hint applies only when every
		// value fits (valueFitsHint). UNSIGNED columns are sent with the
		// UNSIGNED flag (they went as LONGLONG, so mysql2 returned an INT
		// UNSIGNED value of 7 as the string "7").
		unsigned := ""
		if strings.Contains(upper, "UNSIGNED") {
			unsigned = " UNSIGNED"
		}
		switch hintBase(upper) {
		case "TINYINT", "BOOL", "BOOLEAN":
			// BOOLEAN is TINYINT(1), declared with length 1 as in MySQL:
			// Connector/J reads it as a Boolean (tinyInt1isBit).
			if hintBase(upper) != "TINYINT" || strings.HasPrefix(upper, "TINYINT(1)") {
				return "TINYINT(1)" + unsigned
			}
			return "TINYINT" + unsigned
		case "SMALLINT":
			return "SMALLINT" + unsigned
		case "MEDIUMINT":
			return "MEDIUMINT" + unsigned // MySQL's INT24 type
		}
		return "INT" + unsigned
	}
	return ""
}

// intHintRange is the range of the integer hints declaredHint returns.
var intHintRange = map[string][2]int64{
	"TINYINT":   {math.MinInt8, math.MaxInt8},
	"SMALLINT":  {math.MinInt16, math.MaxInt16},
	"MEDIUMINT": {-1 << 23, 1<<23 - 1},
	"INT":       {math.MinInt32, math.MaxInt32},
	"YEAR":      {0, 2155},
}

// hintBase strips a type's parameters: DATETIME(6) -> DATETIME.
func hintBase(hint string) string {
	if i := strings.IndexAny(hint, "( "); i >= 0 {
		return hint[:i]
	}
	return hint
}

// valueFitsHint reports whether a non-NULL value has the form of hint.
func valueFitsHint(v interface{}, hint string) bool {
	if strings.HasPrefix(hint, "BIGINT(") { // a system variable's BIGINT(n) [UNSIGNED]
		hint = "BIGINT" + strings.TrimPrefix(hint[strings.IndexByte(hint, ')')+1:], "")
	}
	if hint == "BIGINT" {
		switch v.(type) {
		case int64, int, int32, bool:
			return true
		}
		return false
	}
	if hint == "BIGINT UNSIGNED" {
		switch x := v.(type) {
		case uint64:
			return true
		case int64:
			return x >= 0
		case int:
			return x >= 0
		}
		return false
	}
	unsigned := strings.HasSuffix(hint, " UNSIGNED")
	hint = hintBase(hint)
	if r, ok := intHintRange[hint]; ok {
		if unsigned {
			r = [2]int64{0, 2*r[1] + 1}
		}
		switch x := v.(type) {
		case int64:
			return x >= r[0] && x <= r[1]
		case int:
			return int64(x) >= r[0] && int64(x) <= r[1]
		case bool:
			return true
		}
		return false
	}
	switch hint {
	case "VARCHAR", "CHAR", "DECLTEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET":
		switch v.(type) {
		case string, interface{ String() string }:
			return true
		}
		return false
	}
	if hint == "DOUBLE" || hint == "FLOAT" {
		switch v.(type) {
		case float64, int64, int:
			return true
		}
		return false
	}
	if hint == "BIT" {
		switch v.(type) {
		case int64, int, bool, uint64:
			return true
		}
		return false
	}
	if hint == "BLOB" || hint == "TINYBLOB" || hint == "MEDIUMBLOB" || hint == "LONGBLOB" || hint == "BINARY" || hint == "VARBINARY" || hint == "GEOMETRY" {
		switch v.(type) {
		case string, []byte, interface{ String() string }:
			return true
		}
		return false
	}
	if hint == "DECIMAL" {
		switch x := v.(type) {
		case int64, float64, query.Decimal, uint64, bool: // a predicate's 1/0: IFNULL(a > 0, 2.5)
			return true
		case string:
			_, err := strconv.ParseFloat(x, 64)
			return err == nil
		}
		return false
	}
	if hint == "JSON" {
		// JSON columns hold JSON text; JSON functions also return
		// documents, arrays and scalars as Go values.
		switch x := v.(type) {
		case map[string]interface{}, []interface{}, int64, uint64, float64, bool, query.JSONText:
			return true
		case string:
			return true
		case interface{ String() string }:
			return json.Valid([]byte(x.String()))
		}
		return false
	}
	if _, ok := v.(time.Time); ok {
		return hint != "TIME"
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case interface{ String() string }: // catalog.StringBox from scans
		s = x.String()
	default:
		return false
	}
	switch hint {
	case "DATE":
		return isDateText(s)
	case "DATETIME", "TIMESTAMP":
		if isDateText(s) {
			return true
		}
		return len(s) >= 19 && isDateText(s[:10]) && (s[10] == ' ' || s[10] == 'T') && isClockText(s[11:])
	case "TIME":
		s = strings.TrimPrefix(s, "-")
		i := strings.IndexByte(s, ':')
		return i >= 1 && i <= 3 && allDigits(s[:i]) && isClockText("00"+s[i:])
	case "JSON":
		return json.Valid([]byte(s))
	}
	return false
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return s != ""
}

// isDateText reports whether s is YYYY-MM-DD.
func isDateText(s string) bool {
	return len(s) == 10 && allDigits(s[:4]) && s[4] == '-' && allDigits(s[5:7]) && s[7] == '-' && allDigits(s[8:])
}

// isClockText reports whether s is HH:MM:SS with an optional fraction.
func isClockText(s string) bool {
	if len(s) < 8 || !allDigits(s[:2]) || s[2] != ':' || !allDigits(s[3:5]) || s[5] != ':' || !allDigits(s[6:8]) {
		return false
	}
	rest := s[8:]
	return rest == "" || (rest[0] == '.' && allDigits(rest[1:]))
}

// limitArgsAsIntegers returns args with a LIMIT or OFFSET placeholder's
// argument converted to an integer when it is an integer in text form.
// Drivers that send every parameter as a string (Node's mysql2 execute)
// failed with "LIMIT must be a non-negative integer". args is copied, not
// changed.
func limitArgsAsIntegers(stmt *query.SelectStmt, args []interface{}) []interface{} {
	copied := false
	for _, bound := range []query.Expression{stmt.Limit, stmt.Offset} {
		ph, ok := bound.(*query.PlaceholderExpr)
		if !ok || ph.Index < 0 || ph.Index >= len(args) {
			continue
		}
		text, ok := args[ph.Index].(string)
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64)
		if err != nil {
			continue
		}
		if !copied {
			args = append([]interface{}(nil), args...)
			copied = true
		}
		args[ph.Index] = n
	}
	return args
}

// PrepareColumns returns an empty result with the columns (and type hints)
// sql would return, for a MySQL COM_STMT_PREPARE, whose parameters are not
// known yet. The statement runs with NULL parameters and, for a SELECT,
// with LIMIT 0 and no OFFSET, so a table scan reads nothing. It used to run
// the query with NULL parameters as written: LIMIT ? failed ("LIMIT must
// be a non-negative integer", so every prepared paginated query failed)
// and WHERE id = ? scanned the whole table on every prepare.
func (db *DB) PrepareColumns(ctx context.Context, sql string, numParams int) (rows *Rows, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("internal error in PrepareColumns: %v", r)
			db.recordRecoveredPanic("PrepareColumns", r, debug.Stack())
		}
	}()
	args := make([]interface{}, numParams)
	ctx = context.WithValue(ctx, prepareProbeKey{}, true)
	runCtx, stmt, _, release, err := db.runStatement(ctx, "Query", sql, args...)
	if err != nil {
		return nil, err
	}
	defer release()
	if sel, ok := stmt.(*query.SelectStmt); ok && sel.Locking == nil {
		probe := *sel
		probe.Limit = &query.NumberLiteral{Value: 0, Raw: "0"}
		probe.Offset = nil
		if probe.From == nil && len(probe.Joins) == 0 && probe.Where == nil && len(probe.GroupBy) == 0 && probe.Having == nil {
			// A SELECT without FROM evaluates its items despite LIMIT 0;
			// WHERE FALSE keeps a value that fails only when it runs
			// (QUOTE(X'E282'), 3854) from failing the prepare, which
			// MySQL's prepare does not evaluate.
			probe.Where = &query.BooleanLiteral{Value: false}
		}
		stmt = &probe
	}
	rows, err = db.query(runCtx, sql, stmt, args)
	if err != nil && numParams > 0 {
		// A NULL parameter is not valid everywhere: a derived table's own
		// LIMIT ? (Mattermost's post queries) failed the prepare with
		// "LIMIT must be a non-negative integer". Only the columns are
		// needed, so the probe runs again with zeros.
		zeros := make([]interface{}, numParams)
		for i := range zeros {
			zeros[i] = int64(0)
		}
		if retry, retryErr := db.query(runCtx, sql, stmt, zeros); retryErr == nil {
			retry.prepareProbe = true
			return retry, nil
		}
	}
	if rows != nil {
		rows.prepareProbe = true
	}
	return rows, err
}

// prepareProbeKey marks the context of a PrepareColumns probe: functions
// with side effects (GET_LOCK) are not run.
type prepareProbeKey struct{}

func isPrepareProbe(ctx context.Context) bool {
	v, _ := ctx.Value(prepareProbeKey{}).(bool)
	return v
}

// MySQL's DECIMAL arithmetic is exact and its results have a scale:
// 0.1 + 0.2 is 0.3, SUM over a DECIMAL(10,2) column 30.50. Values are
// floats here, so 0.1 + 0.2 printed 0.30000000000000004. decimalScale
// derives the scale MySQL gives an expression with a DECIMAL operand (a
// literal with a decimal point or a DECIMAL column), and the protocol then
// sends it as NEWDECIMAL with that scale, which also drops the float
// noise. Expressions of integers alone keep their types.
func decimalScale(expr query.Expression, lookup func(qualifier, column string) string) (int, bool) {
	scale, kind := scaleOf(expr, lookup, 0)
	return scale, kind == scaleDecimal
}

type scaleKind int

const (
	scaleUnknown scaleKind = iota
	scaleInteger
	scaleDecimal
)

const maxDecimalScale = 30

func scaleOf(expr query.Expression, lookup func(qualifier, column string) string, depth int) (int, scaleKind) {
	if depth > 32 {
		return 0, scaleUnknown
	}
	if s, ok := sameScaleBranches(expr, lookup, depth); ok {
		return s, scaleDecimal
	}
	if fc, ok := expr.(*query.FunctionCall); ok && (mixedTemporalExtremeDecl(fc, lookup) || mixedTimeExtreme(fc, lookup)) {
		return 0, scaleUnknown // a string, a DOUBLE in arithmetic
	}
	switch c := expr.(type) {
	case *query.FunctionCall, *query.CaseExpr:
		// A temporal expression is its number, with its fractional
		// digits: CURDATE() / 2 is the DECIMAL 10120612.0000, NOW(3) * 1
		// has scale 3, as a DATE or DATETIME column does.
		if t := staticTemporalType(expr, lookup, 0); t != "" {
			return declaredScale(t)
		}
	case *query.CastExpr:
		switch strings.ToUpper(c.TypeName) {
		case "DATE":
			if !c.Array {
				return 0, scaleInteger // CAST(s AS DATE) / 2 has scale 4
			}
		case "DATETIME", "TIME", "TIMESTAMP":
			if !c.Array && c.Length > 0 {
				return c.Length, scaleDecimal
			} else if !c.Array {
				return 0, scaleInteger
			}
		}
	}
	switch e := expr.(type) {
	case *query.AliasExpr:
		return scaleOf(e.Expr, lookup, depth+1)
	case *query.NumberLiteral:
		raw := e.Raw
		if strings.ContainsAny(raw, "eE") {
			return 0, scaleUnknown
		}
		if unsignedLiteral(raw) {
			return 0, scaleInteger // BIGINT UNSIGNED
		}
		if query.BigIntegerLiteral(raw) {
			return 0, scaleDecimal // DECIMAL(n,0), as MySQL reads it
		}
		if i := strings.IndexByte(raw, '.'); i >= 0 {
			return len(raw) - i - 1, scaleDecimal
		}
		if raw != "" {
			return 0, scaleInteger
		}
	case *query.StringLiteral:
		if e.Hex {
			return 0, scaleInteger // 0x41 in arithmetic: 1 / 0x41 is 0.0154
		}
	case *query.Identifier:
		return declaredScale(lookup("", e.Name))
	case *query.QualifiedIdentifier:
		return declaredScale(lookup(e.Table, e.Column))
	case *query.UnaryExpr:
		if e.Operator == query.TokenMinus || e.Operator == query.TokenPlus {
			if query.UserDecimalOperand(e.Expr) {
				return maxDecimalScale, scaleDecimal
			}
			return scaleOf(e.Expr, lookup, depth+1)
		}
		if e.Operator == query.TokenNot || e.Operator == query.TokenBitNot {
			return 0, scaleInteger // ~0 is BIGINT UNSIGNED: COALESCE(~0, 1.5) has scale 1
		}
	case *query.BooleanLiteral, *query.InExpr, *query.LikeExpr, *query.BetweenExpr,
		*query.IsNullExpr, *query.ExistsExpr:
		// Conditions are integers (0/1): AVG(status = 'done') is a
		// DECIMAL with scale 4, 0.3333, not a float.
		return 0, scaleInteger
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenLte, query.TokenGt,
			query.TokenGte, query.TokenNullSafeEq, query.TokenAnd, query.TokenOr,
			query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor, query.TokenShiftLeft, query.TokenShiftRight:
			// Bit operators are BIGINT UNSIGNED: (5 & 7) / 2 is the
			// DECIMAL 2.5000, (5 | 0) * 1.5 the DECIMAL 7.5.
			return 0, scaleInteger
		}
		if stringBranchesOperand(e.Left, lookup) || stringBranchesOperand(e.Right, lookup) {
			return 0, scaleUnknown // a DOUBLE: IF(1, 2, 0x41) * 1.5 is 3
		}
		// An IF/CASE operand counts with its widest branch's scale, as
		// MySQL types it: IF(vip, price, 0) * qty is a DECIMAL with
		// price's scale (21.00, 0.00), not each row's branch.
		ls, lk := aggregateArgScale(e.Left, lookup, depth+1)
		rs, rk := aggregateArgScale(e.Right, lookup, depth+1)
		// A DECIMAL user variable has 30 decimals as an operand
		// (query.UserDecimalOperand).
		if query.UserDecimalOperand(e.Left) {
			ls, lk = maxDecimalScale, scaleDecimal
		}
		if query.UserDecimalOperand(e.Right) {
			rs, rk = maxDecimalScale, scaleDecimal
		}
		if lk == scaleUnknown || rk == scaleUnknown {
			return 0, scaleUnknown
		}
		kind := scaleInteger
		if lk == scaleDecimal || rk == scaleDecimal {
			kind = scaleDecimal
		}
		switch e.Operator {
		case query.TokenPlus, query.TokenMinus, query.TokenPercent:
			// a % b of DECIMALs has the larger scale, as + and - do.
			if rs > ls {
				ls = rs
			}
			return ls, kind
		case query.TokenStar:
			return min(ls+rs, maxDecimalScale), kind
		case query.TokenSlash:
			// Division is DECIMAL even of integers (7 / 2 = 3.5000):
			// the dividend's scale plus div_precision_increment (4).
			return min(ls+catalog.DivPrecisionIncrement(), maxDecimalScale), scaleDecimal
		}
	case *query.SubqueryExpr:
		// (SELECT SUM(v) FROM t) + 1 has the subquery column's scale.
		return declaredScale(lookup(subqueryQualifier, fmt.Sprintf("%p", e)))
	case *query.PlaceholderExpr:
		return declaredScale(lookup(paramQualifier, strconv.Itoa(e.Index)))
	case *query.WindowExpr:
		if s, k, ok := groupedAggregateWindowScale(e, lookup, depth); ok {
			return s, k
		}
		return scaleOf(&query.FunctionCall{Name: e.Function, Args: e.Args}, lookup, depth+1)
	case *query.CastExpr:
		if strings.EqualFold(e.TypeName, "DECIMAL") || strings.EqualFold(e.TypeName, "NUMERIC") {
			if e.Scale >= 0 {
				return e.Scale, scaleDecimal
			}
			return 0, scaleDecimal
		}
		if t := strings.ToUpper(strings.TrimSpace(e.TypeName)); !e.Array && (strings.HasPrefix(t, "SIGNED") || strings.HasPrefix(t, "UNSIGNED")) {
			return 0, scaleInteger // CAST(7 AS SIGNED) / 2 is 3.5000
		}
	case *query.FunctionCall:
		name := strings.ToUpper(e.Name)
		if _, integer := integerFunctionTypes[name]; integer && name != "COUNT" {
			// LENGTH(s), MONTH(d), ...: AVG(LENGTH(s)) is a DECIMAL with
			// scale 4 (0.6667), as AVG of an integer column.
			return 0, scaleInteger
		}
		switch name {
		case "SUM":
			// SUM of integers or decimals is a DECIMAL (MySQL), with
			// DISTINCT too.
			if len(e.Args) == 1 {
				if s, k := aggregateArgScale(e.Args[0], lookup, depth+1); k != scaleUnknown {
					return s, scaleDecimal
				}
			}
		case "MIN", "MAX", "ABS", "ANY_VALUE", "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
			if len(e.Args) >= 1 && name != "MIN" && name != "MAX" && name != "ABS" && name != "ANY_VALUE" {
				if s, k := scaleOf(e.Args[0], lookup, depth+1); k == scaleDecimal {
					return s, k
				}
				break
			}
			if len(e.Args) == 1 && name == "ABS" && query.UserDecimalOperand(e.Args[0]) {
				return maxDecimalScale, scaleDecimal
			}
			if len(e.Args) == 1 {
				if s, k := aggregateArgScale(e.Args[0], lookup, depth+1); k == scaleDecimal {
					return s, k
				} else if k == scaleInteger {
					// ABS(3) + d has d's scale (8.370000...), as an
					// integer operand gives it, and MAX(n) / 2 is the
					// DECIMAL 1.5000.
					return 0, scaleInteger
				}
			}
		case "NULLIF":
			// NULLIF(x, y) has x's type.
			if len(e.Args) == 2 {
				if s, k := scaleOf(e.Args[0], lookup, depth+1); k == scaleDecimal {
					return s, k
				}
			}
		case "AVG":
			if len(e.Args) == 1 {
				if s, k := aggregateArgScale(e.Args[0], lookup, depth+1); k != scaleUnknown {
					return min(s+catalog.DivPrecisionIncrement(), maxDecimalScale), scaleDecimal
				}
			}
		case "UNIX_TIMESTAMP":
			// UNIX_TIMESTAMP of a DATETIME(n)/TIMESTAMP(n) column is a
			// DECIMAL with n decimals (1704067200.500); it was a double,
			// which binary results printed as 1.7040672005e+09.
			if len(e.Args) == 1 {
				var typ string
				switch a := e.Args[0].(type) {
				case *query.Identifier:
					typ = lookup("", a.Name)
				case *query.QualifiedIdentifier:
					typ = lookup(a.Table, a.Column)
				case *query.StringLiteral:
					// A constant: the fraction it is written with, or six
					// decimals for text that is no date-time (MySQL).
					if !a.Hex {
						if s := catalog.UnixTimestampScale(a.Value); s > 0 {
							return s, scaleDecimal
						}
						return 0, scaleInteger
					}
				case *query.NumberLiteral:
					if i := strings.IndexByte(a.Raw, '.'); i >= 0 && !strings.ContainsAny(a.Raw, "eExX") {
						if s := min(len(a.Raw)-i-1, 6); s > 0 {
							return s, scaleDecimal
						}
					}
					if strings.ContainsAny(a.Raw, "eE") && !strings.HasPrefix(strings.ToLower(a.Raw), "0x") {
						return 6, scaleDecimal // a DOUBLE: UNIX_TIMESTAMP(1e3) is 0.000000
					}
					return 0, scaleInteger
				case *query.CastExpr:
					switch strings.ToUpper(a.TypeName) {
					case "DATETIME", "TIMESTAMP", "TIME":
						if a.Length > 0 && a.Length <= 6 {
							return a.Length, scaleDecimal
						}
						return 0, scaleInteger
					case "CHAR", "DOUBLE", "FLOAT", "REAL":
						// Of a column: known per row, six decimals (a
						// constant is typed by its value).
						switch a.Expr.(type) {
						case *query.Identifier, *query.QualifiedIdentifier:
							return 6, scaleDecimal
						}
					}
				case *query.PlaceholderExpr:
					// A parameter's fraction is unknown when the statement
					// is prepared: six decimals, as MySQL types it (it was
					// a DOUBLE, 1.7040672005e+09 in binary results).
					return 6, scaleDecimal
				}
				if fsp := temporalFSP(typ); fsp > 0 {
					return fsp, scaleDecimal
				}
				if unixTimestampSixDecimals(typ) || typ == "" && (query.ApproximateExpr(e.Args[0], nil) || doubleArithmetic(e.Args[0], lookup, 0) || doubleFunction(e.Args[0], lookup)) {
					// A DOUBLE or text argument's fraction is known only per
					// row: six decimals (UNIX_TIMESTAMP(SIN(1)) is
					// 0.000000, of a VARCHAR column 1704103200.000000).
					return 6, scaleDecimal
				}
				if typ != "" {
					return 0, scaleInteger
				}
				switch e.Args[0].(type) {
				case *query.FunctionCall, *query.CaseExpr, *query.BinaryExpr:
					// A DECIMAL expression's decimals, up to six:
					// UNIX_TIMESTAMP(COALESCE(TRUE, 1.0000)) is 0.0000,
					// an IF/CASE taking its widest branch's.
					if s, k := aggregateArgScale(e.Args[0], lookup, depth+1); k == scaleDecimal && s > 0 {
						return min(s, 6), scaleDecimal
					}
				}
			}
		case "INTDIV":
			// a DIV b is an integer (AVG(a DIV b) is a DECIMAL of scale 4).
			if len(e.Args) == 2 {
				return 0, scaleInteger
			}
		case "MOD":
			// MOD(a, b) is typed as a % b.
			if len(e.Args) == 2 {
				return scaleOf(&query.BinaryExpr{Left: e.Args[0], Operator: query.TokenPercent, Right: e.Args[1]}, lookup, depth+1)
			}
		case "ROUND", "TRUNCATE":
			// MySQL: ROUND(x, d) of a DECIMAL x keeps at most x's scale
			// (ROUND(1.5, 3) is 1.5), and x's scale when d is not a
			// constant (ROUND(dec_col, int_col) prints every decimal).
			if len(e.Args) >= 1 {
				if xs, k := scaleOf(e.Args[0], lookup, depth+1); k == scaleDecimal {
					if len(e.Args) == 1 {
						return 0, k
					}
					if d, ok := query.ConstantIntegerArgument(e.Args[1]); ok {
						// A fractional or text d is read as MySQL's val_int
						// reads it (ROUND(x, 1.5) rounds to 2 digits).
						if d < 0 {
							return 0, k
						}
						return int(min(d, int64(xs), int64(maxDecimalScale))), k
					}
					return xs, k
				} else if k == scaleInteger {
					return 0, scaleInteger // ROUND(3) + d: an integer operand
				}
			}
		case "COUNT":
			return 0, scaleInteger
		case "FLOOR", "CEIL", "CEILING":
			// FLOOR/CEIL of an exact number is an integer (MySQL), so
			// FLOOR(price * 100) / 100 is a DECIMAL of scale 4; past 18
			// digits a DECIMAL(n,0) (floorCeilDigits).
			if len(e.Args) == 1 {
				if _, k := scaleOf(e.Args[0], lookup, depth+1); k != scaleUnknown {
					if n, ok := floorCeilDigits(e.Args[0], lookup, depth+1); ok && n > 18 {
						return 0, scaleDecimal
					}
					return 0, scaleInteger
				}
			}
		case "GREATEST", "LEAST":
			// DECIMAL when every argument is DECIMAL or integer and one is
			// DECIMAL: GREATEST(1, 2.50) is 2.50, with the widest scale.
			best, anyDecimal := 0, false
			for _, a := range e.Args {
				if sl, ok := a.(*query.StringLiteral); ok && sl.Hex {
					// A hex literal makes them compare and return
					// strings: 1 / LEAST(0.3, 0x41) is a DOUBLE.
					return 0, scaleUnknown
				}
				// An IF/CASE argument has its widest branch's scale:
				// GREATEST(IF(c, 100, 1.0000), -1) is 100.0000.
				s, k := aggregateArgScale(a, lookup, depth+1)
				switch k {
				case scaleDecimal:
					anyDecimal = true
					if s > best {
						best = s
					}
				case scaleInteger:
				default:
					return 0, scaleUnknown
				}
			}
			if anyDecimal {
				return best, scaleDecimal
			}
			if len(e.Args) > 0 {
				// Integers: AVG(GREATEST(3, 0)) is the DECIMAL 3.0000.
				return 0, scaleInteger
			}
		case "COALESCE", "IFNULL":
			// (MySQL prints an integer branch of IF/CASE without the
			// decimals, so those are left alone.)
			best, kind := 0, scaleUnknown
			allInteger, integers := len(e.Args) > 0, 0
			for _, a := range e.Args {
				s, k := scaleOf(a, lookup, depth+1)
				_, isNull := a.(*query.NullLiteral)
				if k == scaleUnknown && !isNull {
					// A DOUBLE or string argument makes the result one:
					// COALESCE(double_col, dec_col) is a DOUBLE (MySQL).
					return 0, scaleUnknown
				}
				if isNull {
					continue // COALESCE(NULL, 3) is an integer
				}
				if k == scaleInteger {
					integers++
				}
				if k == scaleDecimal {
					if s > best {
						best = s
					}
					kind = scaleDecimal
				}
				if k != scaleInteger {
					allInteger = false
				}
			}
			if kind == scaleUnknown && allInteger && integers > 0 {
				// IFNULL(int_col, 0) is an integer: SUM(IFNULL(x, 0)) / 1000
				// is then DECIMAL with scale 4, as in MySQL (Matomo's
				// sum_time_* metrics read 0 for 0.0000).
				return 0, scaleInteger
			}
			return best, kind
		}
	}
	return 0, scaleUnknown
}

// sameScaleBranches reports the scale of a row-level IF or CASE whose
// non-NULL branches are all DECIMAL of one scale: MySQL prints each row's
// branch with its own scale, which is then the column's (PrestaShop's
// IF(pas.wholesale_price > 0, pas.wholesale_price, ps.wholesale_price) of
// two DECIMAL(20,6) columns printed 5.49, not 5.490000). Branches of
// different scales or types are left alone.
// A set operation branch's item (SetOpItem) is a DECIMAL of its widest
// branch, integer branches counting with scale 0 (IF(c, d, 0) is
// DECIMAL(6,2) for a DECIMAL(6,2) d), as MySQL's temporary table column
// holds it.
func sameScaleBranches(expr query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	var branches []query.Expression
	widest := false
	switch e := expr.(type) {
	case *query.CaseExpr:
		for _, w := range e.Whens {
			branches = append(branches, w.Result)
		}
		if e.Else != nil {
			branches = append(branches, e.Else)
		}
		widest = e.SetOpItem
	case *query.FunctionCall:
		if strings.EqualFold(e.Name, "IF") && len(e.Args) == 3 {
			branches = e.Args[1:]
			widest = e.SetOpItem
		}
	}
	scale, found := 0, false
	for _, b := range branches {
		if _, isNull := b.(*query.NullLiteral); isNull {
			continue
		}
		sc, k := scaleOf(b, lookup, depth+1)
		if widest && (k == scaleDecimal || k == scaleInteger) {
			if k == scaleDecimal {
				found = true
			}
			scale = maxInt(scale, sc)
			continue
		}
		if k != scaleDecimal || (found && sc != scale) {
			return 0, false
		}
		scale, found = sc, true
	}
	return scale, found
}

// groupedAggregateWindowScale is the scale of SUM/AVG OVER (...) of a
// grouped MIN/MAX of an integer: a DECIMAL, as SUM/AVG of the integer
// itself (SUM(MAX(w)) OVER () of an INT is DECIMAL(32,0) and AVG(MAX(w))
// OVER () DECIMAL(14,4) in MySQL 8.4 and 8.0, rows or none). scaleOf
// leaves MIN/MAX of an integer unknown, so the window was typed from its
// values: BIGINT/DOUBLE, or VARCHAR without rows (#66). Other arguments
// are left to scaleOf.
func groupedAggregateWindowScale(e *query.WindowExpr, lookup func(qualifier, column string) string, depth int) (int, scaleKind, bool) {
	fn := strings.ToUpper(e.Function)
	if (fn != "SUM" && fn != "AVG") || len(e.Args) != 1 {
		return 0, scaleUnknown, false
	}
	inner, ok := e.Args[0].(*query.FunctionCall)
	if !ok || len(inner.Args) != 1 {
		return 0, scaleUnknown, false
	}
	if name := strings.ToUpper(inner.Name); name != "MIN" && name != "MAX" {
		return 0, scaleUnknown, false
	}
	if _, k := scaleOf(inner.Args[0], lookup, depth+1); k != scaleInteger {
		return 0, scaleUnknown, false
	}
	if fn == "AVG" {
		return catalog.DivPrecisionIncrement(), scaleDecimal, true
	}
	return 0, scaleDecimal, true
}

// aggregateArgScale is scaleOf for an aggregate's argument, where a CASE
// or IF has the scale of its widest branch: SUM(CASE WHEN ... THEN amt
// ELSE 0 END) of a DECIMAL(10,2) amt is DECIMAL with scale 2 in MySQL
// (400.00; it printed 400). A row-level CASE/IF is left alone (MySQL
// prints each row's branch as it is). NULL branches do not count.
func aggregateArgScale(expr query.Expression, lookup func(qualifier, column string) string, depth int) (int, scaleKind) {
	if _, lit := query.IsHexLiteral(expr); !lit && query.HexValued(expr) {
		return 0, scaleUnknown // an IF/CASE of a binary string: AVG(IF(c, n, 0x41)) is a DOUBLE
	}
	var branches []query.Expression
	switch e := expr.(type) {
	case *query.CaseExpr:
		for _, w := range e.Whens {
			branches = append(branches, w.Result)
		}
		if e.Else != nil {
			branches = append(branches, e.Else)
		}
	case *query.FunctionCall:
		if strings.EqualFold(e.Name, "IF") && len(e.Args) == 3 {
			branches = e.Args[1:]
		}
	}
	if branches == nil {
		return scaleOf(expr, lookup, depth)
	}
	best, kind := 0, scaleUnknown
	for _, b := range branches {
		if _, isNull := b.(*query.NullLiteral); isNull {
			continue
		}
		sc, k := scaleOf(b, lookup, depth+1)
		switch {
		case k == scaleUnknown:
			return 0, scaleUnknown
		case k == scaleDecimal:
			if sc > best {
				best = sc
			}
			kind = scaleDecimal
		case kind == scaleUnknown:
			kind = scaleInteger
		}
	}
	return best, kind
}

// declaredScale is the scale kind of a column's declared type.
func declaredScale(sqlType string) (int, scaleKind) {
	if sqlType == intDecl || sqlType == intUnsignedDecl || sqlType == yearAggDecl || sqlType == yearColumnAggDecl {
		// An integer literal or function: AVG over a derived column of
		// them is a DECIMAL with scale 4 (1.6667), as in MySQL.
		return 0, scaleInteger
	}
	hint := declaredHint(sqlType)
	if strings.HasPrefix(hint, "DECIMAL(") {
		if i := strings.IndexByte(hint, ','); i > 0 {
			if n, err := strconv.Atoi(strings.TrimSuffix(hint[i+1:], ")")); err == nil {
				return n, scaleDecimal
			}
		}
	}
	switch hintBase(strings.ToUpper(sqlType)) {
	case "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "MEDIUMINT", "YEAR", "BOOLEAN", "BOOL", "BIT":
		return 0, scaleInteger // AVG(y) of a YEAR is 2021.0000, as in MySQL
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		// In a number context a temporal value is its number (YYYYMMDD,
		// ...): AVG(d) is a DECIMAL of scale 4, as in MySQL; one with a
		// fractional precision keeps its digits (DATETIME(2) + 0 is
		// 20240301000000.00).
		if fsp := temporalFSP(sqlType); fsp > 0 {
			return fsp, scaleDecimal
		}
		return 0, scaleInteger
	}
	return 0, scaleUnknown
}

// jsonResultFunctions return JSON values (MySQL types their results JSON).
// spatialFunctionTypes are the result types of the spatial functions
// (catalog_spatial_funcs.go): geometries are sent as binary GEOMETRY
// values, measurements as DOUBLE, text as MySQL types it.
var spatialFunctionTypes = func() map[string]string {
	m := map[string]string{
		"POINT": "GEOMETRY", "LINESTRING": "GEOMETRY", "POLYGON": "GEOMETRY", "MULTIPOINT": "GEOMETRY",
		"MULTILINESTRING": "GEOMETRY", "MULTIPOLYGON": "GEOMETRY", "GEOMETRYCOLLECTION": "GEOMETRY",
		"GEOMCOLLECTION": "GEOMETRY", "ST_GEOMFROMGEOJSON": "GEOMETRY", "ST_ENVELOPE": "GEOMETRY",
		"ST_CENTROID": "GEOMETRY", "ST_MAKEENVELOPE": "GEOMETRY", "ST_STARTPOINT": "GEOMETRY",
		"ST_ENDPOINT": "GEOMETRY", "ST_POINTN": "GEOMETRY", "ST_GEOMETRYN": "GEOMETRY",
		"ST_EXTERIORRING": "GEOMETRY", "ST_INTERIORRINGN": "GEOMETRY", "ST_POINTFROMGEOHASH": "GEOMETRY",
		"ST_ASBINARY": "BLOB", "ST_ASWKB": "BLOB", "ST_ASGEOJSON": "JSON",
		"ST_X": "DOUBLE", "ST_Y": "DOUBLE", "ST_LATITUDE": "DOUBLE", "ST_LONGITUDE": "DOUBLE",
		"ST_DISTANCE": "DOUBLE", "ST_DISTANCE_SPHERE": "DOUBLE", "ST_LENGTH": "DOUBLE", "ST_AREA": "DOUBLE",
		"ST_LATFROMGEOHASH": "DOUBLE", "ST_LONGFROMGEOHASH": "DOUBLE",
		"ST_SWAPXY": "GEOMETRY", "ST_VALIDATE": "GEOMETRY", "ST_CONVEXHULL": "GEOMETRY",
		"ST_SIMPLIFY": "GEOMETRY", "ST_BUFFER": "GEOMETRY", "ST_BUFFER_STRATEGY": "BLOB",
		"ST_LINEINTERPOLATEPOINT": "GEOMETRY", "ST_LINEINTERPOLATEPOINTS": "GEOMETRY", "ST_POINTATDISTANCE": "GEOMETRY",
		"ST_FRECHETDISTANCE": "DOUBLE", "ST_HAUSDORFFDISTANCE": "DOUBLE", "ST_COLLECT": "GEOMETRY",
		"ST_UNION": "GEOMETRY", "ST_INTERSECTION": "GEOMETRY", "ST_DIFFERENCE": "GEOMETRY",
		"ST_SYMDIFFERENCE": "GEOMETRY",
		// MySQL's text results: WKT is LONGTEXT, a geohash VARCHAR(100)
		// and a type name VARCHAR(15).
		"ST_ASTEXT": "LONGTEXT", "ST_ASWKT": "LONGTEXT", "ST_GEOHASH": "VARCHAR(100)",
		"ST_GEOMETRYTYPE": "VARCHAR(15)",
	}
	// Integer results: MySQL's CTAS makes them int.
	for _, name := range []string{"ST_SRID", "ST_DIMENSION", "ST_NUMPOINTS", "ST_NUMGEOMETRIES",
		"ST_NUMINTERIORRING", "ST_NUMINTERIORRINGS", "ST_ISEMPTY", "ST_ISCLOSED", "ST_ISVALID",
		"ST_ISSIMPLE", "ST_CONTAINS", "ST_CROSSES", "ST_DISJOINT", "ST_EQUALS", "ST_INTERSECTS",
		"ST_OVERLAPS", "ST_TOUCHES", "ST_WITHIN", "MBRCONTAINS", "MBRCOVEREDBY", "MBRCOVERS",
		"MBRDISJOINT", "MBREQUALS", "MBRINTERSECTS", "MBROVERLAPS", "MBRTOUCHES", "MBRWITHIN"} {
		m[name] = intDecl
	}
	for _, kind := range []string{"GEOM", "GEOMETRY", "POINT", "LINE", "LINESTRING", "POLY", "POLYGON",
		"MPOINT", "MULTIPOINT", "MLINE", "MULTILINESTRING", "MPOLY", "MULTIPOLYGON", "GEOMCOLL", "GEOMETRYCOLLECTION"} {
		m["ST_"+kind+"FROMTEXT"] = "GEOMETRY"
		m["ST_"+kind+"FROMWKB"] = "GEOMETRY"
	}
	m["ST_GEOMCOLLFROMTXT"] = "GEOMETRY"
	return m
}()

// spatialFunctionType is the result type of a spatial function call. The
// two-argument forms of ST_SRID, ST_X, ST_Y, ST_LATITUDE and ST_LONGITUDE
// set the value and return the geometry.
func spatialFunctionType(e *query.FunctionCall) (string, bool) {
	name := strings.ToUpper(e.Name)
	t, ok := spatialFunctionTypes[name]
	if !ok {
		return "", false
	}
	switch name {
	case "ST_SRID", "ST_X", "ST_Y", "ST_LATITUDE", "ST_LONGITUDE":
		if len(e.Args) == 2 {
			return "GEOMETRY", true
		}
	}
	return t, true
}

var jsonResultFunctions = map[string]bool{
	"JSON_OBJECT": true, "JSON_ARRAY": true, "JSON_EXTRACT": true, "JSON_SET": true, "JSON_INSERT": true,
	"JSON_REPLACE": true, "JSON_REMOVE": true, "JSON_MERGE": true, "JSON_MERGE_PATCH": true,
	"JSON_MERGE_PRESERVE": true, "JSON_ARRAYAGG": true, "JSON_OBJECTAGG": true, "JSON_KEYS": true,
	"JSON_ARRAY_APPEND": true, "JSON_ARRAY_INSERT": true, "JSON_SEARCH": true,
	"JSON_SCHEMA_VALIDATION_REPORT": true,
}

// derivedResultSource returns the columns of a derived table or CTE body
// with their declared types; ok is false when its columns cannot be named
// without running it (a * in its select list).
// setOpResultSource types the columns of a derived set operation
// (`SELECT * FROM (SELECT ... UNION ALL SELECT ...) x`, Metabase's search):
// names come from the first branch, and a column gets the declared type
// its branches share, a NULL branch matching any type, as MySQL types the
// union. Its DATETIME columns were sent as strings, which Metabase's
// search could not compare (500).
func (db *DB) setOpResultSource(u *query.UnionStmt, ctes map[string]resultSource) (resultSource, bool) {
	src, _, ok := db.setOpBranchTypes(u, ctes)
	return src, ok
}

// setOpBranchTypes returns the source of a set operation operand and which
// of its columns are NULL in every branch.
func (db *DB) setOpBranchTypes(stmt query.Statement, ctes map[string]resultSource) (resultSource, []bool, bool) {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		if inner := parenthesizedBranch(s); inner != nil {
			// A parenthesized branch, (SELECT -5 ... LIMIT 2), is typed
			// by its query, literals included.
			return db.setOpBranchTypes(inner, ctes)
		}
		src, ok := db.derivedResultSource(s, ctes)
		if !ok {
			return resultSource{}, nil, false
		}
		// A SELECT * branch has more columns than items, none NULL.
		nulls := make([]bool, len(src.types))
		types := append([]string(nil), src.types...)
		for i, expr := range s.Columns {
			if i >= len(nulls) {
				break
			}
			if a, isAlias := expr.(*query.AliasExpr); isAlias {
				expr = a.Expr
			}
			_, nulls[i] = expr.(*query.NullLiteral)
			if types[i] == "" && integerLiteral(expr) {
				// An integer literal is BIGINT, so a DECIMAL branch
				// makes the column DECIMAL (commonSetOpType).
				types[i] = "BIGINT"
			}
			if types[i] == "" {
				// A string literal is VARCHAR of its length, as the
				// top-level branches type it.
				if t, ok := stringLiteralType(expr); ok {
					types[i] = t
				}
			}
		}
		src.types = types
		return src, nulls, true
	case *query.UnionStmt:
		left, leftNulls, ok := db.setOpBranchTypes(s.Left, ctes)
		if !ok {
			return resultSource{}, nil, false
		}
		right, rightNulls, ok := db.setOpBranchTypes(s.Right, ctes)
		if !ok || len(right.types) != len(left.types) {
			return resultSource{}, nil, false
		}
		types := make([]string, len(left.types))
		nulls := make([]bool, len(left.types))
		var rightLeaves [][]string
		if isSetOpOperand(s.Right) {
			rightLeaves = db.staticSetOpLeaves(s.Right)
		}
		for i := range types {
			lt, rt := mergedSetOpSide(left.types[i], s.Left), mergedSetOpSide(right.types[i], s.Right)
			if !leftNulls[i] && !rightNulls[i] {
				if f, ok := foldedRightSetOpType(left.types[i], rightLeaves, i); ok {
					types[i] = f // branches joined left to right, as MySQL does
					continue
				}
			}
			switch {
			case leftNulls[i] && rightNulls[i]:
				nulls[i] = true
			case leftNulls[i]:
				types[i] = setOpBesideNull(rt)
			case rightNulls[i]:
				types[i] = setOpBesideNull(lt)
			case lt == rt:
				types[i] = setOpSameType(lt)
			default:
				l, r := literalDigitsBesideDecimal(s.Left, i, lt, rt), literalDigitsBesideDecimal(s.Right, i, rt, lt)
				types[i] = commonSetOpType(l, r)
			}
		}
		return resultSource{cols: left.cols, types: types}, nulls, true
	}
	return resultSource{}, nil, false
}

// setOpBesideNull is the type of a set operation column whose other
// branches are NULL: t, but a TEXT type is widened as beside itself (a
// NULL counts as a character type there: TEXT UNION NULL is MEDIUMTEXT),
// while an ENUM or SET stays one.
func setOpBesideNull(t string) string {
	if k, _, _ := setOpTypeParts(t); k == "TEXT" {
		return commonSetOpType(t, t)
	}
	return t
}

// setOpSameType is the type of a set operation column whose branches
// share type t: t, but an ENUM or SET is a VARCHAR of its display length,
// as MySQL describes and stores it (beside a NULL branch it stays one,
// sorted by position).
func setOpSameType(t string) string {
	if k, _, _ := setOpTypeParts(t); k == "ENUM" || k == "TEXT" {
		return commonSetOpType(t, t)
	}
	return t
}

// literalDigitsBesideDecimal is typ, the type of column i of a set
// operation operand, or DECIMAL(n,0) when the column is an integer
// literal in every branch of the operand and other is a DECIMAL: MySQL
// counts such a literal by its n digits (DECIMAL(5,2) UNION 123456 is
// DECIMAL(8,2), not the twelve digits of an INT beside it).
// Beside a CHAR/VARCHAR such a column is VARCHAR of the literal's text
// length (VARCHAR(9) UNION 5 is varchar(9), not TEXT).
func literalDigitsBesideDecimal(operand query.Statement, i int, typ, other string) string {
	switch k, _, _ := setOpTypeParts(other); k {
	case "DECIMAL":
		if n, _, ok := setOpIntegerLiteralDigits(operand, i); ok {
			return fmt.Sprintf("DECIMAL(%d,0)", n)
		}
	case "CHAR", "VARCHAR", "TEXT", "DATE", "DATETIME", "TIME":
		if _, n, ok := setOpIntegerLiteralDigits(operand, i); ok {
			if k == "CHAR" {
				return fmt.Sprintf("CHAR(%d)", n) // 1 UNION CHAR(3) is char(3)
			}
			return fmt.Sprintf("VARCHAR(%d)", n)
		}
	}
	return typ
}

// setOpIntegerLiteralDigits is the most digits of column i's integer
// literals, and the longest text with a sign, when the column is one in
// every branch of operand.
func setOpIntegerLiteralDigits(operand query.Statement, i int) (digits, text int, ok bool) {
	switch s := operand.(type) {
	case *query.SelectStmt:
		if inner := parenthesizedBranch(s); inner != nil {
			return setOpIntegerLiteralDigits(inner, i)
		}
		if i >= len(s.Columns) {
			return 0, 0, false
		}
		for _, item := range s.Columns[:i+1] {
			if _, star := item.(*query.StarExpr); star {
				return 0, 0, false // its items are not its columns
			}
		}
		expr := s.Columns[i]
		if a, isAlias := expr.(*query.AliasExpr); isAlias {
			expr = a.Expr
		}
		signs := 0
		for {
			u, isUnary := expr.(*query.UnaryExpr)
			if !isUnary || u.Operator != query.TokenMinus {
				break
			}
			expr = u.Expr
			signs ^= 1
		}
		n, isNumber := expr.(*query.NumberLiteral)
		if !isNumber || !integerLiteral(n) {
			return 0, 0, false
		}
		d := strings.TrimLeft(n.Raw, "0")
		if d == "" {
			d = "0"
		}
		return len(d), len(d) + signs, true
	case *query.UnionStmt:
		ld, lt, ok := setOpIntegerLiteralDigits(s.Left, i)
		if !ok {
			return 0, 0, false
		}
		rd, rt, ok := setOpIntegerLiteralDigits(s.Right, i)
		return maxInt(ld, rd), maxInt(lt, rt), ok
	}
	return 0, 0, false
}

// integerLiteral reports an integer number literal, possibly negated.
// parenthesizedBranch is the query of a parenthesized query block, which
// the parser wraps as SELECT * FROM (query) AS __derived_n, or nil.
func parenthesizedBranch(s *query.SelectStmt) query.Statement {
	if s == nil || len(s.Columns) != 1 || s.From == nil || len(s.Joins) > 0 || s.Where != nil ||
		s.GroupBy != nil || s.Having != nil || len(s.OrderBy) > 0 || s.Limit != nil || s.Offset != nil ||
		!strings.HasPrefix(s.From.Alias, "__derived_") {
		return nil
	}
	if star, ok := s.Columns[0].(*query.StarExpr); !ok || star.Table != "" {
		return nil
	}
	if s.From.Subquery != nil {
		return s.From.Subquery
	}
	if s.From.SubqueryStmt != nil {
		return s.From.SubqueryStmt
	}
	return nil
}

func integerLiteral(e query.Expression) bool {
	switch x := e.(type) {
	case *query.NumberLiteral:
		return x.Raw != "" && !strings.ContainsAny(x.Raw, ".eExX")
	case *query.UnaryExpr:
		return x.Operator == query.TokenMinus && integerLiteral(x.Expr)
	}
	return false
}

func (db *DB) derivedResultSource(sel *query.SelectStmt, ctes map[string]resultSource) (resultSource, bool) {
	if ctes == nil {
		ctes = map[string]resultSource{}
	}
	memo := ctes[derivedMemoKey].derived
	if memo == nil {
		memo = map[*query.SelectStmt]derivedMemo{}
		ctes[derivedMemoKey] = resultSource{derived: memo}
	}
	if m, ok := memo[sel]; ok {
		return m.src, m.ok
	}
	src, ok := db.derivedResultSourceOnce(sel, ctes)
	memo[sel] = derivedMemo{src: src, ok: ok}
	return src, ok
}

func (db *DB) derivedResultSourceOnce(sel *query.SelectStmt, ctes map[string]resultSource) (resultSource, bool) {
	names := make([]string, len(sel.Columns))
	for i, expr := range sel.Columns {
		switch e := expr.(type) {
		case *query.AliasExpr:
			names[i] = e.Alias
		case *query.Identifier:
			names[i] = e.Name
		case *query.QualifiedIdentifier:
			names[i] = e.Column
		case *query.StarExpr:
			// SELECT * of one base table (a view's usual body) names the
			// table's visible columns.
			cols, ok := db.starOfOneTable(sel, e, ctes)
			if !ok || len(sel.Columns) != 1 {
				return resultSource{}, false
			}
			names = cols
		case *query.ColumnRef:
			if e.Column == "*" {
				return resultSource{}, false
			}
			names[i] = e.Column
		default:
			if i < len(sel.ColumnText) {
				names[i] = sel.ColumnText[i]
			}
		}
	}
	types := db.declaredResultTypesWith(sel, names, ctes)
	if len(types) != len(names) {
		return resultSource{}, false
	}
	// A COUNT column is an integer to the outer query: SUM over it is a
	// DECIMAL in MySQL (Matomo's archived counts were integers where MySQL
	// gives PHP strings).
	for i, expr := range sel.Columns {
		if a, ok := expr.(*query.AliasExpr); ok {
			expr = a.Expr
		}
		if fc, ok := expr.(*query.FunctionCall); ok && types[i] == "" && strings.EqualFold(fc.Name, "COUNT") {
			types[i] = "BIGINT"
		}
	}
	var lengths []int
	if len(sel.Columns) == len(names) {
		noColumns := func(string, string) string { return "" }
		for i, expr := range sel.Columns {
			if a, ok := expr.(*query.AliasExpr); ok {
				expr = a.Expr
			}
			if fc, ok := expr.(*query.FunctionCall); !ok || functionDisplayLengths[strings.ToUpper(fc.Name)] == 0 {
				continue // only functions whose length needs no column types
			}
			if n, ok := integerDisplayLength(expr, noColumns); ok {
				if lengths == nil {
					lengths = make([]int, len(names))
				}
				lengths[i] = n
			}
		}
	}
	return resultSource{cols: names, types: types, lengths: lengths}, true
}

// cteResultSources types the CTEs of stmt whose bodies are plain SELECTs,
// each seeing the CTEs defined before it.
func (db *DB) cteResultSources(stmt *query.SelectStmtWithCTE) map[string]resultSource {
	ctes := map[string]resultSource{}
	for _, cte := range stmt.CTEs {
		if cte.IsRecursive {
			continue
		}
		var src resultSource
		var ok bool
		switch q := cte.Query.(type) {
		case *query.SelectStmt:
			src, ok = db.derivedResultSource(q, ctes)
		case *query.UnionStmt:
			src, ok = db.setOpResultSource(q, ctes) // typed like a derived set operation
		}
		if !ok {
			continue
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(src.cols) {
				continue
			}
			src.cols = cte.Columns
		}
		src.name = cte.Name
		ctes[strings.ToLower(cte.Name)] = src
	}
	return ctes
}

// minMaxColumnType returns the declared type of col in MIN(col) / MAX(col).
func minMaxColumnType(fc *query.FunctionCall, lookup func(qualifier, column string) string) (string, bool) {
	if len(fc.Args) != 1 || len(fc.OrderBy) > 0 {
		return "", false // MIN(DISTINCT c) is MIN(c)
	}
	switch strings.ToUpper(fc.Name) {
	case "MIN", "MAX", "ANY_VALUE":
	default:
		return "", false
	}
	var typ string
	switch a := fc.Args[0].(type) {
	case *query.Identifier:
		typ = lookup("", a.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(a.Table, a.Column)
	}
	return typ, typ != ""
}

// fixedFloatAggregateType is the type of SUM or AVG of a FLOAT(M,D) or
// DOUBLE(M,D) column: a DOUBLE with D decimals (AVG: D+4, at most 30), which
// text results write out as MySQL does (SUM of a float(5,2) is 51.80, not
// 51.8).
// fixedFloatArithmeticDecimals reports + - * over a FLOAT(M,D)/DOUBLE(M,D)
// column and integer or decimal operands: MySQL keeps fixed decimals in
// such arithmetic (the larger operand's, plus 4 for /), so g + 0 of a
// FLOAT(7,2) prints 1.00 and 12345.68, not 1 and 12345.6796875.
func fixedFloatArithmeticDecimals(expr query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	if u, isUnary := expr.(*query.UnaryExpr); isUnary && u.Operator == query.TokenMinus && depth <= 16 {
		if _, isBinary := u.Expr.(*query.BinaryExpr); isBinary {
			return fixedFloatArithmeticDecimals(u.Expr, lookup, depth+1)
		}
		return fixedFloatArithmeticDecimals(&query.BinaryExpr{Left: u.Expr, Operator: query.TokenMinus, Right: &query.NumberLiteral{Raw: "0"}}, lookup, depth+1)
	}
	be, ok := expr.(*query.BinaryExpr)
	if !ok || depth > 16 {
		return 0, false
	}
	switch be.Operator {
	case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash:
	default:
		return 0, false
	}
	operand := func(e query.Expression) (d int, fixed, ok bool) {
		switch x := e.(type) {
		case *query.NumberLiteral:
			if strings.ContainsAny(x.Raw, "eExX") || x.Raw == "" {
				return 0, false, false
			}
			if i := strings.IndexByte(x.Raw, '.'); i >= 0 {
				return len(x.Raw) - i - 1, false, true
			}
			return 0, false, true
		case *query.Identifier, *query.QualifiedIdentifier:
			var typ string
			if id, isID := x.(*query.Identifier); isID {
				typ = lookup("", id.Name)
			} else {
				q := x.(*query.QualifiedIdentifier)
				typ = lookup(q.Table, q.Column)
			}
			if sc, kind := declaredScale(typ); kind == scaleInteger || kind == scaleDecimal {
				return sc, false, true // DECIMAL(10,3) * FLOAT(5,2) has 3 decimals
			}
			hint := declaredHint(typ)
			if (strings.HasPrefix(hint, "FLOAT(") || strings.HasPrefix(hint, "DOUBLE(")) && strings.Contains(hint, ",") {
				dd, err := strconv.Atoi(strings.TrimSuffix(hint[strings.IndexByte(hint, ',')+1:], ")"))
				return dd, true, err == nil
			}
			return 0, false, false
		case *query.BinaryExpr:
			dd, ok := fixedFloatArithmeticDecimals(x, lookup, depth+1)
			return dd, ok, ok
		}
		return 0, false, false
	}
	ld, lf, lok := operand(be.Left)
	rd, rf, rok := operand(be.Right)
	if !lok || !rok || (!lf && !rf) {
		return 0, false
	}
	if be.Operator == query.TokenSlash {
		return min(maxInt(ld, rd)+catalog.DivPrecisionIncrement(), 30), true
	}
	return maxInt(ld, rd), true
}

func fixedFloatAggregateType(fc *query.FunctionCall, lookup func(qualifier, column string) string) (string, bool) {
	if len(fc.Args) != 1 || len(fc.OrderBy) > 0 {
		return "", false
	}
	name := strings.ToUpper(fc.Name)
	if name != "SUM" && name != "AVG" {
		return "", false
	}
	var typ string
	switch a := fc.Args[0].(type) {
	case *query.Identifier:
		typ = lookup("", a.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(a.Table, a.Column)
	}
	upper := strings.ToUpper(strings.ReplaceAll(typ, " ", ""))
	if base := hintBase(upper); base != "FLOAT" && base != "DOUBLE" && base != "REAL" {
		return "", false
	}
	open, comma, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ','), strings.IndexByte(upper, ')')
	if open < 0 || comma < open || end < comma {
		return "", false
	}
	d, err := strconv.Atoi(upper[comma+1 : end])
	if err != nil || d < 0 {
		return "", false
	}
	if name == "AVG" {
		d = min(d+catalog.DivPrecisionIncrement(), 30)
	}
	return fmt.Sprintf("DOUBLE(53,%d)", d), true
}

// Temporal expressions. DATE(dt), DATE_ADD(d, INTERVAL 1 DAY), d + INTERVAL
// 1 MONTH, NOW(), TIME(dt) and friends return dates and times, but their
// values are text, so the MySQL protocol declared them VARCHAR: Go's
// driver (parseTime) and Python's mysqlclient returned strings where MySQL
// gives dates. Such a result column is declared temporalDecl, and
// ColumnTypeHints picks DATE, DATETIME(fsp) or TIME(fsp) from its values
// (temporalHint), keeping the plain hint when they have mixed forms.

const temporalDecl = "\x00TEMPORAL"

// minMaxOfJSONExtraction reports MIN/MAX of a JSON extraction.
func minMaxOfJSONExtraction(fc *query.FunctionCall) bool {
	name := strings.ToUpper(fc.Name)
	return (name == "MIN" || name == "MAX") && len(fc.Args) == 1 && query.JSONOperandKind(fc.Args[0]) == 2
}

// jsonExtractDecl is the declared type of a JSON extraction (col->'$.k',
// JSON_EXTRACT): JSON whose string values are JSON strings. The engine
// returns an extracted string as its Go text ('v' for "v"), which the
// MySQL protocol could not tell from JSON text ("10" read as the number
// 10); Rows.JSONStringColumns marks these columns so it quotes them.
const jsonExtractDecl = "JSON EXTRACT"

var temporalResultFunctions = map[string]bool{
	"DATE": true, "CURDATE": true, "CURRENT_DATE": true, "UTC_DATE": true,
	"LAST_DAY": true, "MAKEDATE": true, "FROM_DAYS": true, "STR_TO_DATE": true,
	"DATE_ADD": true, "DATE_SUB": true, "ADDDATE": true, "SUBDATE": true,
	"NOW": true, "CURRENT_TIMESTAMP": true, "LOCALTIME": true, "LOCALTIMESTAMP": true,
	"SYSDATE": true, "UTC_TIMESTAMP": true, "TIMESTAMP": true, "TIMESTAMPADD": true,
	"FROM_UNIXTIME": true, "CONVERT_TZ": true,
	"TIME": true, "CURTIME": true, "CURRENT_TIME": true, "UTC_TIME": true,
	"SEC_TO_TIME": true, "MAKETIME": true, "TIMEDIFF": true, "ADDTIME": true, "SUBTIME": true,
}

// temporalExpr reports whether e returns a date or time: a temporal
// function, a date +/- INTERVAL, a temporal column, or COALESCE/IFNULL/
// IF/CASE whose results all are (NULL aside).
func temporalExpr(e query.Expression, lookup func(qualifier, column string) string) bool {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	if dateArithmeticString(e, lookup) {
		return false // DATE_ADD('2024-01-01', ...) is a string
	}
	switch x := e.(type) {
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if name == "FROM_UNIXTIME" && len(x.Args) > 1 {
			return false // FROM_UNIXTIME(n, format) is text
		}
		if temporalResultFunctions[name] {
			return true
		}
		switch name {
		case "COALESCE", "IFNULL", "GREATEST", "LEAST":
			// GREATEST(t1, t2) of TIME values is a TIME (and of NOW() and
			// CURDATE() a DATETIME), as MySQL types it.
			return allTemporal(x.Args, lookup)
		case "IF":
			return len(x.Args) == 3 && allTemporal(x.Args[1:], lookup)
		}
	case *query.BinaryExpr:
		if x.Operator == query.TokenPlus || x.Operator == query.TokenMinus {
			_, li := x.Left.(*query.IntervalExpr)
			_, ri := x.Right.(*query.IntervalExpr)
			return li != ri
		}
	case *query.CaseExpr:
		results := make([]query.Expression, 0, len(x.Whens)+1)
		for _, w := range x.Whens {
			results = append(results, w.Result)
		}
		if x.Else != nil {
			results = append(results, x.Else)
		}
		return allTemporal(results, lookup)
	case *query.Identifier:
		return temporalType(lookup("", x.Name))
	case *query.QualifiedIdentifier:
		return temporalType(lookup(x.Table, x.Column))
	}
	return false
}

func allTemporal(exprs []query.Expression, lookup func(qualifier, column string) string) bool {
	any := false
	for _, e := range exprs {
		if _, null := e.(*query.NullLiteral); null {
			continue
		}
		if !temporalExpr(e, lookup) {
			return false
		}
		any = true
	}
	return any
}

func temporalType(declared string) bool {
	if isTemporalDecl(declared) {
		return true // a temporal column of a derived table or CTE
	}
	switch hintBase(strings.ToUpper(strings.TrimSpace(declared))) {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		return true
	}
	return false
}

// temporalHint is the hint for column i of rows, all of whose non-NULL
// values are dates, date-times or times: DATE, DATETIME(fsp) or TIME(fsp)
// with the longest fraction seen; "" for mixed or other values.
func temporalHint(rows [][]interface{}, i int) string {
	kind, fsp, seen := "", 0, false
	for _, row := range rows {
		if i >= len(row) || row[i] == nil {
			continue
		}
		var s string
		switch x := row[i].(type) {
		case string:
			s = x
		case interface{ String() string }:
			s = x.String()
		default:
			return ""
		}
		k := ""
		switch {
		case valueFitsHint(s, "DATE"):
			k = "DATE"
		case valueFitsHint(s, "DATETIME"):
			k = "DATETIME"
		case valueFitsHint(s, "TIME"):
			k = "TIME"
		default:
			return ""
		}
		if seen && k != kind {
			return ""
		}
		kind, seen = k, true
		if dot := strings.LastIndexByte(s, '.'); dot >= 0 && k != "DATE" {
			if n := len(s) - dot - 1; n > fsp && n <= 6 {
				fsp = n
			}
		}
	}
	if !seen {
		return ""
	}
	if fsp > 0 && kind != "DATE" {
		return fmt.Sprintf("%s(%d)", kind, fsp)
	}
	return kind
}

// decimalPrecision is the precision MySQL gives a DECIMAL expression, when
// it can be worked out: a DECIMAL(p,s) column p, an integer literal its
// digits, SUM p+22, AVG p+4, MIN/MAX p, + and - the wider integer part plus
// the larger scale plus one, * the sum; at most 65. SUM(DECIMAL(6,2)) is
// DECIMAL(28,2) and amt * 2 DECIMAL(7,2); every expression was
// DECIMAL(65,s), which CREATE TABLE ... AS SELECT and JDBC metadata showed.
func decimalPrecision(expr query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	if depth > 32 {
		return 0, false
	}
	capP := func(p int) int {
		if p > 65 {
			return 65
		}
		return p
	}
	switch e := expr.(type) {
	case *query.AliasExpr:
		return decimalPrecision(e.Expr, lookup, depth+1)
	case *query.CastExpr:
		// CAST(x AS DECIMAL(p,s)) is DECIMAL(p,s) (p defaults to 10).
		if t := strings.ToUpper(e.TypeName); t == "DECIMAL" || t == "NUMERIC" {
			if e.Length > 0 {
				return capP(e.Length), true
			}
			return 10, true
		}
	case *query.BooleanLiteral:
		return 1, true // TRUE is the integer 1: 1.5 * TRUE is DECIMAL(3,1)
	case *query.NumberLiteral:
		raw := strings.TrimPrefix(e.Raw, "-")
		if raw == "" || strings.ContainsAny(raw, "eExX") {
			return 0, false
		}
		digits := strings.TrimLeft(strings.ReplaceAll(raw, ".", ""), "0")
		if strings.Contains(raw, ".") {
			// 0.5 is DECIMAL(2,1), .5 DECIMAL(1,1): the integer part's
			// digits (a written zero counts once) plus the fraction's.
			frac := len(raw) - strings.IndexByte(raw, '.') - 1
			written := raw[:strings.IndexByte(raw, '.')]
			intDigits := len(strings.TrimLeft(written, "0"))
			if written != "" && intDigits == 0 {
				intDigits = 1
			}
			return capP(intDigits + frac), true
		}
		if digits == "" {
			return 1, true
		}
		return capP(len(digits)), true
	case *query.Identifier, *query.QualifiedIdentifier:
		var t string
		if id, ok := e.(*query.Identifier); ok {
			t = lookup("", id.Name)
		} else {
			q := e.(*query.QualifiedIdentifier)
			t = lookup(q.Table, q.Column)
		}
		if p, ok := integerDecimalPrecision(t); ok {
			return p, true // INT + 1.5 is DECIMAL(12,1): an INT has 10 digits
		}
		if up := strings.ToUpper(strings.TrimSpace(t)); up != "" {
			// A temporal value's digits as a number: DATETIME(6) is
			// YYYYMMDDhhmmss.ffffff, 14 + 6; TIME(3) hhhmmss.fff, 7 + 3
			// (DATETIME(6) + 0 is DECIMAL(21,6), not DECIMAL(65,6)).
			fsp := 0
			if n, ok := typeLength(up); ok {
				fsp = n
			}
			switch hintBase(up) {
			case "DATETIME", "TIMESTAMP":
				return 14 + fsp, true
			case "TIME":
				return 7 + fsp, true
			case "DATE":
				return 8, true // d + 1.5 is DECIMAL(10,1)
			case "YEAR":
				return 4, true
			}
		}
		hint := declaredHint(t)
		if strings.HasPrefix(hint, "DECIMAL(") {
			if i := strings.IndexByte(hint, ','); i > 0 {
				if n, err := strconv.Atoi(hint[len("DECIMAL("):i]); err == nil {
					return n, true
				}
			}
		}
	case *query.UnaryExpr:
		if e.Operator == query.TokenMinus || e.Operator == query.TokenPlus {
			return decimalPrecision(e.Expr, lookup, depth+1)
		}
		if e.Operator == query.TokenNot {
			return 1, true
		}
	case *query.LikeExpr, *query.InExpr, *query.BetweenExpr, *query.IsNullExpr:
		return 1, true // truth values: AVG(s LIKE 'a') is DECIMAL(5,4)
	case *query.BinaryExpr:
		switch e.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenLte, query.TokenGt,
			query.TokenGte, query.TokenNullSafeEq, query.TokenAnd, query.TokenOr:
			return 1, true // a truth value: (1 < 2) / 3 is DECIMAL(5,4)
		case query.TokenBitAnd, query.TokenBitOr, query.TokenBitXor, query.TokenShiftLeft, query.TokenShiftRight:
			return 21, true // MySQL's bit operators: (5 & 7) / 1 is DECIMAL(25,4)
		}
		lp, lok := decimalPrecision(e.Left, lookup, depth+1)
		rp, rok := decimalPrecision(e.Right, lookup, depth+1)
		if !lok || !rok {
			return 0, false
		}
		ls, _ := scaleOf(e.Left, lookup, depth+1)
		rs, _ := scaleOf(e.Right, lookup, depth+1)
		switch e.Operator {
		case query.TokenPlus, query.TokenMinus:
			return capP(maxInt(lp-ls, rp-rs) + maxInt(ls, rs) + 1), true
		case query.TokenStar:
			return capP(lp + rp), true
		case query.TokenSlash:
			// MySQL: the dividend's precision plus the divisor's scale plus
			// div_precision_increment (4): DECIMAL(5,2) / 3 is (9,6).
			return capP(lp + rs + catalog.DivPrecisionIncrement()), true
		case query.TokenPercent:
			// MySQL's Item_func_mod: the larger precision (a remainder is
			// below the divisor): DECIMAL(5,2) % INT is DECIMAL(10,2).
			return capP(maxInt(lp, rp)), true
		}
	case *query.FunctionCall:
		if strings.EqualFold(e.Name, "UNIX_TIMESTAMP") && len(e.Args) == 1 {
			// Eleven integer digits and the fraction: MySQL's
			// DECIMAL(17,6) for UNIX_TIMESTAMP(?).
			if s, k := scaleOf(e, lookup, depth+1); k == scaleDecimal {
				return 11 + s, true
			}
		}
		if p, ok := branchDecimalPrecision(e, lookup, depth); ok {
			return capP(p), true
		}
		if p, ok := roundDecimalPrecision(e, lookup, depth); ok {
			return capP(p), true
		}
		if strings.EqualFold(e.Name, "MOD") && len(e.Args) == 2 {
			return decimalPrecision(&query.BinaryExpr{Left: e.Args[0], Operator: query.TokenPercent, Right: e.Args[1]}, lookup, depth+1)
		}
		switch strings.ToUpper(e.Name) {
		case "ROUND", "TRUNCATE":
			if len(e.Args) >= 1 {
				if _, k := scaleOf(e.Args[0], lookup, depth+1); k == scaleInteger {
					// A BIGINT result counts BIGINT's digits: a -
					// ROUND(3, 3) is DECIMAL(33,12) for a DECIMAL(32,12) a.
					return 20, true
				}
			}
		case "FLOOR", "CEIL", "CEILING":
			if len(e.Args) == 1 {
				n, ok := floorCeilDigits(e.Args[0], lookup, depth+1)
				if ok && n <= 18 {
					// A BIGINT result counts BIGINT's digits: c -
					// CEIL(0.5) is DECIMAL(23,2) for a DECIMAL(10,2) c.
					return 20, true
				}
				if !ok {
					if _, k := scaleOf(e.Args[0], lookup, depth+1); k == scaleInteger {
						return 20, true // CEIL(int_col) is a BIGINT
					}
				}
				return n, ok
			}
		}
		if p, ok := integerFunctionPrecision(e); ok {
			return p, true
		}
		if len(e.Args) != 1 || (e.Distinct && !distinctKeepsType(e.Name)) {
			return 0, false
		}
		p, ok := decimalPrecision(e.Args[0], lookup, depth+1)
		if !ok {
			return 0, false
		}
		switch strings.ToUpper(e.Name) {
		case "SUM":
			return capP(p + 22), true
		case "AVG":
			return capP(p + catalog.DivPrecisionIncrement()), true
		case "MIN", "MAX", "ABS":
			return p, true
		}
	case *query.WindowExpr:
		// SUM(d) OVER (...) is typed as SUM(d): DECIMAL(p+22, s).
		switch strings.ToUpper(e.Function) {
		case "SUM", "AVG", "MIN", "MAX":
			return decimalPrecision(&query.FunctionCall{Name: e.Function, Args: e.Args}, lookup, depth+1)
		case "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
			// The value's own type: LAG(DECIMAL(8,2)) is DECIMAL(8,2).
			if len(e.Args) > 0 {
				return decimalPrecision(e.Args[0], lookup, depth+1)
			}
		}
	case *query.CaseExpr:
		// The most integer digits plus the largest scale of the
		// branches; a missing ELSE or a NULL branch adds nothing.
		results := make([]query.Expression, 0, len(e.Whens)+1)
		for _, w := range e.Whens {
			results = append(results, w.Result)
		}
		if e.Else != nil {
			results = append(results, e.Else)
		}
		digits, scale, seen := 0, 0, false
		for _, r := range results {
			if _, isNull := r.(*query.NullLiteral); isNull {
				continue
			}
			p, ok := decimalPrecision(r, lookup, depth+1)
			if !ok {
				return 0, false
			}
			s, k := scaleOf(r, lookup, depth+1)
			if k == scaleUnknown {
				return 0, false
			}
			digits, scale, seen = maxInt(digits, p-s), maxInt(scale, s), true
		}
		if seen {
			return capP(digits + scale), true
		}
	}
	return 0, false
}

// branchDecimalPrecision is the precision of COALESCE/IFNULL/IF/NULLIF/
// GREATEST/LEAST over DECIMAL and integer values: the most integer digits
// plus the largest scale (IFNULL(DECIMAL(5,2), DECIMAL(6,4)) is (7,4)).
func branchDecimalPrecision(e query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	branches, ok := valueBranches(e)
	if !ok {
		return 0, false
	}
	digits, scale := 0, 0
	for _, b := range branches {
		p, ok := decimalPrecision(b, lookup, depth+1)
		if !ok {
			return 0, false
		}
		s, k := scaleOf(b, lookup, depth+1)
		if k == scaleUnknown {
			return 0, false
		}
		digits = maxInt(digits, p-s)
		scale = maxInt(scale, s)
	}
	return digits + scale, true
}

// roundDecimalPrecision is the precision of ROUND/TRUNCATE(x[, n]) of a
// DECIMAL x(p,s) and a constant n: x's when n >= s, else p - s + max(n, 0),
// plus one for ROUND's carry (ROUND(DECIMAL(5,2), 1) is (5,1),
// TRUNCATE(DECIMAL(5,2), 1) (4,1)).
func roundDecimalPrecision(e *query.FunctionCall, lookup func(qualifier, column string) string, depth int) (int, bool) {
	name := strings.ToUpper(e.Name)
	if (name != "ROUND" && name != "TRUNCATE") || len(e.Args) < 1 || len(e.Args) > 2 {
		return 0, false
	}
	s, k := scaleOf(e.Args[0], lookup, depth+1)
	if k != scaleDecimal {
		return 0, false
	}
	p, ok := decimalPrecision(e.Args[0], lookup, depth+1)
	if !ok {
		return 0, false
	}
	n := 0
	if len(e.Args) == 2 {
		lit, ok := e.Args[1].(*query.NumberLiteral)
		if !ok || lit.Value != float64(int(lit.Value)) {
			return p, true
		}
		n = int(lit.Value)
	}
	if n >= s {
		return p, true
	}
	out := p - s + maxInt(n, 0)
	if name == "ROUND" {
		out++
	}
	return maxInt(out, 1), true
}

// decimalType is DECIMAL(p,s) for expr: its precision when known, else 65.
func decimalType(expr query.Expression, lookup func(qualifier, column string) string, scale int) string {
	p, ok := decimalPrecision(expr, lookup, 0)
	if !ok || p < scale || p < 1 {
		p = 65
	}
	return fmt.Sprintf("DECIMAL(%d,%d)", p, scale)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// commonSetOpType is the type MySQL gives a set operation column whose
// branches have the declared types a and b, for the pairs the engine
// types: DATE, DATETIME and TIMESTAMP give DATETIME (the larger
// precision), integers and DECIMALs give a DECIMAL wide enough for both
// (INT UNION DECIMAL(5,1) prints 12 as 12.0). Other pairs are "" (typed
// from the values).
func commonSetOpType(a, b string) string {
	// A temporal expression counts with its static type: DATE UNION
	// DATE_ADD(d, INTERVAL 1 SECOND) is DATETIME, and its DATE values are
	// widened (widenSetOpDates).
	if st := temporalDeclStatic(a); st != "" {
		a = st
	}
	if st := temporalDeclStatic(b); st != "" {
		b = st
	}
	if t, ok := binarySetOpType(a, b); ok {
		return t
	}
	ka, pa, sa := setOpTypeParts(a)
	kb, pb, sb := setOpTypeParts(b)
	// A temporal type beside a character type is a string of its display
	// length (DATE 10, DATETIME(2) 22), CHAR beside a CHAR, as MySQL
	// makes it: DATE UNION VARCHAR(3) is varchar(10).
	// A YEAR beside a DATE, DATETIME or TIME makes both strings too
	// (varchar(10)), and beside a number it merges as an integer of four
	// digits taking the other integer's type (YEAR UNION TINYINT is
	// tinyint).
	if ka == "YEAR" && (kb == "DATE" || kb == "DATETIME" || kb == "TIME") || kb == "YEAR" && (ka == "DATE" || ka == "DATETIME" || ka == "TIME") {
		ka, pa, sa = temporalAsCharacter(ka, pa, sa)
		kb, pb, sb = temporalAsCharacter(kb, pb, sb)
	}
	// A number beside a character or temporal type is a string of its
	// display length (INT 11, DECIMAL(6,2) 8, DOUBLE 22), CHAR beside a
	// CHAR, the temporal side a string too: INT UNION VARCHAR(3) is
	// varchar(11), FLOAT UNION DATE varchar(12).
	if isNumberSetOpKind(ka) && (isCharacterSetOpKind(kb) || isTemporalSetOpKind(kb)) {
		ka, pa, sa = numberAsCharacter(a, ka, pa, sa)
		kb, pb, sb = temporalAsCharacter(kb, pb, sb)
	}
	if isNumberSetOpKind(kb) && (isCharacterSetOpKind(ka) || isTemporalSetOpKind(ka)) {
		kb, pb, sb = numberAsCharacter(b, kb, pb, sb)
		ka, pa, sa = temporalAsCharacter(ka, pa, sa)
	}
	if isCharacterSetOpKind(kb) {
		ka, pa, sa = temporalAsCharacter(ka, pa, sa)
	}
	if isCharacterSetOpKind(ka) {
		kb, pb, sb = temporalAsCharacter(kb, pb, sb)
	}
	switch {
	case ka == "YEAR" && kb == "INT" && b != intDecl && b != intUnsignedDecl:
		return yearBesideInteger(b)
	case kb == "YEAR" && ka == "INT" && a != intDecl && a != intUnsignedDecl:
		return yearBesideInteger(a)
	}
	if ka == "YEAR" {
		ka, pa = "INT", 4
	}
	if kb == "YEAR" {
		kb, pb = "INT", 4
	}
	switch {
	case ka == "" || kb == "":
		return ""
	case ka == "DATE" && kb == "DATE":
		return "DATE"
	case (ka == "DATE" || ka == "DATETIME") && (kb == "DATE" || kb == "DATETIME"):
		if fsp := maxInt(sa, sb); fsp > 0 {
			return fmt.Sprintf("DATETIME(%d)", fsp)
		}
		return "DATETIME"
	case ka == "TIME" && kb == "TIME":
		if fsp := maxInt(sa, sb); fsp > 0 {
			return fmt.Sprintf("TIME(%d)", fsp)
		}
		return "TIME"
	case (ka == "TIME" || ka == "DATE" || ka == "DATETIME") && (kb == "TIME" || kb == "DATE" || kb == "DATETIME"):
		// A TIME beside a date: a DATETIME whose TIME values read on the
		// statement's day (widenSetOpDates), as MySQL types it.
		if fsp := maxInt(sa, sb); fsp > 0 {
			return fmt.Sprintf("DATETIME(%d)", fsp)
		}
		return "DATETIME"
	case ka == "DOUBLE" || kb == "DOUBLE":
		if (ka == "DOUBLE" || ka == "FLOAT" || ka == "INT" || ka == "DECIMAL") && (kb == "DOUBLE" || kb == "FLOAT" || kb == "INT" || kb == "DECIMAL") {
			return "DOUBLE"
		}
		return ""
	case ka == "FLOAT" || kb == "FLOAT":
		// MySQL's type merge, which depends on the order: FLOAT stays
		// FLOAT beside TINYINT, SMALLINT and MEDIUMINT, and after it
		// beside BIGINT and integer literals too; it is DOUBLE beside an
		// INT (signed or not) or a DECIMAL, and after a BIGINT or an
		// integer literal.
		other, op, otherDecl, otherFirst := kb, pb, b, false
		if kb == "FLOAT" {
			other, op, otherDecl, otherFirst = ka, pa, a, true
		}
		switch other {
		case "FLOAT":
			return "FLOAT"
		case "DECIMAL":
			return "DOUBLE"
		case "INT":
			literal := otherDecl == intDecl || otherDecl == intUnsignedDecl
			switch {
			case op == 10 && !literal:
				return "DOUBLE"
			case otherFirst && (literal || op >= 19):
				return "DOUBLE"
			}
			return "FLOAT"
		}
		return ""
	case ka == "INT" && kb == "INT":
		// Two integer types make the larger one, an integer literal
		// counting as BIGINT (MySQL: SMALLINT with INT is int, INT with
		// 2 bigint); the column was untyped, so AVG over it was a double.
		if a == intDecl || a == intUnsignedDecl || b == intDecl || b == intUnsignedDecl {
			// A BIGINT UNSIGNED beside a signed integer literal is
			// DECIMAL(20,0): no BIGINT holds both.
			for _, pair := range [2][2]string{{a, b}, {b, a}} {
				if l, u := integerTypeLevel(pair[0]); l == len(integerLevelNames) && u && pair[1] == intDecl {
					return "DECIMAL(20,0)"
				}
			}
			return "BIGINT"
		}
		la, ua := integerTypeLevel(a)
		lb, ub := integerTypeLevel(b)
		if la > 0 && lb > 0 && ua != ub {
			// Signed beside unsigned: the smallest signed type holding
			// both (TINYINT UNSIGNED with TINYINT is SMALLINT, BIGINT
			// UNSIGNED with BIGINT DECIMAL(20,0)), as MySQL merges them.
			level := la
			if ua {
				level = la + 1
			}
			if other := lb + boolInt(ub); other > level {
				level = other
			}
			if level > len(integerLevelNames) {
				return "DECIMAL(20,0)"
			}
			return integerLevelNames[level-1]
		}
		if pb > pa {
			return b
		}
		return a
	case (ka == "TEXT" || kb == "TEXT") && (ka == "CHAR" || ka == "VARCHAR" || ka == "ENUM" || ka == "TEXT") && (kb == "CHAR" || kb == "VARCHAR" || kb == "ENUM" || kb == "TEXT"):
		// A TEXT type beside character types: the text type holding the
		// longest length in utf8mb4's four bytes a character (TEXT UNION
		// TEXT is MEDIUMTEXT, TINYTEXT UNION VARCHAR(5) TEXT), as MySQL
		// makes it.
		switch bytes := int64(maxInt(pa, pb)) * 4; {
		case bytes <= 65535:
			return "TEXT"
		case bytes <= 16777215:
			return "MEDIUMTEXT"
		}
		return "LONGTEXT"
	case (ka == "CHAR" || ka == "VARCHAR" || ka == "ENUM") && (kb == "CHAR" || kb == "VARCHAR" || kb == "ENUM"):
		// Character types make the longer length, CHAR only when both
		// are, an ENUM or SET (kind ENUM, its display length) counting as
		// CHAR beside a CHAR and as VARCHAR otherwise (MySQL: VARCHAR(4)
		// UNION 'z' is varchar(4), it was TEXT; SET UNION CHAR(2) is
		// char(4), ENUM UNION the same ENUM varchar(n)).
		if (ka == "CHAR" || kb == "CHAR") && ka != "VARCHAR" && kb != "VARCHAR" && (ka != "ENUM" || kb != "ENUM") {
			return fmt.Sprintf("CHAR(%d)", maxInt(pa, pb))
		}
		return fmt.Sprintf("VARCHAR(%d)", maxInt(pa, pb))
	case (ka == "INT" || ka == "DECIMAL") && (kb == "INT" || kb == "DECIMAL") && (ka == "DECIMAL" || kb == "DECIMAL"):
		scale := maxInt(sa, sb)
		digits := maxInt(pa-sa, pb-sb)
		p := digits + scale
		if p > 65 {
			p = 65
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", p, scale)
	}
	return ""
}

// yearBesideInteger is the type of a set operation column with a YEAR
// beside integer type t: t, as MySQL makes it, but none for a TINYINT
// (MySQL clips the years to 127 then; the column is typed by its values).
func yearBesideInteger(t string) string {
	if level, _ := integerTypeLevel(t); level == 1 {
		return ""
	}
	return t
}

// isNumberSetOpKind reports a number kind of setOpTypeParts.
func isNumberSetOpKind(k string) bool {
	return k == "INT" || k == "DECIMAL" || k == "FLOAT" || k == "DOUBLE"
}

// isTemporalSetOpKind reports a date or time kind of setOpTypeParts.
func isTemporalSetOpKind(k string) bool {
	return k == "DATE" || k == "DATETIME" || k == "TIME"
}

// numberAsCharacter is a number of declared type t (kind k, precision p,
// scale s from setOpTypeParts) as the character kind ENUM (CHAR beside
// CHAR, VARCHAR otherwise) of its display length, as MySQL counts it
// beside a string: integers by their digits and sign (TINYINT 4, INT
// UNSIGNED 10), DECIMAL(p,s) p plus a point and a sign, FLOAT 12,
// DOUBLE 22.
func numberAsCharacter(t, k string, p, s int) (string, int, int) {
	unsigned := strings.Contains(strings.ToUpper(t), "UNSIGNED")
	switch {
	case t == intDecl:
		return "ENUM", 11, 0 // an INT function: IFNULL(id, 0)
	case t == intUnsignedDecl:
		return "ENUM", 10, 0
	}
	switch k {
	case "INT":
		if level, uns := integerTypeLevel(t); level > 0 {
			signed := []int{4, 6, 9, 11, 20}
			if uns {
				return "ENUM", []int{3, 5, 8, 10, 20}[level-1], 0
			}
			return "ENUM", signed[level-1], 0
		}
		return "ENUM", 20, 0
	case "DECIMAL":
		n := p
		if s > 0 {
			n++
		}
		if !unsigned {
			n++
		}
		return "ENUM", n, 0
	case "FLOAT":
		return "ENUM", 12, 0
	case "DOUBLE":
		return "ENUM", 22, 0
	}
	return k, p, s
}

// isCharacterSetOpKind reports a character kind of setOpTypeParts.
func isCharacterSetOpKind(k string) bool {
	return k == "CHAR" || k == "VARCHAR" || k == "ENUM" || k == "TEXT"
}

// temporalAsCharacter is a temporal kind of setOpTypeParts as the
// character kind ENUM (CHAR beside CHAR, VARCHAR otherwise) of its
// display length; other kinds are returned unchanged.
func temporalAsCharacter(k string, p, s int) (string, int, int) {
	switch k {
	case "YEAR":
		return "ENUM", 4, 0
	case "DATE":
		return "ENUM", 10, 0
	case "DATETIME", "TIME":
		n := 19
		if k == "TIME" {
			n = 10
		}
		if s > 0 {
			n += s + 1
		}
		return "ENUM", n, 0
	}
	return k, p, s
}

// integerLevelNames are the integer types by size.
var integerLevelNames = []string{"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT"}

// integerTypeLevel is a declared integer type's size (1 TINYINT ... 5
// BIGINT, 0 for another type) and whether it is UNSIGNED.
func integerTypeLevel(t string) (int, bool) {
	u := strings.ToUpper(strings.TrimSpace(t))
	base := u
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	if base == "INTEGER" {
		base = "INT"
	}
	for i, n := range integerLevelNames {
		if base == n {
			return i + 1, strings.Contains(u, "UNSIGNED") || strings.Contains(u, "ZEROFILL")
		}
	}
	return 0, false
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// setOpTypeParts classifies a declared type for commonSetOpType: kind
// DATE (DATE), DATETIME (DATETIME/TIMESTAMP, scale = fsp), TIME (scale =
// fsp), INT (integer
// types, precision = their digits) or DECIMAL (precision, scale); "" for
// any other type.
func setOpTypeParts(t string) (kind string, precision, scale int) {
	if strings.HasPrefix(t, setOpTextMarker) {
		n, _ := strconv.Atoi(t[len(setOpTextMarker):])
		return "TEXT", n, 0
	}
	if t == intDecl || t == intUnsignedDecl || t == yearAggDecl || t == yearColumnAggDecl {
		// An integer literal or function (SELECT 1 UNION SELECT 2.5 is
		// DECIMAL: 1.0 and 2.5).
		return "INT", 10, 0
	}
	u := strings.ToUpper(strings.TrimSpace(t))
	base, args := u, ""
	if i := strings.IndexByte(u, '('); i >= 0 {
		base, args = strings.TrimSpace(u[:i]), u[i+1:]
		if j := strings.IndexByte(args, ')'); j >= 0 {
			args = args[:j]
		}
	}
	if sp := strings.IndexByte(base, ' '); sp > 0 {
		base = base[:sp] // TINYINT UNSIGNED, DOUBLE PRECISION
	}
	nums := func() []int {
		var out []int
		for _, p := range strings.Split(args, ",") {
			if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil {
				out = append(out, n)
			}
		}
		return out
	}
	switch base {
	case "CHAR", "VARCHAR":
		// Only a plain CHAR(n)/VARCHAR(n): a character set or collation
		// of its own leaves the column to its values.
		if n := nums(); len(n) == 1 && strings.HasSuffix(u, ")") {
			return base, n[0], 0
		}
		return "", 0, 0
	case "FLOAT", "DOUBLE", "REAL":
		// Only the plain types (FLOAT(M,D) and DOUBLE(M,D) keep their
		// digits, which these rules do not follow).
		switch {
		case u == "FLOAT" || u == "FLOAT UNSIGNED":
			return "FLOAT", 0, 0
		case u == "DOUBLE" || u == "REAL" || u == "DOUBLE PRECISION" || u == "DOUBLE UNSIGNED":
			return "DOUBLE", 0, 0
		}
		switch n := nums(); {
		case len(n) == 1 && base == "FLOAT":
			if n[0] <= 24 {
				return "FLOAT", 0, 0
			}
			return "DOUBLE", 0, 0
		case len(n) == 2 && strings.HasSuffix(u, ")"):
			// FLOAT(M,D) beside another type merges as a FLOAT
			// (FLOAT UNION FLOAT(5,2) is float).
			if base == "FLOAT" {
				return "FLOAT", 0, 0
			}
			return "DOUBLE", 0, 0
		}
		return "", 0, 0
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT":
		// Only the plain types, by their length in characters (a
		// character set or collation of its own leaves the column to its
		// values). LONGTEXT's length passes an int on 32 bits: capped.
		if base == "LONGTEXT" && plainLongText(u) != u {
			if n, ok := typeLength(u); ok {
				return "TEXT", n, 0 // a string function's longTextDecl
			}
		}
		if u != base {
			return "", 0, 0
		}
		return "TEXT", map[string]int{"TINYTEXT": 255, "TEXT": 65535, "MEDIUMTEXT": 16777215, "LONGTEXT": 1 << 30}[base], 0
	case "ENUM", "SET":
		// A VARCHAR of its display length (ENUM('a','bb') UNION v2 is
		// varchar(2)), unless it names a collation of its own.
		if strings.HasSuffix(u, ")") {
			hint := declaredHint(t)
			if open := strings.IndexByte(hint, '('); open > 0 {
				if n, err := strconv.Atoi(strings.TrimSuffix(hint[open+1:], ")")); err == nil {
					return "ENUM", n, 0
				}
			}
		}
		return "", 0, 0
	case "DATE":
		return "DATE", 0, 0
	case "YEAR":
		return "YEAR", 4, 0
	case "DATETIME", "TIMESTAMP":
		if n := nums(); len(n) == 1 {
			return "DATETIME", 0, n[0]
		}
		return "DATETIME", 0, 0
	case "TIME":
		if n := nums(); len(n) == 1 {
			return "TIME", 0, n[0]
		}
		return "TIME", 0, 0
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT":
		digits := map[string]int{"TINYINT": 3, "SMALLINT": 5, "MEDIUMINT": 8, "INT": 10, "INTEGER": 10, "BIGINT": 19}[base]
		if strings.Contains(u, "UNSIGNED") && base == "BIGINT" {
			digits = 20
		}
		return "INT", digits, 0
	case "DECIMAL", "NUMERIC":
		n := nums()
		switch len(n) {
		case 2:
			return "DECIMAL", n[0], n[1]
		case 1:
			return "DECIMAL", n[0], 0
		}
		return "DECIMAL", 10, 0
	}
	return "", 0, 0
}

// withoutTextColumns is types with the columns text marks left out
// (types itself when text marks none of them), for widenSetOpDates.
func withoutTextColumns(types []string, text []bool) []string {
	var out []string
	for i := range types {
		if i < len(text) && text[i] && types[i] != "" {
			if out == nil {
				out = append([]string(nil), types...)
			}
			out[i] = ""
		}
	}
	if out == nil {
		return types
	}
	return out
}

// widenSetOpDates rewrites DATE values of a set operation column typed
// DATETIME(fsp) to date-times ('1972-10-22' is '1972-10-22 00:00:00'), as
// MySQL converts the DATE branch, and pads the date-times and times of a
// DATETIME(fsp)/TIME(fsp) column to fsp digits, as MySQL converts a
// branch of fewer digits: DATETIME UNION DATETIME(3) gave '... 00:00:00'
// and '... 00:00:00.000' as two rows.
func widenSetOpDates(rows [][]interface{}, declTypes []string) {
	for i, t := range declTypes {
		kind, _, fsp := setOpTypeParts(t)
		if kind != "DATETIME" && (kind != "TIME" || fsp == 0) {
			continue
		}
		for _, row := range rows {
			if i >= len(row) {
				continue
			}
			var text string
			switch v := row[i].(type) {
			case string:
				text = v
			case fmt.Stringer:
				text = v.String()
			default:
				continue
			}
			if out, ok := catalog.PadTemporalDigits(text, kind == "TIME", fsp); ok {
				row[i] = out
			}
		}
	}
}

// maxViewTypingDepth bounds views typed through other views.
const maxViewTypingDepth = 16

// viewDepthKey is a pseudo CTE entry counting the views being typed (a
// name no CTE can have).
const viewDepthKey = "\x00view depth"

func viewTypingDepth(ctes map[string]resultSource) int {
	return len(ctes[viewDepthKey].cols)
}

// withViewDepth is the CTE map a view body is typed with: none of the
// statement's CTEs (a view reads tables), the view depth one deeper.
func withViewDepth(ctes map[string]resultSource) map[string]resultSource {
	out := make(map[string]resultSource, 1)
	d := ctes[viewDepthKey]
	d.cols = append(append([]string(nil), d.cols...), "")
	out[viewDepthKey] = d
	return out
}

// starOfOneTable is the visible column names of SELECT * over a single
// base table.
func (db *DB) starOfOneTable(sel *query.SelectStmt, star *query.StarExpr, ctes map[string]resultSource) ([]string, bool) {
	if len(sel.Joins) > 0 || sel.From == nil || sel.From.JoinGroup != nil || sel.From.JSONTable != nil {
		return nil, false
	}
	if star.Table != "" && !strings.EqualFold(star.Table, sel.From.Name) && !strings.EqualFold(star.Table, sel.From.Alias) {
		return nil, false
	}
	if u, isSetOp := sel.From.SubqueryStmt.(*query.UnionStmt); isSetOp && sel.From.Subquery == nil {
		// SELECT * of a derived set operation (a view over UNION is
		// stored so): the first branch's columns.
		src, ok := db.setOpResultSource(u, ctes)
		return src.cols, ok
	}
	if sel.From.SubqueryStmt != nil {
		return nil, false
	}
	if sub := sel.From.Subquery; sub != nil {
		// SELECT * of a derived table, which is also how a derived
		// table's WITH body is inlined ((WITH s AS (...) SELECT * FROM
		// s) t): its columns. Without them the statement went untyped,
		// and a COM_STMT_PREPARE probe (no rows) declared COUNT(*) over
		// it a VARCHAR, so Prisma read Umami's paged counts as strings.
		src, ok := db.derivedResultSource(sub, ctes)
		return src.cols, ok
	}
	if sel.From.Name == "" {
		return nil, false
	}
	if cte, ok := ctes[strings.ToLower(sel.From.Name)]; ok {
		return cte.cols, true // SELECT * of an earlier CTE
	}
	names, _, invisible, ok := db.catalog.DeclaredColumnTypes(sel.From.Name)
	if !ok {
		// SELECT * of a view: its body's columns (typed like the view).
		if body, err := db.catalog.GetView(sel.From.Name); err == nil && body != nil && viewTypingDepth(ctes) < maxViewTypingDepth {
			if src, ok := db.derivedResultSource(body, withViewDepth(ctes)); ok {
				return src.cols, true
			}
		}
		return nil, false
	}
	var out []string
	for i, n := range names {
		if i < len(invisible) && invisible[i] {
			continue
		}
		out = append(out, n)
	}
	return out, true
}

// subqueryQualifier is the qualifier scaleOf passes to lookup for a scalar
// subquery (the column is the subquery's pointer, %p).
const subqueryQualifier = "\x00subquery"

// collectScalarSubqueries records the scalar subqueries of expressions in
// the arithmetic shapes scaleOf reads, keyed by pointer.
func collectScalarSubqueries(e query.Expression, out map[string]*query.SubqueryExpr, depth int) {
	if depth > 32 {
		return
	}
	switch x := e.(type) {
	case *query.SubqueryExpr:
		out[fmt.Sprintf("%p", x)] = x
	case *query.AliasExpr:
		collectScalarSubqueries(x.Expr, out, depth+1)
	case *query.BinaryExpr:
		collectScalarSubqueries(x.Left, out, depth+1)
		collectScalarSubqueries(x.Right, out, depth+1)
	case *query.UnaryExpr:
		collectScalarSubqueries(x.Expr, out, depth+1)
	case *query.FunctionCall:
		for _, a := range x.Args {
			collectScalarSubqueries(a, out, depth+1)
		}
	case *query.CaseExpr:
		for _, w := range x.Whens {
			collectScalarSubqueries(w.Result, out, depth+1)
		}
		collectScalarSubqueries(x.Else, out, depth+1)
	}
}

// scalarSubqueryType is the declared type of a scalar subquery's single
// column ("" when unknown); COUNT is a BIGINT.
func (db *DB) scalarSubqueryType(sub *query.SubqueryExpr, ctes map[string]resultSource, outerScopes []outerResultScope) string {
	if sub == nil || sub.Query == nil || len(sub.Query.Columns) != 1 {
		return ""
	}
	// The statement's CTEs and enclosing scopes are visible to the subquery.
	if types := db.declaredResultInfoWithOuter(sub.Query, []string{""}, ctes, outerScopes).types; len(types) == 1 && types[0] != "" {
		return types[0]
	}
	col := sub.Query.Columns[0]
	if a, ok := col.(*query.AliasExpr); ok {
		col = a.Expr
	}
	if fc, ok := col.(*query.FunctionCall); ok && strings.EqualFold(fc.Name, "COUNT") {
		return "BIGINT"
	}
	return ""
}

// paramQualifier is the qualifier scaleOf passes to lookup for a
// placeholder (the column is its index); paramTypesKey holds the bound
// arguments' types in the CTE map (a name no CTE can have).
const (
	paramQualifier = "\x00param"
	paramTypesKey  = "\x00params"
)

// declaredResultTypesForArgs is declaredResultTypesWith with the statement's
// bound arguments: integer arguments type their placeholders.
func (db *DB) declaredResultTypesForArgs(stmt *query.SelectStmt, columns []string, args []interface{}) declaredResult {
	var ctes map[string]resultSource
	for i, a := range args {
		switch a.(type) {
		case int64, int, int32, uint64, uint32:
			if ctes == nil {
				ctes = map[string]resultSource{paramTypesKey: {types: make([]string, len(args))}}
			}
			ctes[paramTypesKey].types[i] = "BIGINT"
		case float64, float32:
			if ctes == nil {
				ctes = map[string]resultSource{paramTypesKey: {types: make([]string, len(args))}}
			}
			ctes[paramTypesKey].types[i] = "DOUBLE"
		case query.Decimal:
			if ctes == nil {
				ctes = map[string]resultSource{paramTypesKey: {types: make([]string, len(args))}}
			}
			ctes[paramTypesKey].types[i] = "DECIMAL(65,30)" // a decimal string in arithmetic
		}
	}
	res := db.declaredResultInfo(stmt, columns, ctes)
	// A bare placeholder bound to a DECIMAL is the value with its own
	// digits (SELECT ? of a DECIMAL user variable 1.50 is 1.50), the
	// DECIMAL(65,30) type being an operand's.
	for j, item := range stmt.Columns {
		if a, ok := item.(*query.AliasExpr); ok {
			item = a.Expr
		}
		ph, ok := item.(*query.PlaceholderExpr)
		if !ok || ph.Index < 0 || ph.Index >= len(args) {
			continue
		}
		d, ok := args[ph.Index].(query.Decimal)
		if !ok {
			continue
		}
		slot := j
		if j < len(res.slots) {
			slot = res.slots[j]
		}
		if slot < len(res.types) && res.types[slot] == "DECIMAL(65,30)" {
			frac := 0
			if dot := strings.IndexByte(string(d), '.'); dot >= 0 {
				frac = len(d) - dot - 1
			}
			res.types[slot] = fmt.Sprintf("DECIMAL(65,%d)", frac)
		}
	}
	return res
}

// temporalFSP is the fractional-second precision of a DATETIME(n),
// TIMESTAMP(n) or TIME(n) type (0 for others).
func temporalFSP(typ string) int {
	upper := strings.ToUpper(strings.TrimSpace(typ))
	switch hintBase(upper) {
	case "DATETIME", "TIMESTAMP", "TIME":
	default:
		return 0
	}
	open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')')
	if open < 0 || end <= open {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(upper[open+1 : end]))
	if err != nil || n < 0 || n > 6 {
		return 0
	}
	return n
}

// mixedDateDatetime reports an expression choosing between DATE and
// DATETIME/TIMESTAMP columns (COALESCE, IFNULL, IF, CASE, GREATEST,
// LEAST, and MIN/MAX of one): MySQL types it DATETIME, so a DATE value
// prints with 00:00:00.
func mixedDateDatetimeType(e query.Expression, lookup func(qualifier, column string) string) (string, bool) {
	fsp := -1
	if !mixedDateDatetimeFSP(e, lookup, &fsp) {
		return "", false
	}
	if fsp > 0 {
		return fmt.Sprintf("DATETIME(%d)", fsp), true
	}
	return "DATETIME", true
}

// mixedDateDatetimeFSP is mixedDateDatetime noting the widest
// fractional-second precision of the DATETIME branches in *fsp.
func mixedDateDatetimeFSP(e query.Expression, lookup func(qualifier, column string) string, fsp *int) bool {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	if fc, ok := e.(*query.FunctionCall); ok && len(fc.Args) == 1 {
		if n := strings.ToUpper(fc.Name); n == "MIN" || n == "MAX" {
			return mixedDateDatetimeFSP(fc.Args[0], lookup, fsp)
		}
	}
	if !mixedDateDatetime(e, lookup) {
		return false
	}
	for _, b := range temporalBranches(e) {
		var typ string
		switch c := b.(type) {
		case *query.Identifier:
			typ = lookup("", c.Name)
		case *query.QualifiedIdentifier:
			typ = lookup(c.Table, c.Column)
		}
		if n := temporalFSP(typ); n > *fsp {
			*fsp = n
		}
	}
	return true
}

// temporalBranches are the operands mixedDateDatetime compares.
func temporalBranches(e query.Expression) []query.Expression {
	switch x := e.(type) {
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "COALESCE", "IFNULL", "GREATEST", "LEAST":
			return x.Args
		case "IF":
			if len(x.Args) == 3 {
				return x.Args[1:]
			}
		}
	case *query.CaseExpr:
		var out []query.Expression
		for _, w := range x.Whens {
			out = append(out, w.Result)
		}
		if x.Else != nil {
			out = append(out, x.Else)
		}
		return out
	}
	return nil
}

func mixedDateDatetime(e query.Expression, lookup func(qualifier, column string) string) bool {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	var branches []query.Expression
	switch x := e.(type) {
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "COALESCE", "IFNULL", "GREATEST", "LEAST":
			branches = x.Args
		case "IF":
			if len(x.Args) == 3 {
				branches = x.Args[1:]
			}
		case "MIN", "MAX":
			if len(x.Args) == 1 {
				return mixedDateDatetime(x.Args[0], lookup)
			}
		}
	case *query.CaseExpr:
		for _, w := range x.Whens {
			branches = append(branches, w.Result)
		}
		if x.Else != nil {
			branches = append(branches, x.Else)
		}
	}
	// GREATEST/LEAST compare as the temporal type whatever the other
	// arguments are; the other functions return one of their branches,
	// and a branch that is no date or time ('x') makes the result a
	// string (MySQL prints the DATE values as dates).
	choosing := true
	if fc, ok := e.(*query.FunctionCall); ok {
		if n := strings.ToUpper(fc.Name); n == "GREATEST" || n == "LEAST" {
			choosing = false
		}
	}
	date, datetime := false, false
	for _, b := range branches {
		var typ string
		switch c := b.(type) {
		case *query.Identifier:
			typ = lookup("", c.Name)
		case *query.QualifiedIdentifier:
			typ = lookup(c.Table, c.Column)
		case *query.NullLiteral:
			continue
		default:
			if choosing && !temporalExpr(b, lookup) {
				return false
			}
			continue
		}
		switch hintBase(strings.ToUpper(typ)) {
		case "DATE":
			date = true
		case "DATETIME", "TIMESTAMP":
			datetime = true
		default:
			if choosing {
				return false
			}
		}
	}
	return date && datetime
}

// coalescedStarTypes types SELECT * of a join chain with USING or NATURAL
// joins in MySQL's column order: each such join lists the common columns
// first (in the left side's order, typed by it), then the left side's
// other columns, then the right side's. The plain concatenation of the
// tables' columns typed the columns after a common one by their
// neighbors' types (a DECIMAL(8,2) lost its scale). ok is false for
// chains it does not cover (RIGHT/FULL USING joins, join groups, tables
// whose columns are not known).
func coalescedStarTypes(stmt *query.SelectStmt, sources []resultSource) ([]string, bool) {
	if stmt.From == nil || stmt.From.JoinGroup != nil || len(sources) != 1+len(stmt.Joins) {
		return nil, false
	}
	coalesces := false
	for _, j := range stmt.Joins {
		if j.Table == nil || j.Table.JoinGroup != nil {
			return nil, false
		}
		if len(j.Using) > 0 || j.Natural {
			if j.Type == query.TokenRight || j.Type == query.TokenFull || j.Type == query.TokenOuter {
				return nil, false
			}
			coalesces = true
		}
	}
	if !coalesces {
		return nil, false
	}
	type col struct{ name, typ string }
	visible := func(s resultSource) []col {
		var out []col
		for i, c := range s.cols {
			if i < len(s.invisible) && s.invisible[i] {
				continue
			}
			typ := ""
			if i < len(s.types) {
				typ = s.types[i]
			}
			out = append(out, col{c, typ})
		}
		return out
	}
	left := visible(sources[0])
	for k, j := range stmt.Joins {
		right := visible(sources[k+1])
		if len(j.Using) == 0 && !j.Natural {
			left = append(left, right...)
			continue
		}
		common := map[string]bool{}
		if j.Natural {
			inRight := map[string]bool{}
			for _, c := range right {
				inRight[strings.ToLower(c.name)] = true
			}
			for _, c := range left {
				if inRight[strings.ToLower(c.name)] {
					common[strings.ToLower(c.name)] = true
				}
			}
		} else {
			for _, u := range j.Using {
				common[strings.ToLower(u)] = true
			}
		}
		var first, rest []col
		for _, c := range left {
			if common[strings.ToLower(c.name)] {
				first = append(first, c)
			} else {
				rest = append(rest, c)
			}
		}
		for _, c := range right {
			if !common[strings.ToLower(c.name)] {
				rest = append(rest, c)
			}
		}
		left = append(first, rest...)
	}
	out := make([]string, len(left))
	for i, c := range left {
		out[i] = c.typ
	}
	return out, true
}

// distinctKeepsType reports the aggregates whose DISTINCT form has the
// plain form's type: SUM(DISTINCT d) is SUM(d)'s DECIMAL.
func distinctKeepsType(name string) bool {
	switch strings.ToUpper(name) {
	case "SUM", "AVG", "MIN", "MAX":
		return true
	}
	return false
}

// currentTimeFunctionType is the type of the current-time functions:
// NOW(n) and its synonyms DATETIME(n), CURDATE() DATE, CURTIME(n) TIME(n)
// (n a literal; without one the value decides, temporalDecl).
func currentTimeFunctionType(fc *query.FunctionCall) (string, bool) {
	fsp := 0
	switch len(fc.Args) {
	case 0:
	case 1:
		n, ok := fc.Args[0].(*query.NumberLiteral)
		if !ok || n.Value < 0 || n.Value > 6 || n.Value != float64(int(n.Value)) {
			return "", false
		}
		fsp = int(n.Value)
	default:
		return "", false
	}
	withFSP := func(t string) string {
		if fsp == 0 {
			return t
		}
		return fmt.Sprintf("%s(%d)", t, fsp)
	}
	switch strings.ToUpper(fc.Name) {
	case "NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE", "UTC_TIMESTAMP":
		return withFSP("DATETIME"), true
	case "CURTIME", "CURRENT_TIME", "UTC_TIME":
		return withFSP("TIME"), true
	case "CURDATE", "CURRENT_DATE", "UTC_DATE":
		if len(fc.Args) == 0 {
			return "DATE", true
		}
	}
	return "", false
}

// unixTimestampSixDecimals reports a declared column type whose
// UNIX_TIMESTAMP MySQL types DECIMAL with six decimals: floating-point
// and character types.
func unixTimestampSixDecimals(typ string) bool {
	t := strings.ToUpper(strings.TrimSpace(typ))
	for _, p := range []string{"DOUBLE", "FLOAT", "REAL", "CHAR", "VARCHAR", "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET"} {
		if t == p || strings.HasPrefix(t, p+"(") || strings.HasPrefix(t, p+" ") {
			return true
		}
	}
	return false
}

// floorCeilDigits is the digits of FLOOR/CEIL of a DECIMAL arg, as MySQL
// counts them: its integer digits, one more when it has a fraction (the
// carry). Past 18 the result is a DECIMAL(n,0), else a BIGINT.
func floorCeilDigits(arg query.Expression, lookup func(qualifier, column string) string, depth int) (int, bool) {
	s, k := scaleOf(arg, lookup, depth)
	if k != scaleDecimal {
		return 0, false
	}
	p, ok := decimalPrecision(arg, lookup, depth)
	if !ok {
		return 0, false
	}
	n := p - s
	if s > 0 {
		n++
	}
	if n < 1 {
		n = 1
	}
	return n, true
}

// yearFunctionDecl is the declared type of a YEAR(x) select item: MySQL
// 8.4 sends a YEAR without ZEROFILL (Connector/J reads it as a date),
// an INT UNSIGNED when a temporary table holds the rows (DISTINCT, a
// grouping through one, a window); next to aggregates without GROUP BY
// it stays a YEAR.
func (db *DB) yearFunctionDecl(stmt *query.SelectStmt) string {
	if stmt == nil {
		return intUnsignedDecl
	}
	if db.storesInTemporaryTable(stmt) {
		return "INT UNSIGNED"
	}
	return yearAggDecl
}

// integerFunctionDigits are the decimal digits MySQL 8.4 gives an
// integer function's result (its display length less a signed one's
// sign), which DECIMAL results of it build on: AVG(MONTH(d)) is
// DECIMAL(6,4), SUM(LENGTH(s)) DECIMAL(31,0).
var integerFunctionDigits = map[string]int{
	"LENGTH": 9, "CHAR_LENGTH": 9, "CHARACTER_LENGTH": 9, "OCTET_LENGTH": 9, "BIT_LENGTH": 9,
	"LOCATE": 10, "INSTR": 10, "POSITION": 10, "FIELD": 2, "FIND_IN_SET": 2, "ASCII": 2,
	"DATEDIFF": 8, "TO_DAYS": 7, "YEAR": 4, "MONTH": 2, "DAY": 2, "DAYOFMONTH": 2,
	"DAYOFWEEK": 1, "DAYOFYEAR": 3, "WEEKDAY": 1, "WEEK": 2, "WEEKOFYEAR": 2, "YEARWEEK": 6,
	"QUARTER": 1, "HOUR": 3, "MINUTE": 2, "SECOND": 2, "STRCMP": 1, "ISNULL": 1,
	"REGEXP_LIKE": 1, "INTERVAL": 2, "XOR": 1, "MEMBER_OF": 1, "CRC32": 10,
	"JSON_SCHEMA_VALID": 1, "IS_IPV4": 1, "IS_IPV6": 1, "IS_IPV4_COMPAT": 1,
	"IS_IPV4_MAPPED": 1, "IS_UUID": 1, "INET_ATON": 21, "TIME_TO_SEC": 9,
}

// integerFunctionPrecision is the decimal precision of an integer
// function's result: its digits, or 20 for MySQL's BIGINT functions
// (JSON_LENGTH, TO_SECONDS, TIMESTAMPDIFF, ...).
func integerFunctionPrecision(fc *query.FunctionCall) (int, bool) {
	name := strings.ToUpper(fc.Name)
	if name == "COUNT" || strings.HasPrefix(name, "BIT_") && name != "BIT_COUNT" && name != "BIT_LENGTH" {
		return 0, false
	}
	if p, ok := integerFunctionDigits[name]; ok {
		return p, true
	}
	if integerFunctionTypes[name] == "BIGINT" {
		return 20, true
	}
	return 0, false
}

// readsColumn reports an expression reading a column: a constant one
// (1 + 1, MONTH(NOW())) is no field of MySQL's temporary table and keeps
// its BIGINT.
func readsColumn(e query.Expression) bool {
	found := false
	visitUpsertColumns(e, func(string, string) { found = true })
	return found
}

// storesInTemporaryTable reports a SELECT whose rows MySQL 8.4 keeps in
// a temporary table before sending them (DISTINCT, a GROUP BY grouping
// through one, window functions), which stores small integer results as
// INT columns.
func (db *DB) storesInTemporaryTable(stmt *query.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if stmt.Distinct || (len(stmt.GroupBy) > 0 && db.catalog.GroupsThroughTemporaryTable(stmt)) {
		return true
	}
	for _, col := range stmt.Columns {
		if query.ExprContainsWindow(col) {
			return true
		}
	}
	return false
}

// windowValueColumnType is the type MySQL 8.4 gives a window function
// returning one of its argument's values (MIN, MAX, FIRST_VALUE,
// LAST_VALUE, NTH_VALUE, LAG and LEAD without a default) of a plain
// column, which its window buffer stores: integers narrower than INT as
// INT and the others as BIGINT, YEAR as INT UNSIGNED, CHAR, ENUM and SET
// as VARCHAR of their display length, temporal, text, binary, JSON and
// floating-point columns as declared. Over no rows (an empty result, a
// COM_STMT_PREPARE probe) these were VARCHAR(16383), and MAX of a
// TIMESTAMP(3) or TIME(2) a DECIMAL.
func windowValueColumnType(e *query.WindowExpr, lookup func(qualifier, column string) string) (string, bool) {
	if fn := strings.ToUpper(e.Function); (fn == "LAG" || fn == "LEAD") && len(e.Args) == 3 {
		bare := *e
		bare.Args = e.Args[:2]
		base, ok := windowValueColumnType(&bare, lookup)
		if !ok {
			return "", false
		}
		if s, isStr := e.Args[2].(*query.StringLiteral); isStr && !s.Hex && s.Introducer == "" {
			// An integer column beside a string default is a VARCHAR of
			// the column's display length (LAG(int_col, 1, 'x') is
			// VARCHAR(11)).
			var colType string
			switch a := e.Args[0].(type) {
			case *query.Identifier:
				colType = lookup("", a.Name)
			case *query.QualifiedIdentifier:
				colType = lookup(a.Table, a.Column)
			}
			if !strings.Contains(strings.ToUpper(colType), "UNSIGNED") {
				if n, isInt := signedIntegerLength(colType); isInt {
					return "VARCHAR(" + strconv.Itoa(maxInt(n, utf8.RuneCountInString(s.Value))) + ")", true
				}
			}
		}
		return lagDefaultType(base, e.Args[2])
	}
	switch strings.ToUpper(e.Function) {
	case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE":
		if len(e.Args) != 1 {
			return "", false
		}
	case "NTH_VALUE", "LAG", "LEAD":
		if len(e.Args) < 1 || len(e.Args) > 2 {
			return "", false
		}
	default:
		return "", false
	}
	var typ string
	switch a := e.Args[0].(type) {
	case *query.Identifier:
		typ = lookup("", a.Name)
	case *query.QualifiedIdentifier:
		typ = lookup(a.Table, a.Column)
	}
	if typ == "" || strings.HasPrefix(typ, "\x00") {
		return "", false
	}
	upper := strings.ToUpper(strings.TrimSpace(typ))
	unsigned := ""
	if strings.Contains(upper, "UNSIGNED") || strings.Contains(upper, "ZEROFILL") {
		unsigned = " UNSIGNED"
	}
	switch hintBase(upper) {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "BOOLEAN", "BOOL":
		return "INT" + unsigned, true
	case "INT", "INTEGER", "BIGINT":
		return "BIGINT" + unsigned, true
	case "YEAR":
		return "INT UNSIGNED", true
	case "ENUM", "SET", "CHAR":
		hint := declaredHint(typ)
		if open := strings.IndexByte(hint, '('); open > 0 {
			return "VARCHAR" + hint[open:], true
		}
	case "DATE", "DATETIME", "TIMESTAMP", "TIME", "VARCHAR", "VARBINARY",
		"TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB",
		"JSON", "DOUBLE", "REAL", "FLOAT":
		return typ, true
	}
	return "", false
}

// lagDefaultType is the type of LAG/LEAD of a column of type base with
// the default d, as MySQL aggregates the two: NULL keeps it, a string
// default makes a character or date column a VARCHAR of the longer
// length (LAG(s, 1, 'zz') of a VARCHAR(10) is VARCHAR(10), of a DATE
// VARCHAR(10)), a number keeps a DOUBLE or integer column's type
// (LAG(f, 1, 0) is a DOUBLE; it was BIGINT). Other pairs are false.
func lagDefaultType(base string, d query.Expression) (string, bool) {
	upper := strings.ToUpper(base)
	switch x := d.(type) {
	case *query.NullLiteral:
		return base, true
	case *query.StringLiteral:
		if x.Hex || x.Introducer != "" {
			return "", false
		}
		n := utf8.RuneCountInString(x.Value)
		length := 0
		switch hintBase(upper) {
		case "VARCHAR":
			length, _ = typeLength(upper)
		case "DATE":
			length = 10
		case "DATETIME", "TIMESTAMP":
			length = 19
			if p, ok := typeLength(upper); ok && p > 0 {
				length += p + 1
			}
		default:
			return "", false
		}
		return "VARCHAR(" + strconv.Itoa(maxInt(length, n)) + ")", true
	case *query.NumberLiteral:
		switch hintBase(upper) {
		case "DOUBLE", "REAL":
			return base, true
		case "INT", "BIGINT":
			if !strings.ContainsAny(x.Raw, ".eE") {
				return base, true
			}
		}
	}
	return "", false
}

// mixedTemporalExtremeDecl reports GREATEST/LEAST of a DATE/DATETIME/
// TIMESTAMP column and a non-temporal argument: MySQL's result is a
// string of the chosen argument, a DOUBLE in arithmetic
// (GREATEST(2.5, d) + 0 is 20240131000000, without the 2.5's digit).
func mixedTemporalExtremeDecl(fc *query.FunctionCall, lookup func(qualifier, column string) string) bool {
	if n := strings.ToUpper(fc.Name); n != "GREATEST" && n != "LEAST" {
		return false
	}
	date, other := false, false
	for _, a := range fc.Args {
		var typ string
		switch c := a.(type) {
		case *query.NullLiteral:
			continue
		case *query.Identifier:
			typ = lookup("", c.Name)
		case *query.QualifiedIdentifier:
			typ = lookup(c.Table, c.Column)
		default:
			if temporalExpr(a, lookup) {
				return false
			}
			other = true
			continue
		}
		switch hintBase(strings.ToUpper(typ)) {
		case "DATE", "DATETIME", "TIMESTAMP":
			date = true
		case "TIME":
			return false
		default:
			other = true
		}
	}
	return date && other
}

// mixedTimeExtreme reports GREATEST/LEAST of a TIME argument (a TIME
// column or expression) and other values, no DATE/DATETIME/TIMESTAMP
// among them: MySQL compares them as strings and returns the chosen argument's
// text, a VARCHAR (LEAST(TIME'00:00:00.0000', 0) is '0', not 0.0000).
func mixedTimeExtreme(fc *query.FunctionCall, lookup func(qualifier, column string) string) bool {
	if n := strings.ToUpper(fc.Name); n != "GREATEST" && n != "LEAST" {
		return false
	}
	timeArg, number := false, false
	for _, a := range fc.Args {
		if _, ok := a.(*query.NullLiteral); ok {
			continue
		}
		var typ string
		switch c := a.(type) {
		case *query.Identifier:
			typ = lookup("", c.Name)
		case *query.QualifiedIdentifier:
			typ = lookup(c.Table, c.Column)
		default:
			typ = staticTemporalType(a, lookup, 0)
		}
		switch hintBase(strings.ToUpper(typ)) {
		case "TIME":
			timeArg = true
			continue
		case "DATE", "DATETIME", "TIMESTAMP", "YEAR":
			return false
		}
		number = true // a number or string: compared as text
	}
	return timeArg && number
}

// mixedTimeExtremeType is mixedTimeExtreme's VARCHAR, as long as its
// longest argument's text (a TIME(fsp) is 10 characters, plus fsp + 1).
func mixedTimeExtremeType(fc *query.FunctionCall, lookup func(qualifier, column string) string) string {
	n := 1
	for _, a := range fc.Args {
		l := 0
		var typ string
		switch c := a.(type) {
		case *query.NullLiteral:
			continue
		case *query.Identifier:
			typ = lookup("", c.Name)
		case *query.QualifiedIdentifier:
			typ = lookup(c.Table, c.Column)
		default:
			typ = staticTemporalType(a, lookup, 0)
		}
		if hintBase(strings.ToUpper(typ)) == "TIME" {
			l = 10
			if fsp, kind := declaredScale(typ); kind == scaleDecimal && fsp > 0 {
				l += fsp + 1
			}
		} else if m, ok := operandLength(a, lookup, 0); ok {
			l = m
		}
		if l > n {
			n = l
		}
	}
	return "VARCHAR(" + strconv.Itoa(n) + ")"
}

// setOpTextMarker starts the type commonSetOpType is given for a side
// that is itself a set operation whose column is a TEXT type: the text
// type of that length in characters (setOpTypeParts). MySQL types a set
// operation's column once over all its branches, from their longest
// length in characters, so (TEXT UNION VARCHAR) UNION CHAR is MEDIUMTEXT
// (65,535 characters) where MEDIUMTEXT UNION CHAR is LONGTEXT.
const setOpTextMarker = "\x00set-op-text:"

// mergedSetOpSide is t, the type of a column of set operation operand
// side, or for a side that is a set operation of a TEXT-type column the
// marker of its length in characters: up to 16,383 for TEXT (its
// branches' longest character type), 65,535 for MEDIUMTEXT (a TEXT
// branch's) and 16,777,215 for LONGTEXT.
func mergedSetOpSide(t string, side query.Statement) string {
	if !isSetOpOperand(side) {
		return t
	}
	chars := map[string]int{"TEXT": 16383, "MEDIUMTEXT": 65535, "LONGTEXT": 16777215}[strings.ToUpper(strings.TrimSpace(t))]
	if chars == 0 {
		return t
	}
	return setOpTextMarker + strconv.Itoa(chars)
}

// isSetOpOperand reports a set operation, parenthesized or not.
func isSetOpOperand(s query.Statement) bool {
	switch x := s.(type) {
	case *query.UnionStmt:
		return true
	case *query.SelectStmt:
		if inner := parenthesizedBranch(x); inner != nil {
			return isSetOpOperand(inner)
		}
	}
	return false
}

// binarySetOpParts reads a binary string type: BINARY or VARBINARY of
// its length, or BLOB of its type's length, in bytes.
func binarySetOpParts(t string) (string, int) {
	u := strings.ToUpper(strings.TrimSpace(t))
	switch u {
	case "TINYBLOB":
		return "BLOB", 255
	case "BLOB":
		return "BLOB", 65535
	case "MEDIUMBLOB":
		return "BLOB", 16777215
	case "LONGBLOB":
		return "BLOB", 1<<31 - 1
	}
	for _, k := range []string{"VARBINARY", "BINARY"} {
		if strings.HasPrefix(u, k+"(") && strings.HasSuffix(u, ")") {
			if n, err := strconv.Atoi(u[len(k)+1 : len(u)-1]); err == nil {
				return k, n
			}
		}
	}
	return "", 0
}

// binarySetOpType is the type of a set operation column with a binary
// string type on side a or b (ok false without one), as MySQL makes it:
// binary, as long in bytes as the longest side, a character or TEXT
// side counting four bytes a character and a number or temporal side its
// display length; a BLOB of that length beside a BLOB or TEXT type,
// BINARY when both are fixed (BINARY, CHAR), else VARBINARY (VARBINARY(10)
// UNION VARCHAR(9) is varbinary(36), TINYBLOB UNION TINYTEXT blob).
func binarySetOpType(a, b string) (string, bool) {
	ka, la := binarySetOpParts(a)
	kb, lb := binarySetOpParts(b)
	if ka == "" && kb == "" {
		return "", false
	}
	side := func(t, k string, l int) (string, int, bool) {
		if k != "" {
			return k, l, true
		}
		kind, p, s := setOpTypeParts(t)
		switch {
		case kind == "CHAR" || kind == "VARCHAR" || kind == "ENUM" || kind == "TEXT":
			return kind, p * 4, true
		case kind == "YEAR":
			return "VARCHAR", 4, true
		case isNumberSetOpKind(kind):
			_, n, _ := numberAsCharacter(t, kind, p, s)
			return "VARCHAR", n, true
		case isTemporalSetOpKind(kind):
			_, n, _ := temporalAsCharacter(kind, p, s)
			return "VARCHAR", n, true
		}
		return "", 0, false
	}
	ka, la, okA := side(a, ka, la)
	kb, lb, okB := side(b, kb, lb)
	if !okA || !okB {
		return "", true
	}
	n := maxInt(la, lb)
	blob := func(k string) bool { return k == "BLOB" || k == "TEXT" }
	fixed := func(k string) bool { return k == "BINARY" || k == "CHAR" }
	switch {
	case blob(ka) || blob(kb):
		switch {
		case n <= 255:
			return "TINYBLOB", true
		case n <= 65535:
			return "BLOB", true
		case n <= 16777215:
			return "MEDIUMBLOB", true
		}
		return "LONGBLOB", true
	case fixed(ka) && fixed(kb):
		return fmt.Sprintf("BINARY(%d)", n), true
	}
	return fmt.Sprintf("VARBINARY(%d)", n), true
}

// derivedColumnLength is the display length a column reference keeps from
// the derived table it reads (t.c of (SELECT COUNT(*) AS c ...) t is 21),
// or false.
func derivedColumnLength(e query.Expression, sources []resultSource, matches func(resultSource, string) bool) (int, bool) {
	var qualifier, column string
	switch x := e.(type) {
	case *query.Identifier:
		column = x.Name
	case *query.QualifiedIdentifier:
		qualifier, column = x.Table, x.Column
	default:
		return 0, false
	}
	found, n := 0, 0
	for _, s := range sources {
		if !matches(s, qualifier) {
			continue
		}
		for i, c := range s.cols {
			if strings.EqualFold(c, column) {
				found++
				if i < len(s.lengths) {
					n = s.lengths[i]
				}
			}
		}
	}
	return n, found == 1 && n > 0
}

// zeroHybridTimes gives the TIME values of a branch's hybrid items in a
// column typed DATETIME the zero date-time, as MySQL stores them
// (catalog.HybridTimeAsDatetime); base is the rows of the combination
// before the branch's.
func zeroHybridTimes(rows [][]interface{}, hybrid []bool, declTypes, columns []string, base int) {
	for i, h := range hybrid {
		if !h || i >= len(declTypes) || i >= len(columns) {
			continue
		}
		kind, _, fsp := setOpTypeParts(declTypes[i])
		if kind != "DATETIME" {
			continue
		}
		for r, row := range rows {
			if i < len(row) {
				if out, ok := catalog.HybridTimeAsDatetime(row[i], columns[i], base+r+1, fsp); ok {
					row[i] = out
				}
			}
		}
	}
}
