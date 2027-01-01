package catalog

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Collations of derived results. A derived table, a view evaluated as one,
// a set operation or a materialized CTE hands its rows to the outer query
// as name-only columns, so `name = 'ALICE'` over a case-insensitive column
// compared byte-wise there and found nothing. resultCollations works out,
// from the statement, the collation each result column carries: a column
// reference keeps its column's, COLLATE names one, and the string
// functions MySQL derives a collation for (LOWER, CONCAT, COALESCE, MIN,
// ...) take their arguments'. Anything else has none ("").

// ResultCollations is resultCollations under the catalog's read lock.
func (c *Catalog) ResultCollations(stmt query.Statement) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := c.resultCollations(stmt)
	for i := range out {
		if isResultMarker(out[i]) {
			out[i] = ""
		}
	}
	return out
}

// jsonResultMarker takes the place of a collation for a result column of
// MySQL's JSON type (a JSON column, JSON_OBJECT(...), JSON_ARRAYAGG(...),
// CAST AS JSON): a derived table, view or CTE gives such a column the JSON
// type (columnsWithCollations), so JSON_ARRAYAGG(doc) over SELECT
// JSON_OBJECT(...) doc embeds documents, not strings, as MySQL does.
const jsonResultMarker = "\x00json"

// jsonExtractMarker marks a result column of JSON extractions (j->'$.k',
// JSON_EXTRACT): its values are the extracted ones (a Go string is a JSON
// string, not JSON text), and the outer query compares and sorts the
// column as JSON (`WHERE x = 'v'` over SELECT j->'$.k' x matched the
// number 0, as a string comparison of 'v' with 0).
const jsonExtractMarker = "\x00jsonx"

// decimalMarker + "DECIMAL(p,s)" marks a result column that reads a
// DECIMAL column: the outer query's column keeps the declared type, so
// JSON_OBJECT('a', x.amount) over a derived table writes 10.00, as MySQL
// does (the scale was lost: 10).
const decimalMarker = "\x00decimal:"

// unsignedMarker + the declared type marks a result column that reads a
// BIGINT/INT ... UNSIGNED column: the outer query's column stays
// unsigned, so x.u - 1 of a 0 over a derived table is 1690, as in MySQL
// (it was -1).
const unsignedMarker = "\x00unsigned:"

// binaryMarker + the declared type marks a result column that reads a
// BINARY/VARBINARY/BLOB column, or a hex literal or CAST AS BINARY: the
// outer query's column stays a binary string, so f | f, BIT_OR(f) and
// LIKE over a derived table work on bytes, as in MySQL (they read the
// bytes as numbers).
const binaryMarker = "\x00binary:"

// approxMarker + the declared type marks a result column that reads a
// FLOAT/DOUBLE/REAL column or is a DOUBLE expression: the outer query's
// column stays approximate, so SUM(x) of 0.1 and 0.2 over a derived table
// is 0.30000000000000004, as in MySQL (it was rounded to 0.3 as a
// DECIMAL sum).
const approxMarker = "\x00approx:"

// enumMarker + an ENUM or SET type is the "collation" of a derived
// column whose values are that type's members (an ENUM/SET column read
// as it is, information_schema's ENUM columns): a column of that
// declared type, sorted by member position or bit mask, whose members
// compare under the collation after a "\x00" (enumCollation;
// utf8mb4_bin without one).
const enumMarker = "\x00enum:"

// enumCollation is the enumMarker of an ENUM/SET column of sqlType
// whose members compare under collation.
func enumCollation(sqlType, collation string) string {
	if collation == "" {
		return enumMarker + sqlType
	}
	return enumMarker + sqlType + "\x00" + collation
}

// enumMarkerParts splits an enumMarker into the type and the collation.
func enumMarkerParts(c string) (typ, collation string, ok bool) {
	rest, ok := strings.CutPrefix(c, enumMarker)
	if !ok {
		return "", "", false
	}
	typ, collation, _ = strings.Cut(rest, "\x00")
	return typ, collation, true
}

// approximateDeclaredType reports a FLOAT, DOUBLE or REAL declared type.
func approximateDeclaredType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(t, "( "); i >= 0 {
		t = t[:i]
	}
	return t == "FLOAT" || t == "DOUBLE" || t == "REAL"
}

// isResultMarker reports a marker that takes the place of a collation
// (JSON or DECIMAL), which is no collation of its own.
func isResultMarker(c string) bool { return strings.HasPrefix(c, "\x00") }

// resultCollations returns one collation per result column of stmt, or
// nil when it cannot tell (callers then keep byte-wise comparison).
func (c *Catalog) resultCollations(stmt query.Statement) []string {
	cols := c.resultColumnCollations(stmt, 0)
	if cols == nil {
		return nil
	}
	out := make([]string, len(cols))
	any := false
	for i, col := range cols {
		out[i] = col.collation
		any = any || col.collation != ""
	}
	if !any {
		return nil
	}
	return out
}

type namedCollation struct{ name, collation string }

const maxCollationDepth = 32

func (c *Catalog) resultColumnCollations(stmt query.Statement, depth int) []namedCollation {
	if depth > maxCollationDepth {
		return nil
	}
	switch s := stmt.(type) {
	case *query.SelectStmt:
		return c.selectColumnCollations(s, depth)
	case *query.UnionStmt:
		// The first branch names the columns; MySQL aggregates the
		// collations, and a case-insensitive one wins over binary only
		// when explicit, so the first branch's is a close approximation.
		// A column the first branch gives none (a literal, a number) takes
		// a later branch's column collation, which beats a literal's in
		// MySQL ('B' UNION ALL e of a _ci column compares folded).
		left := c.resultColumnCollations(s.Left, depth+1)
		if left == nil {
			return nil
		}
		var right []namedCollation
		for i := range left {
			if _, coll, ok := enumMarkerParts(left[i].collation); ok {
				// An ENUM/SET column stays one beside NULL only: beside
				// any other column, another ENUM included, MySQL's column
				// is a string under the members' collation (e UNION ALL e
				// sorts by the text, e UNION NULL by member position).
				if right == nil {
					if right = c.resultColumnCollations(s.Right, depth+1); right == nil {
						break
					}
				}
				if !isNullItem(setOpBranchItem(s.Right, i)) {
					left[i].collation = coll
				}
				continue
			}
			if lc := left[i].collation; lc == "" && isNullItem(setOpBranchItem(s.Left, i)) || strings.HasPrefix(lc, decimalMarker) {
				// A NULL branch takes the other's DECIMAL, and two
				// DECIMALs make the wider one (MySQL: DECIMAL(6,2) UNION
				// DECIMAL(5,3) is DECIMAL(7,3), its values -3.500).
				if right == nil {
					if right = c.resultColumnCollations(s.Right, depth+1); right == nil {
						break
					}
				}
				if i < len(right) && strings.HasPrefix(right[i].collation, decimalMarker) {
					left[i].collation = mergedDecimalMarker(lc, right[i].collation)
					continue
				}
				if _, _, ok := enumMarkerParts(rightCollation(right, i)); ok && lc == "" {
					left[i].collation = right[i].collation // NULL UNION e: the ENUM
					continue
				}
			}
			// A number's marker (DECIMAL, UNSIGNED) is no collation:
			// beside a text column the set operation column is text
			// under its collation (u UNION t of an INT UNSIGNED u and a
			// _ci t de-duplicates 't1' and 'T1').
			if c := left[i].collation; c != "" && !strings.HasPrefix(c, decimalMarker) && !strings.HasPrefix(c, unsignedMarker) && !strings.HasPrefix(c, approxMarker) {
				continue
			}
			if right == nil {
				if right = c.resultColumnCollations(s.Right, depth+1); right == nil {
					break
				}
			}
			if i < len(right) && right[i].collation != "" && !isResultMarker(right[i].collation) {
				left[i].collation = right[i].collation
			} else if _, coll, ok := enumMarkerParts(rightCollation(right, i)); ok && coll != "" {
				left[i].collation = coll // 'B' UNION ALL e: a string under e's collation
			} else if i < len(right) && strings.HasPrefix(right[i].collation, approxMarker) && !strings.HasPrefix(left[i].collation, approxMarker) {
				// A DOUBLE branch makes a number column DOUBLE (0.1 UNION
				// ALL r sums in floats); beside text the values are
				// strings, which arithmetic reads as doubles anyway.
				left[i].collation = approxMarker + "DOUBLE"
			}
		}
		return left
	case *query.SelectStmtWithCTE:
		return c.selectColumnCollations(s.Select, depth)
	}
	return nil
}

type collationSource struct {
	alias string
	cols  []namedCollation
}

func (c *Catalog) refColumnCollations(ref *query.TableRef, depth int) []namedCollation {
	switch {
	case ref == nil:
		return nil
	case ref.JSONTable != nil:
		names := ref.JSONTable.Names()
		out := make([]namedCollation, len(names))
		for i, n := range names {
			out[i].name = n
		}
		return out
	case ref.Subquery != nil:
		return c.resultColumnCollations(ref.Subquery, depth+1)
	case ref.SubqueryStmt != nil:
		return c.resultColumnCollations(ref.SubqueryStmt, depth+1)
	case ref.JoinGroup != nil:
		return nil
	}
	// A materialized CTE first, as the select path resolves the name:
	// its collations are worked out already, while its view registration
	// was walked again per reference (a chain of CTEs each reading the
	// one before twice cost 2^depth).
	if rs, ok := c.lookupCTEResult(ref.Name); ok {
		out := make([]namedCollation, len(rs.columns))
		for i, n := range rs.columns {
			out[i].name = n
			if i < len(rs.collations) {
				out[i].collation = rs.collations[i]
			}
		}
		return out
	}
	if t, ok := c.tables[ref.Name]; ok {
		out := make([]namedCollation, len(t.Columns))
		for i, col := range t.Columns {
			out[i] = namedCollation{col.Name, col.Collation}
			if strings.EqualFold(col.Type, "JSON") {
				out[i].collation = jsonResultMarker
			} else if orderValues(col.SQLType) != nil {
				out[i].collation = enumCollation(col.SQLType, col.Collation)
			} else if col.Collation == "" && col.SQLType != "" && declaredLimitsFor(col.SQLType).isDecimal {
				out[i].collation = decimalMarker + col.SQLType
			} else if col.Collation == "" && unsignedIntegerType(col.SQLType) {
				out[i].collation = unsignedMarker + col.SQLType
			} else if col.SQLType != "" && binaryDeclaredType(col.SQLType) {
				out[i].collation = binaryMarker + col.SQLType
			} else if col.Collation == "" && approximateDeclaredType(col.SQLType) {
				out[i].collation = approxMarker + col.SQLType
			}
		}
		return out
	}
	if v, ok := c.viewNamed(ref.Name); ok {
		return c.resultColumnCollations(v, depth+1)
	}
	return nil
}

func (c *Catalog) selectColumnCollations(s *query.SelectStmt, depth int) []namedCollation {
	if s == nil {
		return nil
	}
	var sources []collationSource
	refs := []*query.TableRef{s.From}
	for _, j := range s.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		sources = append(sources, collationSource{alias, c.refColumnCollations(ref, depth)})
	}
	var out []namedCollation
	for _, col := range s.Columns {
		if star, ok := col.(*query.StarExpr); ok {
			for _, src := range sources {
				if star.Table != "" && !strings.EqualFold(star.Table, src.alias) {
					continue
				}
				if src.cols == nil {
					return nil
				}
				out = append(out, src.cols...)
			}
			continue
		}
		name := ""
		switch e := col.(type) {
		case *query.AliasExpr:
			name = e.Alias
		case *query.Identifier:
			name = e.Name
		case *query.QualifiedIdentifier:
			name = e.Column
		}
		coll := exprCollation(col, sources, c.defaultCollation)
		switch {
		case query.JSONTypedSyntax(col):
			coll = jsonResultMarker
		case query.JSONOperandKind(unaliased(col)) == 2:
			coll = jsonExtractMarker
		case isResultMarker(coll) && !plainColumnRef(col):
			// CONCAT(j, ...) and the like are strings, LOWER(e) under
			// the ENUM's collation.
			_, coll, _ = enumMarkerParts(coll)
		}
		if coll == "" {
			if sc, ok := c.derivedDecimalScale(col, refs, sources); ok {
				// AVG(g), x / 3: the derived column is a DECIMAL whose
				// values are rounded to its scale (derivedRoundScale).
				coll = decimalMarker + fmt.Sprintf("DECIMAL(65,%d)", sc)
			}
		}
		if coll == "" {
			coll = binarySyntaxMarker(unaliased(col))
		}
		if coll == "" && !plainColumnRef(col) && query.ApproximateExpr(unaliased(col), &EvalContext{Catalog: c, Columns: c.sourceColumnDefs(refs, sources)}) {
			coll = approxMarker + "DOUBLE"
		}
		if cast, ok := unaliased(col).(*query.CastExpr); ok && coll == "" && cast.Length > 18 {
			switch strings.ToUpper(cast.TypeName) {
			case "DECIMAL", "NUMERIC", "DEC", "FIXED":
				// A wide DECIMAL keeps its type in a derived result or
				// CTE, so arithmetic on it stays exact (a recursive
				// factorial overflowed BIGINT).
				coll = decimalMarker + fmt.Sprintf("DECIMAL(%d,%d)", cast.Length, max(cast.Scale, 0))
			}
		}
		out = append(out, namedCollation{name, coll})
	}
	return out
}

// derivedDecimalScale is the scale of a DECIMAL select item with an AVG
// or a division (whose values carry more digits than their scale) of a
// query over refs, as MySQL materializes it: SELECT a * 3 FROM (SELECT
// AVG(x) a ...) d reads a as 1.3333 and is 3.9999 (it was 4.0000).
func (c *Catalog) derivedDecimalScale(col query.Expression, refs []*query.TableRef, sources []collationSource) (int, bool) {
	e := unaliased(col)
	if !hasAvgOrDivision(e) {
		return 0, false
	}
	ev := &EvalContext{Catalog: c, Columns: c.sourceColumnDefs(refs, sources)}
	if query.ApproximateExpr(e, ev) {
		return 0, false
	}
	sc, ok := query.DecimalScale(e, ev)
	if !ok || sc > 30 {
		return 0, false
	}
	return sc, true
}

// sourceColumnDefs is the columns of a query over refs, as an EvalContext
// reads them (declared types of base tables, the result types of derived
// sources); sources has one entry per non-nil ref.
func (c *Catalog) sourceColumnDefs(refs []*query.TableRef, sources []collationSource) []ColumnDef {
	var cols []ColumnDef
	i := -1 // sources has one entry per non-nil ref
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		i++
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		if t, ok := c.tables[ref.Name]; ok && ref.Subquery == nil && ref.SubqueryStmt == nil {
			for _, tc := range t.Columns {
				tc.sourceTbl = alias
				cols = append(cols, tc)
			}
			continue
		}
		if i < len(sources) && sources[i].cols != nil {
			for _, nc := range sources[i].cols {
				names := []string{nc.name}
				def := columnsWithCollations(names, []string{nc.collation})[0]
				def.sourceTbl = alias
				cols = append(cols, def)
			}
		}
	}
	return cols
}

// branchStoredText returns how a number that is item i of side becomes
// the text of a set operation's string column: MySQL stores a DECIMAL
// value with its internal fraction digits (query.StoredDecimalText:
// SUM(d) of a DECIMAL(6,2) is '-3.50', d / 3 and AVG(d) nine digits,
// truncated), or nil when side is no plain query block. Callers hold
// c.mu; the function returned needs no lock.
func (c *Catalog) branchStoredText(side query.Statement, i int) func(interface{}) (string, bool) {
	sel, ok := side.(*query.SelectStmt)
	if !ok || sel == nil || i >= len(sel.Columns) {
		return nil
	}
	for _, col := range sel.Columns {
		if _, star := col.(*query.StarExpr); star {
			return nil
		}
	}
	item := unaliased(sel.Columns[i])
	switch x := item.(type) {
	case *query.CaseExpr:
		return nil // the chosen branch's own digits (scaledBranchValue)
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "IF", "IFNULL", "COALESCE", "NULLIF":
			// MySQL stores the chosen argument's digits (IFNULL(e, 0)
			// is '0' or '1.5'), which the value no longer tells.
			return nil
		}
	}
	var sources []collationSource
	refs := []*query.TableRef{sel.From}
	for _, j := range sel.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		alias := ref.Alias
		if alias == "" {
			alias = ref.Name
		}
		sources = append(sources, collationSource{alias, c.refColumnCollations(ref, 0)})
	}
	ev := &EvalContext{Columns: c.sourceColumnDefs(refs, sources)}
	return func(v interface{}) (string, bool) {
		return query.StoredDecimalText(item, v, ev)
	}
}

// SetOpStoredText is branchStoredText for the engine's set operations.
func (c *Catalog) SetOpStoredText(side query.Statement, i int) func(interface{}) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.branchStoredText(side, i)
}

// hasAvgOrDivision reports an AVG call or a / operator in e, outside
// subqueries.
func hasAvgOrDivision(e query.Expression) bool {
	switch x := e.(type) {
	case *query.FunctionCall:
		if strings.EqualFold(x.Name, "AVG") {
			return true
		}
		for _, a := range x.Args {
			if hasAvgOrDivision(a) {
				return true
			}
		}
	case *query.BinaryExpr:
		return x.Operator == query.TokenSlash || hasAvgOrDivision(x.Left) || hasAvgOrDivision(x.Right)
	case *query.UnaryExpr:
		return hasAvgOrDivision(x.Expr)
	case *query.AliasExpr:
		return hasAvgOrDivision(x.Expr)
	}
	return false
}

// plainColumnRef reports a (possibly aliased) column reference.
func plainColumnRef(e query.Expression) bool {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	switch e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		return true
	}
	return false
}

// collationKeepingFunctions return a string in their (first string)
// argument's collation.
var collationKeepingFunctions = map[string]bool{
	"LOWER": true, "UPPER": true, "LCASE": true, "UCASE": true, "TRIM": true, "LTRIM": true, "RTRIM": true,
	"SUBSTRING": true, "SUBSTR": true, "MID": true, "LEFT": true, "RIGHT": true, "CONCAT": true,
	"CONCAT_WS": true, "COALESCE": true, "IFNULL": true, "NULLIF": true, "REPLACE": true, "MIN": true,
	"MAX": true, "ANY_VALUE": true, "LPAD": true, "RPAD": true, "REVERSE": true,
	"IF": true, "IIF": true, "GREATEST": true, "LEAST": true, "MYSQL_TRIM": true,
}

// collationArgs are the arguments whose collation a collation-keeping
// function takes: IF's result branches, not its condition, and the
// string of TRIM(... FROM str) (MYSQL_TRIM(str, remstr, mode)), as
// TRIM(LEADING 'a' FROM NULL) is binary in MySQL.
func collationArgs(fc *query.FunctionCall) []query.Expression {
	switch n := strings.ToUpper(fc.Name); {
	case (n == "IF" || n == "IIF") && len(fc.Args) == 3:
		return fc.Args[1:]
	case n == "MYSQL_TRIM" && len(fc.Args) > 0:
		return fc.Args[:1]
	case n == "NULLIF" && len(fc.Args) == 2:
		// NULLIF returns its first argument: COLLATION(NULLIF('a', 0x61))
		// is the connection's, NULLIF(0x61, 'a') binary.
		return fc.Args[:1]
	}
	return fc.Args
}

// exprCollation is the collation of e's value; def is the connection
// collation, which CAST(x AS CHAR) gives its result as in MySQL.
func exprCollation(e query.Expression, sources []collationSource, def string) string {
	switch x := e.(type) {
	case *query.AliasExpr:
		return exprCollation(x.Expr, sources, def)
	case *query.Identifier:
		for _, src := range sources {
			for _, col := range src.cols {
				if strings.EqualFold(col.name, x.Name) {
					return col.collation
				}
			}
		}
	case *query.QualifiedIdentifier:
		for _, src := range sources {
			if !strings.EqualFold(src.alias, x.Table) {
				continue
			}
			for _, col := range src.cols {
				if strings.EqualFold(col.name, x.Column) {
					return col.collation
				}
			}
		}
	case *query.JSONPathExpr:
		if x.AsText {
			return "utf8mb4_bin" // j->>'$.k'
		}
	case *query.FunctionCall:
		if name, ok := explicitCollation(x); ok {
			return normalizeCollation(name)
		}
		switch strings.ToUpper(x.Name) {
		case "JSON_UNQUOTE", "JSON_QUOTE", "JSON_TYPE", "JSON_PRETTY":
			return "utf8mb4_bin" // a JSON value's text
		case "JSON_VALUE":
			ret := query.JSONValueReturning(x)
			if len(x.Args) == 2 || ret == nil {
				return "utf8mb4_0900_bin"
			}
			switch strings.ToUpper(ret.TypeName) {
			case "CHAR", "VARCHAR", "NCHAR", "TEXT":
				return "utf8mb4_0900_bin"
			}
		}
		if n := strings.ToUpper(x.Name); collationKeepingFunctions[n] || literalStringFunctions[n] {
			for _, arg := range collationArgs(x) {
				if coll := exprCollation(arg, sources, def); coll != "" {
					if coll == jsonResultMarker || coll == jsonExtractMarker {
						return "utf8mb4_bin" // CONCAT(j, ''): JSON text
					}
					return coll
				}
			}
		}
	case *query.CastExpr:
		switch strings.ToUpper(x.TypeName) {
		case "CHAR", "VARCHAR", "NCHAR", "TEXT":
			if x.Charset != "" {
				return castCharsetCollation(x.Charset)
			}
			return def
		}
	case *query.CaseExpr:
		for _, w := range x.Whens {
			if coll := exprCollation(w.Result, sources, def); coll != "" {
				return coll
			}
		}
		return exprCollation(x.Else, sources, def)
	}
	return ""
}

// columnsWithCollations returns name-only columns for a derived result,
// with the collations resultCollations found.
func columnsWithCollations(names, collations []string) []ColumnDef {
	cols := make([]ColumnDef, len(names))
	for i, n := range names {
		cols[i] = ColumnDef{Name: n, Type: "TEXT"}
		if i < len(collations) && len(collations) == len(names) {
			cols[i].Collation = collations[i]
			switch collations[i] {
			case jsonResultMarker:
				cols[i].Type, cols[i].Collation = "JSON", ""
			case jsonExtractMarker:
				cols[i].Type, cols[i].Collation, cols[i].jsonExtracted = "JSON", "", true
			default:
				if t, ok := strings.CutPrefix(collations[i], unsignedMarker); ok {
					cols[i].SQLType, cols[i].Collation = t, ""
				}
				if t, ok := strings.CutPrefix(collations[i], binaryMarker); ok {
					cols[i].SQLType, cols[i].Collation = t, ""
				}
				if t, coll, ok := enumMarkerParts(collations[i]); ok {
					if coll == "" {
						coll = "utf8mb4_bin"
					}
					cols[i].SQLType, cols[i].Collation = t, coll
				}
				if t, ok := strings.CutPrefix(collations[i], approxMarker); ok {
					// REAL: a FLOAT column's values print as floats
					// (ColumnFloatText).
					cols[i].Type, cols[i].SQLType, cols[i].Collation = "REAL", t, ""
				}
				if strings.HasPrefix(collations[i], decimalMarker) {
					cols[i].SQLType, cols[i].Collation = strings.TrimPrefix(collations[i], decimalMarker), ""
					if l := declaredLimitsFor(cols[i].SQLType); l.isDecimal {
						cols[i].roundScale = l.scale + 1 // values read at the column's scale
					}
				}
			}
		}
	}
	return cols
}

// refCollations returns the result collations of a derived table.
func (c *Catalog) refCollations(ref *query.TableRef) []string {
	switch {
	case ref.Subquery != nil:
		return c.resultCollations(ref.Subquery)
	case ref.SubqueryStmt != nil:
		return c.resultCollations(ref.SubqueryStmt)
	}
	return nil
}

// outerColumnFolds is, per result column of a query over a derived result
// with the given columns, the fold it compares under.
func outerColumnFolds(stmt *query.SelectStmt, columns []ColumnDef) []foldKind {
	src := collationSource{cols: make([]namedCollation, len(columns))}
	any := false
	for i, col := range columns {
		src.cols[i] = namedCollation{col.Name, col.Collation}
		any = any || collationFolds(col.Collation)
	}
	if !any {
		return nil
	}
	var folds []foldKind
	for _, col := range stmt.Columns {
		if _, ok := col.(*query.StarExpr); ok {
			for _, c := range src.cols {
				folds = append(folds, collationFoldKind(c.collation))
			}
			continue
		}
		folds = append(folds, collationFoldKind(exprCollation(col, []collationSource{src}, "")))
	}
	return folds
}

// Set operations compare rows under their columns' collations: MySQL's
// UNION, INTERSECT and EXCEPT see 'Apple' and 'APPLE' of case-insensitive
// columns as one row (keeping the first one met), and their ORDER BY sorts
// them folded. The rows used to be compared byte-wise.

// RowFolds is, per result column, the fold its collation compares under.
type RowFolds []foldKind

// setOpFolds is, per result column of a set operation, the fold of its
// collation; nil when none folds.
func (c *Catalog) setOpFolds(stmt query.Statement) RowFolds {
	colls := c.resultCollations(stmt)
	first := firstSetOpBranch(stmt)
	n := len(colls)
	if first != nil && len(first.Columns) > n {
		n = len(first.Columns)
	}
	var folds RowFolds
	for i := 0; i < n; i++ {
		coll := ""
		if i < len(colls) {
			coll = colls[i]
		}
		k := collationFoldKind(coll)
		if coll == "" && first != nil && i < len(first.Columns) && isTextLiteralItem(first.Columns[i]) {
			// A string literal has the connection's collation, so
			// 'a' UNION 'A' is one row under a _ci default, as in MySQL.
			k = c.literalFold()
		}
		if k.on() {
			if folds == nil {
				folds = make(RowFolds, n)
			}
			folds[i] = k
		}
	}
	return folds
}

// firstSetOpBranch is the first SELECT of a set operation (or stmt).
func firstSetOpBranch(stmt query.Statement) *query.SelectStmt {
	for {
		switch s := stmt.(type) {
		case *query.SelectStmt:
			return s
		case *query.UnionStmt:
			stmt = s.Left
		default:
			return nil
		}
	}
}

// isTextLiteralItem reports a select item that is a string literal.
func isTextLiteralItem(e query.Expression) bool {
	if a, ok := e.(*query.AliasExpr); ok {
		e = a.Expr
	}
	sl, ok := e.(*query.StringLiteral)
	return ok && !sl.Hex
}

// SetOperationFolds is setOpFolds for the engine's top-level set
// operations.
func (c *Catalog) SetOperationFolds(stmt query.Statement) RowFolds {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.setOpFolds(stmt)
}

// FoldRowForCompare returns row with the string values of folding columns
// folded, for a set operation's de-duplication key and sort comparisons;
// row itself when no column folds.
func FoldRowForCompare(row []interface{}, folds RowFolds) []interface{} {
	if folds == nil {
		return row
	}
	out := make([]interface{}, len(row))
	copy(out, row)
	for i := range out {
		if i < len(folds) && folds[i].on() && out[i] != nil {
			if ps, isPtr := out[i].(*string); isPtr && ps == nil {
				continue
			}
			if s, ok := toString(out[i]); ok {
				out[i] = folds[i].foldString(s)
			}
		}
	}
	return out
}

// FoldValueForCompare folds v when column i of a set operation folds.
func FoldValueForCompare(v interface{}, i int, folds RowFolds) interface{} {
	if v == nil || i >= len(folds) || !folds[i].on() {
		return v
	}
	if ps, isPtr := v.(*string); isPtr && ps == nil {
		return v
	}
	if s, ok := toString(v); ok {
		return folds[i].foldString(s)
	}
	return v
}

// markOrderByJSON marks the result columns ORDER BY items sort on that
// are plain references to a JSON column of a derived result (a JSON
// column, or a column of extractions, jsonExtractMarker): they sort in
// MySQL's JSON order, numbers before strings before arrays before
// booleans, as `ORDER BY j->'$.k'` does.
func (c *Catalog) markOrderByJSON(stmt *query.SelectStmt, selectCols []selectColInfo, columns []ColumnDef) {
	if stmt == nil {
		return
	}
	exprs := stmt.Columns
	for _, e := range exprs {
		if _, star := e.(*query.StarExpr); star {
			exprs = nil
			break
		}
	}
	ctx := &EvalContext{Catalog: c, Columns: columns}
	for obIdx, ob := range stmt.OrderBy {
		idx := resolveOrderByColumnIndex(ob.Expr, obIdx, selectCols)
		if idx < 0 || idx >= len(selectCols) || selectCols[idx].isAggregate || selectCols[idx].isWindow {
			continue
		}
		expr := ob.Expr
		if idx < len(exprs) {
			expr = unaliased(exprs[idx])
		}
		switch x := expr.(type) {
		case *query.Identifier:
			selectCols[idx].jsonKind = ctx.JSONColumnKind("", x.Name)
		case *query.QualifiedIdentifier:
			selectCols[idx].jsonKind = ctx.JSONColumnKind(x.Table, x.Column)
		}
	}
}

// unsignedIntegerType reports a declared UNSIGNED integer type.
func unsignedIntegerType(sqlType string) bool {
	t := strings.ToUpper(sqlType)
	return strings.Contains(t, "UNSIGNED") && strings.Contains(t, "INT")
}

// binaryDeclaredType reports a declared BINARY, VARBINARY or BLOB type.
func binaryDeclaredType(sqlType string) bool {
	d, ok := mysqlDeclaredColumnType(sqlType)
	return ok && binaryDataType(d.dataType)
}

// binarySyntaxMarker is the binary marker of a select item that is a
// binary string by its syntax alone (binaryMarker): a hex or bit literal
// (VARBINARY of its length) or CAST AS BINARY[(n)]; "" for others.
func binarySyntaxMarker(e query.Expression) string {
	if lit, ok := query.IsHexLiteral(e); ok && lit != nil {
		return binaryMarker + fmt.Sprintf("VARBINARY(%d)", len(lit.Value))
	}
	if cast, ok := e.(*query.CastExpr); ok && strings.EqualFold(cast.TypeName, "BINARY") && cast.Charset == "" {
		if cast.Length > 0 {
			return binaryMarker + fmt.Sprintf("BINARY(%d)", cast.Length)
		}
		return binaryMarker + "VARBINARY(65535)"
	}
	return ""
}

// setOpBranchItem is select item i of side's first query block, inside
// its parentheses, nil when it has none (a star).
func setOpBranchItem(side query.Statement, i int) query.Expression {
	for depth := 0; depth < 32; depth++ {
		switch x := side.(type) {
		case *query.UnionStmt:
			side = x.Left
			continue
		case *query.SelectStmt:
			if inner := parenthesizedQueryOf(x); inner != nil {
				side = inner
				continue
			}
			if i >= len(x.Columns) {
				return nil
			}
			for _, col := range x.Columns {
				if _, star := col.(*query.StarExpr); star {
					return nil
				}
			}
			return unaliased(x.Columns[i])
		}
		return nil
	}
	return nil
}

// rightCollation is right's collation i, "" past its end.
func rightCollation(right []namedCollation, i int) string {
	if i < len(right) {
		return right[i].collation
	}
	return ""
}

func isNullItem(e query.Expression) bool {
	_, ok := e.(*query.NullLiteral)
	return ok
}

// mergedDecimalMarker is the DECIMAL marker of a set operation column
// whose branches carry markers a (possibly "": a NULL branch) and b: the
// most integer digits and the largest scale.
func mergedDecimalMarker(a, b string) string {
	if a == "" {
		return b
	}
	pa, sa := decimalPrecisionScaleOf(strings.TrimPrefix(a, decimalMarker))
	pb, sb := decimalPrecisionScaleOf(strings.TrimPrefix(b, decimalMarker))
	if sa == sb && pa >= pb {
		return a
	}
	scale := sa
	if sb > scale {
		scale = sb
	}
	digits := pa - sa
	if pb-sb > digits {
		digits = pb - sb
	}
	p := digits + scale
	if p > 65 {
		p = 65
	}
	return decimalMarker + "DECIMAL(" + strconv.Itoa(p) + "," + strconv.Itoa(scale) + ")"
}
