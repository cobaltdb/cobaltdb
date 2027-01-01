package catalog

import (
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Collations. Strings compare byte-wise (utf8mb4_bin) unless a column has
// a case-insensitive collation (any name ending in _ci, from its COLLATE
// clause or its table's default), or an operand says `COLLATE name` /
// `BINARY`. A comparison with such an operand compares folded values:
// lowercased, with the accents of Latin letters removed, as MySQL's
// utf8mb4_0900_ai_ci and utf8mb4_general_ci do for the common cases.
// Trailing spaces are significant (NO PAD) and 'ß' stays distinct.
//
// Indexes on a folding column store folded keys (IndexDef.Folded), so
// lookups and UNIQUE see 'A' and 'a' as one value. Indexes built before
// collations were honored are not folded; they are not used for lookups on
// a folding column until REINDEX rebuilds them, and their UNIQUE stays
// binary.

// collationFolds reports whether a collation compares case-insensitively.
func collationFolds(name string) bool {
	n := strings.ToLower(name)
	return strings.HasSuffix(n, "_ci") || n == "nocase"
}

// columnFolds reports whether a column compares case-insensitively.
func columnFolds(col *ColumnDef) bool {
	return col != nil && col.Collation != "" && collationFolds(col.Collation)
}

// ftsFoldString is s as full-text search compares words: case and Latin
// accents ignored.
func ftsFoldString(s string) string {
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			ascii = false
			break
		}
	}
	if ascii {
		for i := 0; i < len(s); i++ {
			if 'A' <= s[i] && s[i] <= 'Z' {
				return strings.ToLower(s)
			}
		}
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if base, ok := accentBase[r]; ok {
			r = base
		} else {
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

// explicitCollation returns the collation of a `x COLLATE name` or
// `BINARY x` operand.
func explicitCollation(fc *query.FunctionCall) (string, bool) {
	if !strings.EqualFold(fc.Name, query.CollateFunction) || len(fc.Args) != 2 {
		return "", false
	}
	lit, ok := fc.Args[1].(*query.StringLiteral)
	if !ok {
		return "", false
	}
	return lit.Value, true
}

func init() {
	scalarFunctionHandlers[query.CollateFunction] = func(args []interface{}) (interface{}, error) {
		if len(args) == 0 {
			return nil, nil
		}
		return args[0], nil
	}
}

// noteCollation records that a folding collation is in use, which turns on
// the per-comparison collation checks (they cost nothing until then).
func (c *Catalog) noteCollation(cols []ColumnDef) {
	for i := range cols {
		if columnFolds(&cols[i]) {
			c.foldingCollations.Store(true)
		}
		if cols[i].Invisible || cols[i].Hidden {
			c.invisibleColumns.Store(true)
		}
		if enumValues(cols[i].SQLType) != nil || setValues(cols[i].SQLType) != nil {
			c.enumColumns.Store(true)
		}
		if strings.EqualFold(cols[i].Type, "JSON") {
			c.jsonColumns.Store(true)
		}
		if cols[i].SQLType != "" && declaredLimitsFor(cols[i].SQLType).isTime {
			c.timeColumns.Store(true)
		}
		if cols[i].SQLType != "" && declaredLimitsFor(cols[i].SQLType).isYear {
			c.yearColumns.Store(true)
		}
	}
}

// ComparisonFold implements query.CollationEvaluator: a comparison folds
// when an operand states a case-insensitive collation (`x COLLATE ..._ci`)
// or, with no operand stating one, when either is a column of a folding
// collation.
func (ctx *EvalContext) ComparisonFold(a, b query.Expression) query.Folder {
	if k := ctx.comparisonFoldKind(a, b); k != foldNone {
		return k
	}
	return nil
}

// comparisonFoldKind is the fold of a comparison of a and b.
func (ctx *EvalContext) comparisonFoldKind(a, b query.Expression) foldKind {
	explicitA, foldA := ctx.operandCollation(a)
	explicitB, foldB := ctx.operandCollation(b)
	switch {
	case explicitA:
		return foldA
	case explicitB:
		return foldB
	}
	if ctx.binaryColumnRef(a) || ctx.binaryColumnRef(b) {
		// A BINARY/VARBINARY/BLOB column's binary charset wins over an
		// implicit collation: s = b compares bytes ('ABC' = 'abc' is 0).
		return foldNone
	}
	if foldA == foldNone && foldB == foldNone && ctx.Catalog != nil &&
		(ctx.implicitCharOperand(a) && ctx.binaryLiteralOperand(b) || ctx.implicitCharOperand(b) && ctx.binaryLiteralOperand(a)) {
		// A binary literal is coercible: CAST(x AS CHAR) (implicit)
		// decides, so CAST('St' AS CHAR) = 0x7374 holds under a _ci
		// connection collation while 'St' = 0x7374 compares bytes.
		return ctx.Catalog.literalFold()
	}
	if foldA == foldNone && foldB == foldNone && ctx.Catalog != nil && ctx.isLiteralOperand(a) && ctx.isLiteralOperand(b) {
		// Two literals (or bound values) compare under the default
		// collation, MySQL's connection collation: 'a' = 'A' is true
		// under utf8mb4_0900_ai_ci.
		return ctx.Catalog.literalFold()
	}
	if foldA.on() != foldB.on() && (ctx.declaredBinaryColumn(a) || ctx.declaredBinaryColumn(b)) {
		// Two column collations: a declared binary one (utf8mb4_bin) wins
		// over a case-insensitive one, as in MySQL.
		return foldNone
	}
	return foldA.orFold(foldB)
}

// binaryColumnRef reports a reference to a BINARY, VARBINARY or BLOB
// column.
func (ctx *EvalContext) binaryColumnRef(e query.Expression) bool {
	return ctx.binaryColumnRefAt(e, 0)
}

func (ctx *EvalContext) binaryColumnRefAt(e query.Expression, depth int) bool {
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		return ctx.IsBinaryStringColumn(e)
	case *query.FunctionCall:
		// UPPER(b), CONCAT(b, 'x'): a binary column's string.
		if depth > 8 || !collationKeepingFunctions[strings.ToUpper(x.Name)] || !ctx.IsBinaryString(x) {
			return false
		}
		for _, a := range collationArgs(x) {
			if ctx.binaryColumnRefAt(a, depth+1) {
				return true
			}
		}
	}
	return false
}

// literalFold is the fold literals compare under: the session's
// collation_connection when bound (SET NAMES ... COLLATE x), else the
// default collation.
func (c *Catalog) literalFold() foldKind {
	if v, ok := connectionCollations.Load(goroutineID()); ok {
		return v.(connectionCollation).fold
	}
	return foldKind(c.literalsFold.Load())
}

// literalCollation is the collation of a string literal: the session's
// @@collation_connection when bound, else the server's.
func (c *Catalog) literalCollation() string {
	if v, ok := connectionCollations.Load(goroutineID()); ok {
		return v.(connectionCollation).name
	}
	return c.ServerCollation()
}

// connectionCollation is a goroutine's bound @@collation_connection.
type connectionCollation struct {
	fold foldKind
	name string
}

var connectionCollations sync.Map // goroutine id -> connectionCollation (BindConnectionCollation)

// BindConnectionCollation sets the collation literal-only comparisons use
// (the session's @@collation_connection) on the calling goroutine until
// the returned function runs: after SET NAMES utf8mb4 COLLATE utf8mb4_bin
// 'a' = 'A' is false, while the server default folded it.
func BindConnectionCollation(name string) func() {
	gid := goroutineID()
	prev, had := connectionCollations.Load(gid)
	// The name as the session reports it (latin1_swedish_ci after SET
	// NAMES latin1), the fold by the stored collation it stands for.
	connectionCollations.Store(gid, connectionCollation{
		fold: collationFoldKind(normalizeCollation(name)), name: strings.ToLower(name)})
	return func() {
		if had {
			connectionCollations.Store(gid, prev)
			return
		}
		connectionCollations.Delete(gid)
	}
}

// isLiteralOperand reports whether e is a string literal (not a hex or
// bit literal), a placeholder, or a collation-keeping string function of
// them (TRIM('ABC'), CONCAT('a', ?)): MySQL gives those the connection
// collation too, so TRIM('ABC') = 'abc' holds under a _ci one.
//
// The formatting and hashing functions (HEX, MD5, DATE_FORMAT, ...,
// `query.ConnectionCharsetFunction`) and CAST AS CHAR have the connection
// collation whatever their arguments are, and a collation-keeping function
// of numbers (CONCAT(3), LOWER(n) of an INT column) builds a string in it.
func (ctx *EvalContext) isLiteralOperand(e query.Expression) bool {
	switch x := e.(type) {
	case *query.StringLiteral:
		// _binary 'Ab' is a binary string: 'ab' = _binary 'Ab' compares
		// bytes.
		return !x.Hex && !strings.EqualFold(x.Introducer, "_binary")
	case *query.PlaceholderExpr:
		return true
	case *query.CastExpr:
		return query.IsCharCast(x) && x.Charset == "" // CONVERT(x USING cs) has cs's collation
	case *query.FunctionCall:
		if query.ConnectionCharsetFunction(x) {
			return true
		}
		name := strings.ToUpper(x.Name)
		switch {
		case literalStringFunctions[name]:
		case !collationKeepingFunctions[name], name == "MIN", name == "MAX", name == "ANY_VALUE":
			return false
		}
		text := literalStringFunctions[name] // SPACE(3): a string of the connection's collation
		for _, a := range collationArgs(x) {
			switch a.(type) {
			case *query.NumberLiteral:
				text = true // CONCAT(3)
				continue
			case *query.NullLiteral:
				continue
			case *query.BooleanLiteral, *query.BinaryExpr, *query.FunctionCall:
				if query.NumberResultExpr(a, ctx) && !ctx.IsBinaryString(a) {
					text = true // RIGHT(1 > 0, -1), LOWER(ORD(s)): a number's text
					continue
				}
			case *query.Identifier, *query.QualifiedIdentifier:
				if ctx.nonStringColumn(a) {
					text = true // CONCAT(n) of an INT or DATE column
					continue
				}
			}
			if !ctx.isLiteralOperand(a) {
				return false
			}
			text = true
		}
		return text
	}
	return false
}

// binaryLiteralOperand reports a hex or bit literal or a _binary
// literal, or a collation-keeping function of literals one of which is
// such (ELT(2, 'abc', 0x61FF62)): a binary string of coercible derivation.
func (ctx *EvalContext) binaryLiteralOperand(e query.Expression) bool {
	switch x := e.(type) {
	case *query.StringLiteral:
		return x.Hex || strings.EqualFold(x.Introducer, "_binary")
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if !literalStringFunctions[name] && (!collationKeepingFunctions[name] || name == "MIN" || name == "MAX" || name == "ANY_VALUE") {
			return false
		}
		binary := false
		for _, a := range collationArgs(x) {
			switch {
			case ctx.binaryLiteralOperand(a):
				binary = true
			case ctx.isLiteralOperand(a):
			default:
				if _, isNumber := a.(*query.NumberLiteral); !isNumber {
					return false
				}
			}
		}
		return binary
	}
	return false
}

// implicitCharOperand reports a character string of implicit derivation
// that takes the connection's collation: CAST(x AS CHAR), or a
// collation-keeping function of one (LOWER(CAST(x AS CHAR))).
func (ctx *EvalContext) implicitCharOperand(e query.Expression) bool {
	switch x := e.(type) {
	case *query.CastExpr:
		return query.IsCharCast(x) && x.Charset == ""
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if !collationKeepingFunctions[name] || name == "MIN" || name == "MAX" || name == "ANY_VALUE" {
			return false
		}
		for _, a := range collationArgs(x) {
			if ctx.implicitCharOperand(a) {
				return true
			}
		}
	}
	return false
}

// nonStringColumn reports a column of a declared type that holds no
// strings (numbers, temporal values): a string built from it has the
// connection's collation.
func (ctx *EvalContext) nonStringColumn(e query.Expression) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil || col.SQLType == "" {
		return false
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return false
	}
	switch d.dataType {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "serial", "bool", "boolean",
		"decimal", "numeric", "dec", "fixed", "float", "double", "real",
		"date", "datetime", "timestamp", "time", "year", "bit":
		return true
	}
	return false
}

// fixedResultCollations are the collations COLLATION() reports for
// functions whose result's collation does not come from the connection
// or an argument: MySQL's system functions are utf8mb3, binary strings
// and temporal values binary.
var fixedResultCollations = map[string]string{
	"UUID": "utf8mb3_general_ci", "USER": "utf8mb3_general_ci", "CURRENT_USER": "utf8mb3_general_ci",
	"SESSION_USER": "utf8mb3_general_ci", "SYSTEM_USER": "utf8mb3_general_ci", "DATABASE": "utf8mb3_general_ci",
	"SCHEMA": "utf8mb3_general_ci", "VERSION": "utf8mb3_general_ci", "CHARSET": "utf8mb3_general_ci",
	"COLLATION": "utf8mb3_general_ci",
	"COMPRESS":  "binary", "UNCOMPRESS": "binary", "UUID_TO_BIN": "binary", "UNHEX": "binary",
	"FROM_BASE64": "binary", "NOW": "binary", "CURRENT_TIMESTAMP": "binary", "SYSDATE": "binary",
	"CURDATE": "binary", "CURRENT_DATE": "binary", "CURTIME": "binary", "CURRENT_TIME": "binary",
	"UTC_DATE": "binary", "UTC_TIME": "binary", "UTC_TIMESTAMP": "binary", "LOCALTIME": "binary",
	"LOCALTIMESTAMP": "binary", "SEC_TO_TIME": "binary", "MAKETIME": "binary", "MAKEDATE": "binary",
	"FROM_DAYS": "binary", "LAST_DAY": "binary", "TIMEDIFF": "binary", "STR_TO_DATE": "binary",
	// A JSON value's text: JSON_UNQUOTE (and ->>) is utf8mb4_bin,
	// JSON_VALUE utf8mb4_0900_bin.
	"JSON_UNQUOTE": "utf8mb4_bin", "JSON_VALUE": "utf8mb4_0900_bin",
}

// literalStringFunctions build a string in the connection's collation
// from their arguments: over literals (or numbers) they compare like
// literals (STRCMP(EXPORT_SET(1, 'Straße', 'x'), 'naïve') folds).
var literalStringFunctions = map[string]bool{
	"EXPORT_SET": true, "MAKE_SET": true, "REPEAT": true, "SPACE": true, "INSERT": true,
	"ELT": true, "QUOTE": true, "SOUNDEX": true, "SUBSTRING_INDEX": true,
	"REGEXP_SUBSTR": true, "REGEXP_REPLACE": true,
}

// declaredBinaryColumn reports whether e is a column whose declared
// collation compares byte-wise (utf8mb4_bin, binary).
// DeclaredBinaryColumn implements query.BinaryCollationColumnEvaluator.
func (ctx *EvalContext) DeclaredBinaryColumn(e query.Expression) bool {
	return ctx.declaredBinaryColumn(e)
}

func (ctx *EvalContext) declaredBinaryColumn(e query.Expression) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col != nil && strings.EqualFold(col.Type, "JSON") {
		return true // JSON text is utf8mb4_bin: s BETWEEN j AND ... compares bytes
	}
	return col != nil && col.Collation != "" && !collationFolds(col.Collation)
}

// operandCollation reports whether e names its collation explicitly and
// how its collation folds.
func (ctx *EvalContext) operandCollation(e query.Expression) (explicit bool, folds foldKind) {
	switch x := e.(type) {
	case *query.FunctionCall:
		if name, ok := explicitCollation(x); ok {
			return true, collationFoldKind(name)
		}
		// LEFT(s, 3), UPPER(s), CONCAT(s, ...) keep their string argument's
		// collation (MySQL's derivation): grouping or comparing them on a
		// case-insensitive column folds too, and so do SUBSTRING_INDEX,
		// QUOTE, ELT, INSERT, REPEAT, ... of one (literalStringFunctions).
		if n := strings.ToUpper(x.Name); collationKeepingFunctions[n] || literalStringFunctions[n] {
			for _, arg := range collationArgs(x) {
				if explicit, folds := ctx.operandCollation(arg); explicit || folds.on() {
					return explicit, folds
				}
			}
		}
	case *query.CaseExpr:
		// CASE takes its result branches' collation.
		for _, w := range x.Whens {
			if explicit, folds := ctx.operandCollation(w.Result); explicit || folds.on() {
				return explicit, folds
			}
		}
		if x.Else != nil {
			return ctx.operandCollation(x.Else)
		}
	case *query.AliasExpr:
		return ctx.operandCollation(x.Expr)
	case *query.CastExpr:
		if strings.EqualFold(x.TypeName, "BINARY") {
			// A binary string compares byte-wise, whatever the other
			// operand's collation (s = CAST('abc' AS BINARY)).
			return true, foldNone
		}
		if query.IsCharCast(x) && x.Charset != "" {
			// CONVERT(x USING utf8mb4) compares under utf8mb4_0900_ai_ci,
			// like a column of that collation.
			return false, collationFoldKind(castCharsetCollation(x.Charset))
		}
	case *query.Identifier:
		if ctx.Catalog != nil && ctx.Catalog.foldingCollations.Load() {
			return false, columnFoldKind(ctx.columnNamed("", x.Name))
		}
	case *query.QualifiedIdentifier:
		if ctx.Catalog != nil && ctx.Catalog.foldingCollations.Load() {
			return false, columnFoldKind(ctx.columnNamed(x.Table, x.Column))
		}
	}
	return false, foldNone
}

// columnNamed resolves a column reference like EvalIdentifier and
// EvalQualifiedIdentifier do.
func (ctx *EvalContext) columnNamed(table, column string) *ColumnDef {
	if table != "" {
		for i := range ctx.Columns {
			if strings.EqualFold(ctx.Columns[i].Name, column) && strings.EqualFold(ctx.Columns[i].sourceTbl, table) {
				return &ctx.Columns[i]
			}
		}
	}
	for i := range ctx.Columns {
		if strings.EqualFold(ctx.Columns[i].Name, column) {
			return &ctx.Columns[i]
		}
	}
	return nil
}

// columnTakesCollation reports whether a column holds text a collation
// applies to (CHAR, VARCHAR, TEXT, ENUM, SET; not JSON or temporal types).
func columnTakesCollation(col *ColumnDef) bool {
	if col.SQLType == "" {
		return strings.EqualFold(col.Type, "TEXT")
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	return ok && d.charLen != nil && !binaryDataType(d.dataType)
}

// binaryDataType reports whether a MySQL data type holds bytes, which
// have no collation (BINARY, VARBINARY, the BLOBs).
func binaryDataType(dataType string) bool {
	switch dataType {
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return true
	}
	return false
}

// applyTableCollation gives the text columns of a table without a
// collation of their own the table's default collation.
func applyTableCollation(t *TableDef) {
	normalizeTableCollations(t)
	if t.Collation == "" {
		return
	}
	for i := range t.Columns {
		if t.Columns[i].Collation == "" && columnTakesCollation(&t.Columns[i]) {
			t.Columns[i].Collation = t.Collation
			t.Columns[i].ForeignCharset = t.ForeignCharset
		}
	}
}

// indexFolds reports whether an index on cols of t should store folded
// keys: some column has a case-insensitive collation.
func indexFolds(t *TableDef, cols []string) bool {
	for _, name := range cols {
		if columnFolds(columnByName(t, name)) {
			return true
		}
	}
	return false
}

// indexColumnKey is the key part of one column's value in idx.
func indexColumnKey(idx *IndexDef, col *ColumnDef, v interface{}) string {
	if idx.prefixKeyed() && col != nil && columnTakesPrefix(col) {
		// The prefix first: the fold may change the number of characters.
		if n := idx.prefixLength(col.Name); n > 0 {
			v = keyPrefixValue(col, n, v)
		}
	}
	if idx != nil && idx.Folded {
		v = columnFoldKind(col).fold(v)
	}
	return typeTaggedKey(v)
}

// indexServesColumn reports whether idx can look up values of column
// colName: not when the column folds and the index is not folded (it
// would miss the case variants the comparison matches), nor through an
// index whose keys hold value prefixes.
func indexServesColumn(t *TableDef, idx *IndexDef, colName string) bool {
	if idx.prefixKeyed() {
		return false // keys hold value prefixes (catalog_unique_prefix.go)
	}
	return idx.Folded || t == nil || !columnFolds(columnByName(t, colName))
}

// pkServesColumn reports whether the primary key can look up values of
// colName: table keys hold the values as given, so not for a folding
// column.
func pkServesColumn(t *TableDef, colName string) bool {
	return t == nil || !columnFolds(columnByName(t, colName))
}

// columnValuesEqual compares two values of col under its collation.
func columnValuesEqual(col *ColumnDef, a, b interface{}) bool {
	if k := columnFoldKind(col); k.on() {
		a, b = k.fold(a), k.fold(b)
	}
	return compareValues(a, b) == 0
}

// normalizeCollation maps a declared collation to one the engine stores
// and reports (text is always UTF-8): utf8mb4_x and utf8mb3_x as given
// (utf8_x is MySQL 8's utf8mb3_x; keeping utf8mb3 keeps a dump loadable
// into MySQL, whose key length limit counts 3 bytes a character there),
// other case-insensitive collations (latin1_swedish_ci, NOCASE)
// utf8mb4_general_ci, and the rest utf8mb4_bin.
func normalizeCollation(name string) string {
	n := strings.ToLower(strings.TrimSpace(name))
	switch {
	case n == "":
		return ""
	case strings.HasPrefix(n, "utf8mb4_"), strings.HasPrefix(n, "utf8mb3_"):
		return n
	case strings.HasPrefix(n, "utf8_"):
		return "utf8mb3_" + strings.TrimPrefix(n, "utf8_")
	case collationFolds(n):
		return "utf8mb4_general_ci"
	}
	return "utf8mb4_bin"
}

// foreignCollation reports a declared collation of a character set the
// engine does not keep (latin1_swedish_ci, ascii_bin, NOCASE): stored as
// UTF-8 under a utf8mb4 collation (normalizeCollation).
func foreignCollation(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return n != "" && n != "binary" && !strings.HasPrefix(n, "utf8mb4_") && !strings.HasPrefix(n, "utf8mb3_") && !strings.HasPrefix(n, "utf8_")
}

// collationCharset is the character set a collation belongs to:
// utf8mb3 for utf8mb3_x, else utf8mb4.
// CollationCharset is the character set MySQL reports for a collation.
func CollationCharset(collation string) string { return collationCharset(collation) }

func collationCharset(collation string) string {
	if strings.HasPrefix(collation, "utf8mb3_") {
		return "utf8mb3"
	}
	return "utf8mb4"
}

// tableCollation is the collation a table reports: its default, or the
// engine's.
func tableCollation(t *TableDef) string {
	if t.Collation != "" {
		return t.Collation
	}
	return DefaultCollation
}

// normalizeTableCollations normalizes the collations of a table and its
// columns.
func normalizeTableCollations(t *TableDef) {
	if foreignCollation(t.Collation) {
		t.ForeignCharset = true
	}
	t.Collation = normalizeCollation(t.Collation)
	for i := range t.Columns {
		if foreignCollation(t.Columns[i].Collation) {
			t.Columns[i].ForeignCharset = true
		}
		t.Columns[i].Collation = normalizeCollation(t.Columns[i].Collation)
		if t.Columns[i].Collation != "" && t.Columns[i].SQLType != "" {
			// A BLOB/BINARY column given the table's collation (CobaltDB
			// 426325b..): bytes compare byte-wise, and SHOW CREATE TABLE
			// wrote a COLLATE MySQL refuses on a binary column.
			if d, ok := mysqlDeclaredColumnType(t.Columns[i].SQLType); ok && binaryDataType(d.dataType) {
				t.Columns[i].Collation, t.Columns[i].ExplicitCollation = "", false
			}
		}
	}
}

// joinColumnsFold is the fold a hash join on left[li] = right[ri]
// compares under.
func joinColumnsFold(left []ColumnDef, li int, right []ColumnDef, ri int) foldKind {
	var l, r *ColumnDef
	if li >= 0 && li < len(left) {
		l = &left[li]
	}
	if ri >= 0 && ri < len(right) {
		r = &right[ri]
	}
	binary := func(c *ColumnDef) bool { return c != nil && c.Collation != "" && !collationFolds(c.Collation) }
	if binary(l) || binary(r) {
		return foldNone // a declared binary collation wins (ComparisonFold)
	}
	if l != nil && r != nil && (!columnTakesCollation(l) || !columnTakesCollation(r)) {
		// Text against a number, date or byte column compares by that
		// type: a folded '-2' no longer equals -2.
		return foldNone
	}
	return columnFoldKind(l).orFold(columnFoldKind(r))
}

// exprFolds is the fold expr, evaluated over columns, compares under (a
// folding column or `x COLLATE ..._ci`).
func (c *Catalog) exprFolds(expr query.Expression, columns []ColumnDef) foldKind {
	if expr == nil {
		return foldNone
	}
	_, folds := (&EvalContext{Catalog: c, Columns: columns}).operandCollation(expr)
	return folds
}

// groupValue is v as GROUP BY spec keys it: folded when the grouped
// column or expression has a case-insensitive collation.
func (c *Catalog) groupValue(spec groupBySpec, columns []ColumnDef, v interface{}) interface{} {
	if spec.index >= 0 && spec.index < len(columns) {
		return columnFoldKind(&columns[spec.index]).fold(v)
	}
	return c.exprFolds(spec.expr, columns).fold(v)
}

// markFoldingSelectColsExprs marks the result columns of a single-table
// SELECT that DISTINCT and ORDER BY compare folded: plain columns with a
// case-insensitive collation, and expression columns whose collation folds
// (LEFT(s, 2), UPPER(s) over such a column; operandCollation), given the
// statement's select list (exprs, nil when it has a *): DISTINCT LEFT(s,
// 2) kept 'Ap' and 'AP' apart.
func markFoldingSelectColsExprs(c *Catalog, cols []selectColInfo, table *TableDef, exprs []query.Expression) {
	if table == nil {
		return
	}
	for _, e := range exprs {
		if _, star := e.(*query.StarExpr); star {
			exprs = nil
			break
		}
	}
	for i := range cols {
		ci := &cols[i]
		if ci.isAggregate || ci.isWindow || ci.hasEmbeddedAgg {
			continue
		}
		plain := ci.index >= 0 && ci.index < len(table.Columns)
		if plain && ci.originalExpr != nil {
			_, id := ci.originalExpr.(*query.Identifier)
			_, qid := ci.originalExpr.(*query.QualifiedIdentifier)
			plain = id || qid
		}
		if !plain {
			if c != nil && i < len(exprs) {
				_, ci.folds = (&EvalContext{Catalog: c, Columns: table.Columns}).operandCollation(exprs[i])
			}
			continue
		}
		ci.folds = columnFoldKind(&table.Columns[ci.index])
		ci.text = characterColumn(&table.Columns[ci.index])
		ci.enum = orderValues(table.Columns[ci.index].SQLType)
		ci.jsonKind = columnJSONKind(&table.Columns[ci.index])
	}
}

// markOrderByTexts marks the result columns ORDER BY items sort on that
// read a character column of columns (a joined or derived result's) as
// text, compared as strings (compareTextValues) rather than as the dates
// or times their values may spell.
func (c *Catalog) markOrderByTexts(stmt *query.SelectStmt, selectCols []selectColInfo, columns []ColumnDef) {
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
		if idx < 0 || idx >= len(selectCols) {
			continue
		}
		ci := &selectCols[idx]
		if ci.text || ci.isAggregate || ci.isWindow {
			continue
		}
		expr := ob.Expr
		if idx < len(exprs) {
			expr = exprs[idx]
		} else if _, positional := expr.(*query.NumberLiteral); positional {
			switch {
			case ci.sourceExpr != nil:
				expr = ci.sourceExpr
			case ci.tableName != "":
				expr = &query.QualifiedIdentifier{Table: ci.tableName, Column: ci.name}
			default:
				expr = &query.Identifier{Name: ci.name}
			}
		}
		ci.text = ctx.characterOperand(expr)
	}
}

// columnJSONKind is query.JSONOperandKind of a column: 1 for a JSON
// column, 2 for one holding extracted values, 0 otherwise. ORDER BY of a
// JSON column sorts in MySQL's JSON order, not by the stored text.
func columnJSONKind(col *ColumnDef) int {
	switch {
	case !strings.EqualFold(col.Type, "JSON"):
		return 0
	case col.jsonExtracted:
		return 2
	}
	return 1
}

// markOrderByFolds marks the result columns ORDER BY items sort on as
// folding when their expression (the select-list item, or the ORDER BY
// expression for a hidden column) has a case-insensitive collation over
// columns, so a join or derived result sorts 'apple' next to 'Apple' as
// MySQL does under a _ci collation.
func (c *Catalog) markOrderByFolds(stmt *query.SelectStmt, selectCols []selectColInfo, columns []ColumnDef) {
	if c == nil || stmt == nil {
		return
	}
	c.markOrderByTexts(stmt, selectCols, columns)
	if !c.foldingCollations.Load() {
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
		if idx < 0 || idx >= len(selectCols) {
			continue
		}
		ci := &selectCols[idx]
		if ci.folds.on() || ci.isAggregate || ci.isWindow {
			continue
		}
		expr := ob.Expr
		if idx < len(exprs) {
			expr = exprs[idx]
		} else if _, positional := expr.(*query.NumberLiteral); positional {
			// ORDER BY n of a column a star expanded into: that column
			// (a derived set operation's text column folds by its
			// collation, as ORDER BY name does).
			switch {
			case ci.sourceExpr != nil:
				expr = ci.sourceExpr
			case ci.tableName != "":
				expr = &query.QualifiedIdentifier{Table: ci.tableName, Column: ci.name}
			default:
				expr = &query.Identifier{Name: ci.name}
			}
		}
		_, ci.folds = ctx.operandCollation(expr)
		// An ENUM column of the derived result (information_schema's,
		// enumMarker) sorts by member position.
		name := ""
		switch x := expr.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			name = x.Column
		}
		for j := range columns {
			if name != "" && strings.EqualFold(columns[j].Name, name) && enumValues(columns[j].SQLType) != nil {
				ci.enum = orderValues(columns[j].SQLType)
				break
			}
		}
	}
}

// foldSelectedRow returns row with the values of folding result columns
// folded, for DISTINCT keys.
func foldSelectedRow(row []interface{}, cols []selectColInfo) []interface{} {
	var out []interface{}
	for i := range row {
		if i < len(cols) && cols[i].folds.on() {
			if out == nil {
				out = append([]interface{}(nil), row...)
			}
			out[i] = cols[i].folds.fold(row[i])
		}
	}
	if out == nil {
		return row
	}
	return out
}

// SetDefaultCollation sets the server's default collation: the collation
// of tables created without a COLLATE or CHARSET option ("" keeps them
// byte-wise) unless the database has its own (SetSchemaCollation), and
// the connection's.
func (c *Catalog) SetDefaultCollation(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	server := normalizeCollation(name)
	c.literalsFold.Store(uint32(collationFoldKind(server)))
	reported := server
	if reported == "" {
		reported = DefaultCollation
	}
	c.serverCollation.Store(&reported)
	c.serverDefault = server
	c.applyTableDefaultLocked(server)
}

// applyTableDefaultLocked makes the database's collation, else server,
// the default of new tables and what DatabaseCollation reports.
func (c *Catalog) applyTableDefaultLocked(server string) {
	c.defaultCollation = server
	if c.schemaCollation != "" {
		c.defaultCollation = c.schemaCollation
	}
	reported := c.defaultCollation
	if reported == "" {
		reported = DefaultCollation
	}
	c.databaseCollation.Store(&reported)
}

// schemaCollationKey keeps the database's default collation in the
// catalog tree (outside the "schema:" names).
const schemaCollationKey = "dbdefault:collation"

// SetSchemaCollation sets the database's default collation, as MySQL's
// ALTER DATABASE ... CHARACTER SET/COLLATE (and CREATE DATABASE) do: the
// collation of tables created afterwards without their own, reported by
// @@collation_database, SCHEMATA and SHOW CREATE DATABASE. Existing tables
// keep theirs. Huginn's migrations alter the database to utf8_unicode_ci
// and then create tables without options, which MySQL gives
// utf8mb3_unicode_ci; they got the server's collation.
func (c *Catalog) SetSchemaCollation(name string) error {
	name = normalizeCollation(name)
	if c == nil || name == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tree != nil {
		if err := c.tree.Put([]byte(schemaCollationKey), []byte(name)); err != nil {
			return err
		}
	}
	c.schemaCollation = name
	c.applyTableDefaultLocked(c.serverDefault)
	return nil
}

// loadSchemaCollationLocked reads the collation SetSchemaCollation kept.
func (c *Catalog) loadSchemaCollationLocked() {
	if c.tree == nil {
		return
	}
	if v, err := c.tree.Get([]byte(schemaCollationKey)); err == nil && len(v) > 0 {
		c.schemaCollation = normalizeCollation(string(v))
		c.applyTableDefaultLocked(c.serverDefault)
	}
}

// DatabaseCollation is the database's default collation as MySQL reports
// it (@@collation_database, SCHEMATA, SHOW CREATE DATABASE): the one
// SetSchemaCollation gave, else the server's (SetDefaultCollation), else
// DefaultCollation. Directus compared it with its tables' collations and
// warned that every table of a server started with -default-collation
// utf8mb4_0900_ai_ci did not match "the database's default collation
// (utf8mb4_bin)".
func (c *Catalog) DatabaseCollation() string {
	if c != nil {
		if p := c.databaseCollation.Load(); p != nil {
			return *p
		}
	}
	return DefaultCollation
}

// ServerCollation is the server's default collation
// (@@collation_server, @@collation_connection, string literals): the one
// SetDefaultCollation gave, else DefaultCollation.
func (c *Catalog) ServerCollation() string {
	if c != nil {
		if p := c.serverCollation.Load(); p != nil {
			return *p
		}
	}
	return DefaultCollation
}

// SessionSQLModeReader is a bound user variable store (the engine's
// session) that also reports the session's sql_mode.
type SessionSQLModeReader interface {
	SessionSQLMode() string
}

// SessionVariableReader is implemented by a bound user variable store
// that holds the session's own system variable values
// (information_schema.SESSION_VARIABLES).
type SessionVariableReader interface {
	SessionSystemVariable(name string) (interface{}, bool)
}

// systemVariable is systemVariableValue with the variables that depend on
// the catalog's configuration.
func (c *Catalog) systemVariable(name string) interface{} {
	if user, ok := userVariableName(name); ok {
		// A user variable left in a trigger body reads the session's.
		if store := boundUserVariables(); store != nil {
			return store.UserVariable(user)
		}
	}
	n := strings.ToLower(strings.TrimLeft(name, "@"))
	global := strings.HasPrefix(n, "global.")
	for _, scope := range []string{"session.", "global.", "local."} {
		n = strings.TrimPrefix(n, scope)
	}
	if n == "sql_mode" && !global {
		// A stored program body (parsed at CREATE, without the session's
		// variables) reads the session's sql_mode, which a procedure sets
		// to its creation mode while it runs.
		if store, ok := boundUserVariables().(SessionSQLModeReader); ok {
			return store.SessionSQLMode()
		}
	}
	switch n {
	case "read_only", "super_read_only":
		if c.serverReadOnly.Load() {
			return int64(1) // a replica (SetServerReadOnly)
		}
		return int64(0)
	case "collation_connection", "collation_server":
		return c.ServerCollation()
	case "collation_database":
		return c.DatabaseCollation()
	case "character_set_database":
		return collationCharset(c.DatabaseCollation())
	case "secure_file_priv":
		if dir := c.SecureFilePriv(); dir != "" {
			return dir
		}
		return nil
	}
	return systemVariableValue(name)
}

var accentBase = map[rune]rune{
	'À': 'a', 'Á': 'a', 'Â': 'a', 'Ã': 'a', 'Ä': 'a', 'Å': 'a', 'Ç': 'c', 'È': 'e',
	'É': 'e', 'Ê': 'e', 'Ë': 'e', 'Ì': 'i', 'Í': 'i', 'Î': 'i', 'Ï': 'i', 'Ñ': 'n',
	'Ò': 'o', 'Ó': 'o', 'Ô': 'o', 'Õ': 'o', 'Ö': 'o', 'Ø': 'o', 'Ù': 'u', 'Ú': 'u',
	'Û': 'u', 'Ü': 'u', 'Ý': 'y', 'à': 'a', 'á': 'a', 'â': 'a', 'ã': 'a', 'ä': 'a',
	'å': 'a', 'ç': 'c', 'è': 'e', 'é': 'e', 'ê': 'e', 'ë': 'e', 'ì': 'i', 'í': 'i',
	'î': 'i', 'ï': 'i', 'ñ': 'n', 'ò': 'o', 'ó': 'o', 'ô': 'o', 'õ': 'o', 'ö': 'o',
	'ø': 'o', 'ù': 'u', 'ú': 'u', 'û': 'u', 'ü': 'u', 'ý': 'y', 'ÿ': 'y', 'Ā': 'a',
	'ā': 'a', 'Ă': 'a', 'ă': 'a', 'Ą': 'a', 'ą': 'a', 'Ć': 'c', 'ć': 'c', 'Ĉ': 'c',
	'ĉ': 'c', 'Ċ': 'c', 'ċ': 'c', 'Č': 'c', 'č': 'c', 'Ď': 'd', 'ď': 'd', 'Đ': 'd',
	'đ': 'd', 'Ē': 'e', 'ē': 'e', 'Ĕ': 'e', 'ĕ': 'e', 'Ė': 'e', 'ė': 'e', 'Ę': 'e',
	'ę': 'e', 'Ě': 'e', 'ě': 'e', 'Ĝ': 'g', 'ĝ': 'g', 'Ğ': 'g', 'ğ': 'g', 'Ġ': 'g',
	'ġ': 'g', 'Ģ': 'g', 'ģ': 'g', 'Ĥ': 'h', 'ĥ': 'h', 'Ħ': 'h', 'ħ': 'h', 'Ĩ': 'i',
	'ĩ': 'i', 'Ī': 'i', 'ī': 'i', 'Ĭ': 'i', 'ĭ': 'i', 'Į': 'i', 'į': 'i', 'İ': 'i',
	'ı': 'i', 'Ĵ': 'j', 'ĵ': 'j', 'Ķ': 'k', 'ķ': 'k', 'Ĺ': 'l', 'ĺ': 'l', 'Ļ': 'l',
	'ļ': 'l', 'Ľ': 'l', 'ľ': 'l', 'Ŀ': 'l', 'ŀ': 'l', 'Ł': 'l', 'ł': 'l', 'Ń': 'n',
	'ń': 'n', 'Ņ': 'n', 'ņ': 'n', 'Ň': 'n', 'ň': 'n', 'Ō': 'o', 'ō': 'o', 'Ŏ': 'o',
	'ŏ': 'o', 'Ő': 'o', 'ő': 'o', 'Ŕ': 'r', 'ŕ': 'r', 'Ŗ': 'r', 'ŗ': 'r', 'Ř': 'r',
	'ř': 'r', 'Ś': 's', 'ś': 's', 'Ŝ': 's', 'ŝ': 's', 'Ş': 's', 'ş': 's', 'Š': 's',
	'š': 's', 'Ţ': 't', 'ţ': 't', 'Ť': 't', 'ť': 't', 'Ŧ': 't', 'ŧ': 't', 'Ũ': 'u',
	'ũ': 'u', 'Ū': 'u', 'ū': 'u', 'Ŭ': 'u', 'ŭ': 'u', 'Ů': 'u', 'ů': 'u', 'Ű': 'u',
	'ű': 'u', 'Ų': 'u', 'ų': 'u', 'Ŵ': 'w', 'ŵ': 'w', 'Ŷ': 'y', 'ŷ': 'y', 'Ÿ': 'y',
	'Ź': 'z', 'ź': 'z', 'Ż': 'z', 'ż': 'z', 'Ž': 'z', 'ž': 'z', 'ſ': 's', 'Ơ': 'o',
	'ơ': 'o', 'Ư': 'u', 'ư': 'u', 'Ǎ': 'a', 'ǎ': 'a', 'Ǐ': 'i', 'ǐ': 'i', 'Ǒ': 'o',
	'ǒ': 'o', 'Ǔ': 'u', 'ǔ': 'u', 'Ǖ': 'u', 'ǖ': 'u', 'Ǘ': 'u', 'ǘ': 'u', 'Ǚ': 'u',
	'ǚ': 'u', 'Ǜ': 'u', 'ǜ': 'u', 'Ǟ': 'a', 'ǟ': 'a', 'Ǡ': 'a', 'ǡ': 'a', 'Ǧ': 'g',
	'ǧ': 'g', 'Ǩ': 'k', 'ǩ': 'k', 'Ǫ': 'o', 'ǫ': 'o', 'Ǭ': 'o', 'ǭ': 'o', 'ǰ': 'j',
	'Ǵ': 'g', 'ǵ': 'g', 'Ǹ': 'n', 'ǹ': 'n', 'Ǻ': 'a', 'ǻ': 'a', 'Ȁ': 'a', 'ȁ': 'a',
	'Ȃ': 'a', 'ȃ': 'a', 'Ȅ': 'e', 'ȅ': 'e', 'Ȇ': 'e', 'ȇ': 'e', 'Ȉ': 'i', 'ȉ': 'i',
	'Ȋ': 'i', 'ȋ': 'i', 'Ȍ': 'o', 'ȍ': 'o', 'Ȏ': 'o', 'ȏ': 'o', 'Ȑ': 'r', 'ȑ': 'r',
	'Ȓ': 'r', 'ȓ': 'r', 'Ȕ': 'u', 'ȕ': 'u', 'Ȗ': 'u', 'ȗ': 'u', 'Ș': 's', 'ș': 's',
	'Ț': 't', 'ț': 't', 'Ȟ': 'h', 'ȟ': 'h', 'Ȧ': 'a', 'ȧ': 'a', 'Ȩ': 'e', 'ȩ': 'e',
	'Ȫ': 'o', 'ȫ': 'o', 'Ȭ': 'o', 'ȭ': 'o', 'Ȯ': 'o', 'ȯ': 'o', 'Ȱ': 'o', 'ȱ': 'o',
	'Ȳ': 'y', 'ȳ': 'y',
}

// markResultColumnFolds marks the result columns (visible ones and hidden
// ones appended after them) whose collation folds over columns: plain
// columns and expressions by operandCollation, MIN/MAX by their argument.
// The window code of joins, which has no table there, reads the flags
// (windowExprFolds), and so do DISTINCT of joins and grouped queries
// (selectColFolds), which compared byte-wise.
func (c *Catalog) markResultColumnFolds(stmt *query.SelectStmt, selectCols []selectColInfo, columns []ColumnDef) {
	if !c.foldingCollations.Load() || stmt == nil {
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
	for i := range selectCols {
		ci := &selectCols[i]
		if ci.folds.on() || ci.isWindow || ci.hasEmbeddedAgg || len(ci.embeddedWindows) > 0 {
			continue
		}
		if ci.isAggregate {
			if (ci.aggregateType == "MIN" || ci.aggregateType == "MAX") && len(ci.aggregateArgs) > 0 {
				_, ci.folds = ctx.operandCollation(ci.aggregateArgs[0])
			}
			continue
		}
		var expr query.Expression
		switch {
		case i < len(exprs):
			expr = exprs[i]
		case ci.tableName != "":
			expr = &query.QualifiedIdentifier{Table: ci.tableName, Column: ci.name}
		default:
			expr = &query.Identifier{Name: ci.name}
		}
		_, ci.folds = ctx.operandCollation(expr)
	}
}

// selectColFolds lists the folds of the first n result columns, nil when
// none folds.
func selectColFolds(selectCols []selectColInfo, n int) []foldKind {
	var out []foldKind
	for i := 0; i < n && i < len(selectCols); i++ {
		if selectCols[i].folds.on() {
			if out == nil {
				out = make([]foldKind, n)
			}
			out[i] = selectCols[i].folds
		}
	}
	return out
}

// markHiddenOrderByFolds marks the hidden "__orderby_N" columns whose ORDER
// BY expression compares folded: ORDER BY 1 rewritten to LEFT(s, 2) of a
// case-insensitive column sorted byte-wise ('AP' before 'Ap'), while the
// same expression under an alias folded.
func markHiddenOrderByFolds(c *Catalog, cols []selectColInfo, table *TableDef, orderBy []*query.OrderByExpr) {
	if c == nil || table == nil {
		return
	}
	for i := range cols {
		ci := &cols[i]
		if ci.index >= 0 || ci.isWindow || ci.orderByKey == 0 {
			continue
		}
		n := ci.orderByKey - 1
		if n >= len(orderBy) || orderBy[n] == nil {
			continue
		}
		ctx := &EvalContext{Catalog: c, Columns: table.Columns}
		_, ci.folds = ctx.operandCollation(orderBy[n].Expr)
		ci.text = ctx.characterOperand(orderBy[n].Expr)
	}
}

// ExprCollationName is the collation COLLATION(e) reports for an
// expression whose collation the syntax shows (query.ExprCollationEvaluator):
// a column's own (binary for non-text columns), an explicit COLLATE, or the
// connection's for a string literal; ok is false otherwise, and the value
// decides.
// QuietNumber reports whether v, the value of the column e, reads as a
// number without MySQL's warning (query.QuietNumberEvaluator): every
// TEXT/BLOB value (Field_blob::val_real does not check), and an ASCII
// VARCHAR/VARBINARY value whose byte length is the length of its leading
// number plus twice the column's length prefix, which
// Field_varstring::val_real's check (end - ptr + length_bytes) takes for
// the whole value: 'ab' or '5xy' in a VARCHAR(10).
func (ctx *EvalContext) QuietNumber(e query.Expression, v interface{}) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil || col.SQLType == "" {
		return false
	}
	t := strings.ToUpper(col.SQLType)
	if strings.Contains(t, "TEXT") || strings.Contains(t, "BLOB") {
		return true
	}
	if !strings.HasPrefix(t, "VARCHAR") && !strings.HasPrefix(t, "VARBINARY") {
		return false
	}
	s, ok := toString(v)
	if !ok {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	limits := declaredLimitsFor(col.SQLType)
	maxBytes := limits.maxBytes
	if maxBytes == 0 {
		perChar := 4
		switch {
		case strings.HasPrefix(t, "VARBINARY"):
			perChar = 1
		case strings.HasPrefix(col.Collation, "utf8mb3"):
			perChar = 3
		}
		maxBytes = limits.maxChars * perChar
	}
	lengthBytes := 1
	if maxBytes > 255 {
		lengthBytes = 2
	}
	parsed := 0
	rest := strings.TrimLeft(s, " \t")
	if prefix := numericPrefixRe.FindString(rest); prefix != "" {
		parsed = len(s) - len(rest) + len(prefix)
	}
	return len(s) == parsed+2*lengthBytes
}

// LOBColumn reports a TEXT or BLOB column (query.LOBColumnEvaluator).
func (ctx *EvalContext) LOBColumn(e query.Expression) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil {
		return false
	}
	t := strings.ToUpper(col.SQLType)
	return strings.Contains(t, "TEXT") || strings.Contains(t, "BLOB")
}

// ReportedCollationName is the collation COLLATION() reports for e: a
// character set e names (CONVERT(x USING latin1), CAST(x AS CHAR
// CHARACTER SET utf8mb3), _latin1'a', x COLLATE latin1_bin, and
// collation-keeping functions of them) keeps its own collation, which
// ExprCollationName normalizes to utf8mb4's for comparisons.
func (ctx *EvalContext) ReportedCollationName(e query.Expression) (string, bool) {
	if name, ok := namedCharsetCollation(e); ok {
		return name, true
	}
	return ctx.ExprCollationName(e)
}

// namedCharsetCollation is the collation of an expression that names its
// character set or collation by syntax, ok false otherwise.
func namedCharsetCollation(e query.Expression) (string, bool) {
	switch x := e.(type) {
	case *query.AliasExpr:
		return namedCharsetCollation(x.Expr)
	case *query.CastExpr:
		if x.Charset == "" || !query.IsCharCast(x) && x.Charset != "binary" {
			return "", false
		}
		return query.CharsetDefaultCollation(x.Charset), true
	case *query.StringLiteral:
		cs := strings.ToLower(strings.TrimPrefix(x.Introducer, "_"))
		if cs == "" || x.Hex && cs == "binary" {
			return "", false
		}
		return query.CharsetDefaultCollation(cs), true
	case *query.FunctionCall:
		if strings.EqualFold(x.Name, query.CollateFunction) && len(x.Args) == 2 {
			if lit, ok := x.Args[1].(*query.StringLiteral); ok && lit.Value != "binary" {
				name := strings.ToLower(lit.Value)
				if rest, ok := strings.CutPrefix(name, "utf8_"); ok {
					name = "utf8mb3_" + rest
				}
				return name, true
			}
			return "", false
		}
		if n := strings.ToUpper(x.Name); collationKeepingFunctions[n] || literalStringFunctions[n] {
			for _, arg := range collationArgs(x) {
				// A binary argument decides only when the call is a binary
				// string (IsBinaryString, asked first): CONCAT(CAST('a' AS
				// CHAR), _binary 'x') is the connection's collation.
				if name, ok := namedCharsetCollation(arg); ok && name != "binary" {
					return name, true
				}
			}
		}
	}
	return "", false
}

func (ctx *EvalContext) ExprCollationName(e query.Expression) (string, bool) {
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		var col *ColumnDef
		if id, ok := x.(*query.Identifier); ok {
			col = ctx.columnNamed("", id.Name)
		} else {
			q := x.(*query.QualifiedIdentifier)
			col = ctx.columnNamed(q.Table, q.Column)
		}
		if col == nil {
			return "", false
		}
		if col.Type == "" && col.SQLType == "" {
			// A derived result's column of unknown type: the collation it
			// carries (COLLATION(a) FROM (SELECT a FROM t) d is a's), else
			// unknown, not binary.
			if col.Collation != "" && !isResultMarker(col.Collation) {
				return col.Collation, true
			}
			return "", false
		}
		if !columnTakesCollation(col) {
			return "binary", true
		}
		if col.Collation != "" {
			return col.Collation, true
		}
		return ctx.Catalog.DatabaseCollation(), true
	case *query.JSONPathExpr:
		if x.AsText {
			return "utf8mb4_bin", true // j->>'$.k' is JSON_UNQUOTE(JSON_EXTRACT())
		}
	case *query.FunctionCall:
		if name, ok := explicitCollation(x); ok {
			return normalizeCollation(name), true
		}
		if query.ConnectionCharsetFunction(x) {
			return ctx.Catalog.literalCollation(), true // HEX(col), MD5(n)
		}
		if name, ok := fixedResultCollations[strings.ToUpper(x.Name)]; ok {
			return name, true
		}
		if n := strings.ToUpper(x.Name); (n == "ADDTIME" || n == "SUBTIME") && len(x.Args) == 2 {
			// A temporal first argument makes a TIME/DATETIME (binary);
			// a string or number one MySQL's string result, in the
			// connection's collation: 0x41 REGEXP ADDTIME(1, 0) is 3995.
			a := unaliased(x.Args[0])
			if ctx.StaticTemporalType(a) != "" {
				return "binary", true
			}
			switch y := a.(type) {
			case *query.CastExpr:
				if t := strings.ToUpper(y.TypeName); t == "TIME" || t == "DATE" || t == "DATETIME" || t == "TIMESTAMP" {
					return "binary", true
				}
			case *query.FunctionCall:
				if fixedResultCollations[strings.ToUpper(y.Name)] == "binary" {
					return "binary", true // ADDTIME(CURTIME(), 1)
				}
			case *query.BooleanLiteral:
				return ctx.Catalog.literalCollation(), true
			}
			if query.UntypedAddTime(x) {
				return ctx.Catalog.literalCollation(), true
			}
		}
		if literalStringFunctions[strings.ToUpper(x.Name)] && ctx.isLiteralOperand(x) {
			// MAKE_SET(3, 'a', 'b'), ELT(1, 2.5): the connection's
			// collation, as MySQL reports it (it read utf8mb4_bin).
			return ctx.Catalog.literalCollation(), true
		}
		if n := strings.ToUpper(x.Name); collationKeepingFunctions[n] || literalStringFunctions[n] {
			// UPPER(col), LEFT(col, 2): the string argument's collation.
			for _, arg := range collationArgs(x) {
				if name, ok := ctx.ExprCollationName(arg); ok && name != "binary" {
					return name, true
				}
			}
			if ctx.isLiteralOperand(x) {
				return ctx.Catalog.literalCollation(), true // CONCAT(3)
			}
			numbers := len(x.Args) > 0
			for _, arg := range collationArgs(x) {
				numbers = numbers && query.NumberResultExpr(unaliased(arg), ctx)
			}
			if numbers {
				return ctx.Catalog.literalCollation(), true // LOWER(ORD(s)), CONCAT(1 + n)
			}
			allNull := len(x.Args) > 0
			for _, arg := range collationArgs(x) {
				if _, null := arg.(*query.NullLiteral); !null {
					allNull = false
				}
			}
			if allNull || nullStringCall(x, 0) {
				return "binary", true // CONCAT(NULL), LEFT(NULL, 2)
			}
		} else if nullStringCall(x, 0) {
			return "binary", true // REPEAT(NULL, 2)
		}
	case *query.CastExpr:
		if query.IsCharCast(x) {
			if x.Charset != "" {
				return castCharsetCollation(x.Charset), true
			}
			return ctx.Catalog.literalCollation(), true
		}
	case *query.StringLiteral:
		if x.Session != "" {
			// DATABASE(), USER(), VERSION(): MySQL's system constants.
			return "utf8mb3_general_ci", true
		}
		if !x.Hex {
			// COLLATION('x') is @@collation_connection (the handshake's,
			// or SET NAMES ... COLLATE).
			return ctx.Catalog.literalCollation(), true
		}
	case *query.NullLiteral:
		return "binary", true
	}
	return "", false
}

// IsTextColumn reports a CHAR, VARCHAR, TEXT, ENUM or SET column
// (query.TextColumnEvaluator): an IF/CASE/COALESCE/IFNULL branch reading
// one makes the result a string.
func (ctx *EvalContext) IsTextColumn(e query.Expression) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	default:
		return false
	}
	if col == nil || col.SQLType == "" {
		return false
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return false
	}
	switch d.dataType {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set":
		return true
	}
	return false
}

// IsCharacterColumn implements query.CharacterColumnEvaluator: a CHAR,
// VARCHAR, TEXT, ENUM, SET, BINARY, VARBINARY or BLOB column.
func (ctx *EvalContext) IsCharacterColumn(e query.Expression) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	default:
		return false
	}
	if col == nil || col.SQLType == "" {
		return false
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	if !ok {
		return false
	}
	switch d.dataType {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set",
		"binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return true
	}
	return false
}

// IsBinaryStringColumn reports a BLOB, BINARY or VARBINARY column
// (query.BinaryColumnEvaluator): UPPER/LOWER leave its values as they are.
func (ctx *EvalContext) IsBinaryStringColumn(e query.Expression) bool {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil || col.SQLType == "" {
		return false
	}
	d, ok := mysqlDeclaredColumnType(col.SQLType)
	return ok && binaryDataType(d.dataType)
}

// castCharsetCollation is the collation of CAST(x AS CHAR CHARACTER SET
// cs) and CONVERT(x USING cs): cs's default (utf8mb4_0900_ai_ci), as the
// engine names it.
func castCharsetCollation(cs string) string {
	return normalizeCollation(query.CharsetDefaultCollation(cs))
}

// ColumnCoercibility implements query.ColumnCoercibilityEvaluator: a
// numeric or temporal column is MySQL's DERIVATION_NUMERIC (5), a
// character, binary, JSON, ENUM/SET, BIT or spatial one a column (2).
// A derived column of unknown type is left to its value.
func (ctx *EvalContext) ColumnCoercibility(e query.Expression) (int64, bool) {
	var col *ColumnDef
	switch x := e.(type) {
	case *query.Identifier:
		col = ctx.columnNamed("", x.Name)
	case *query.QualifiedIdentifier:
		col = ctx.columnNamed(x.Table, x.Column)
	}
	if col == nil {
		return 0, false
	}
	if col.SQLType != "" {
		d, ok := mysqlDeclaredColumnType(col.SQLType)
		if !ok {
			return 0, false
		}
		switch d.dataType {
		case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "float", "double",
			"date", "datetime", "timestamp", "time", "year":
			return 5, true
		}
		return 2, true
	}
	switch strings.ToUpper(col.Type) {
	case "INTEGER", "INT", "REAL", "NUMERIC", "BOOLEAN", "FLOAT", "DOUBLE", "DECIMAL":
		return 5, true
	case "":
		return 0, false
	}
	return 2, true
}
