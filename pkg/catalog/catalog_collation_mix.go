package catalog

import (
	"fmt"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL aggregates the collations of a comparison's string operands when
// it resolves the statement (DTCollation::aggregate, item.cc) and refuses
// the statement when they do not aggregate: two columns of one character
// set and different collations (a = b, unicode_ci and general_ci), two
// explicit collations, or a constant the winning side's character set
// cannot hold ('😀' = latin1_col). The error names every operand with its
// derivation: 1267 for two, 1270 for three (BETWEEN, IN of two items),
// 1271 for more. This file checks the operands whose collation and
// derivation the syntax shows (columns, string literals, COLLATE,
// CONVERT/CAST AS CHAR and the functions that keep their argument's),
// in MySQL sessions; others are left alone.

// CollationMixError is MySQL's 1267 (ER_CANT_AGGREGATE_2COLLATIONS),
// 1270 (ER_CANT_AGGREGATE_3COLLATIONS) or 1271
// (ER_CANT_AGGREGATE_NCOLLATIONS).
type CollationMixError struct {
	Code uint16
	Msg  string
}

func (e *CollationMixError) Error() string { return e.Msg }

// Derivations (coercibility), strongest first.
const (
	derivExplicit  = 0
	derivNone      = 1
	derivImplicit  = 2
	derivSysconst  = 3
	derivCoercible = 4
	derivNumeric   = 5
	derivIgnorable = 6
)

var derivationNames = [...]string{"EXPLICIT", "NONE", "IMPLICIT", "SYSCONST", "COERCIBLE", "NUMERIC", "IGNORABLE"}

// collOperand is a string operand's collation as MySQL aggregates it.
type collOperand struct {
	name, charset string
	deriv         int
	ascii         bool    // repertoire ASCII: an ASCII-only constant, or an ascii column
	text          *string // a constant's text, converted to the winning character set
}

func (o collOperand) String() string {
	return fmt.Sprintf("(%s,%s)", o.name, derivationNames[o.deriv])
}

var collationCharsets struct {
	once sync.Once
	m    map[string]string
}

// collationCharsetName is the character set of a collation MySQL knows,
// "" for others.
func collationCharsetName(collation string) string {
	collationCharsets.once.Do(func() {
		collationCharsets.m = make(map[string]string, len(mysqlCollations))
		for _, c := range mysqlCollations {
			collationCharsets.m[c.name] = c.charset
		}
	})
	return collationCharsets.m[strings.ToLower(collation)]
}

func unicodeCharset(cs string) bool {
	switch cs {
	case "utf8mb4", "utf8mb3", "ucs2", "utf16", "utf16le", "utf32":
		return true
	}
	return false
}

func binsortCollation(name string) bool {
	return strings.HasSuffix(name, "_bin")
}

// leftIsSuperset is MySQL's left_is_superset: left's character set holds
// right's values (Unicode over others, utf8mb4 over utf8mb3, any over an
// ASCII repertoire) and left is not the weaker derivation.
func leftIsSuperset(l, r collOperand) bool {
	if unicodeCharset(l.charset) && (l.deriv < r.deriv || l.deriv == r.deriv &&
		(!unicodeCharset(r.charset) || l.charset == "utf8mb4" && r.charset == "utf8mb3")) {
		return true
	}
	return r.ascii && (l.deriv < r.deriv || l.deriv == r.deriv && !l.ascii)
}

// aggregateCollations is DTCollation::aggregate with MySQL's comparison
// flags (superset and coercible conversions; allowNone false refuses a
// result without a collation, which CONCAT accepts).
func aggregateCollations(a, b collOperand, allowNone bool) (collOperand, bool) {
	res := a
	switch {
	case a.charset != b.charset:
		switch {
		case leftIsSuperset(a, b):
		case leftIsSuperset(b, a):
			res = b
		case a.deriv < b.deriv && b.deriv >= derivSysconst:
		case b.deriv < a.deriv && a.deriv >= derivSysconst:
			res = b
		default:
			return collOperand{}, false
		}
	case a.deriv < b.deriv:
	case b.deriv < a.deriv:
		res = b
	case a.name == b.name:
	case a.deriv == derivExplicit:
		return collOperand{}, false
	case binsortCollation(a.name) && binsortCollation(b.name):
		return collOperand{}, false
	case binsortCollation(a.name):
	case binsortCollation(b.name):
		res = b
	default:
		res = collOperand{name: a.charset + "_bin", charset: a.charset, deriv: derivNone}
	}
	if res.deriv == derivNone && !allowNone {
		return collOperand{}, false
	}
	res.text = nil
	res.ascii = a.ascii && b.ascii
	return res, true
}

// aggregateAll aggregates ops; a constant that the result's character
// set cannot hold fails it, as MySQL's conversion of the constant does.
func aggregateAll(ops []collOperand, allowNone bool) (collOperand, bool) {
	res := ops[0]
	for _, o := range ops[1:] {
		r, ok := aggregateCollations(res, o, allowNone)
		if !ok {
			return collOperand{}, false
		}
		res = r
	}
	for _, o := range ops {
		if o.text != nil && o.charset != res.charset && !query.CharsetHolds(res.charset, *o.text) {
			return collOperand{}, false
		}
	}
	return res, true
}

func collationMixError(op string, ops []collOperand) error {
	parts := make([]string, len(ops))
	for i, o := range ops {
		parts[i] = o.String()
	}
	switch len(ops) {
	case 2:
		return &CollationMixError{Code: 1267, Msg: fmt.Sprintf("Illegal mix of collations %s and %s for operation '%s'", parts[0], parts[1], op)}
	case 3:
		return &CollationMixError{Code: 1270, Msg: fmt.Sprintf("Illegal mix of collations %s for operation '%s'", strings.Join(parts, ", "), op)}
	}
	return &CollationMixError{Code: 1271, Msg: fmt.Sprintf("Illegal mix of collations for operation '%s'", op)}
}

// collScope is the tables a query block's column references read, then
// the enclosing blocks'.
type collScope struct {
	tables  map[string]*TableDef
	order   []*TableDef
	aliases map[string]bool // select item aliases (ORDER BY, GROUP BY, HAVING)
	parent  *collScope
}

func (c *Catalog) newCollScope(refs []*query.TableRef, parent *collScope) *collScope {
	s := &collScope{tables: map[string]*TableDef{}, aliases: map[string]bool{}, parent: parent}
	for _, ref := range refs {
		if ref == nil || ref.Name == "" || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			if ref != nil {
				s.order = append(s.order, nil) // a derived source: names may be its columns
			}
			continue
		}
		t, err := c.getTableLocked(ref.Name)
		if err != nil {
			s.order = append(s.order, nil)
			continue
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		s.tables[strings.ToLower(name)] = t
		s.order = append(s.order, t)
	}
	return s
}

// column resolves a column reference; nil when it names no column of a
// base table or is ambiguous.
func (s *collScope) column(e query.Expression, clause bool) *ColumnDef {
	for sc := s; sc != nil; sc = sc.parent {
		switch x := e.(type) {
		case *query.QualifiedIdentifier:
			if t := sc.tables[strings.ToLower(x.Table)]; t != nil {
				if i := t.GetColumnIndex(x.Column); i >= 0 {
					return &t.Columns[i]
				}
				return nil
			}
		case *query.Identifier:
			if sc == s && clause && sc.aliases[strings.ToLower(x.Name)] {
				return nil // a select alias
			}
			var found *ColumnDef
			for _, t := range sc.order {
				if t == nil {
					return nil // perhaps a derived table's column
				}
				if i := t.GetColumnIndex(x.Name); i >= 0 {
					if found != nil {
						return nil
					}
					found = &t.Columns[i]
				}
			}
			if found != nil {
				return found
			}
		default:
			return nil
		}
	}
	return nil
}

// operand is e's collation and derivation when the syntax shows them.
func (c *Catalog) collOperandOf(s *collScope, e query.Expression, clause bool, depth int) (collOperand, bool) {
	if depth > 16 {
		return collOperand{}, false
	}
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		col := s.column(x, clause)
		if col == nil || col.ForeignCharset || !columnTakesCollation(col) || col.Type == "JSON" {
			return collOperand{}, false
		}
		name := col.Collation
		if name == "" {
			name = c.DatabaseCollation()
		}
		cs := collationCharsetName(name)
		if cs == "" {
			return collOperand{}, false
		}
		return collOperand{name: name, charset: cs, deriv: derivImplicit, ascii: cs == "ascii"}, true
	case *query.StringLiteral:
		if x.Hex || x.Session != "" || x.SysVar != "" {
			return collOperand{}, false
		}
		name := c.literalCollation()
		if x.Introducer != "" {
			cs := strings.TrimPrefix(strings.ToLower(x.Introducer), "_")
			if cs == "binary" {
				return collOperand{}, false
			}
			name = query.CharsetDefaultCollation(cs)
		}
		cs := collationCharsetName(name)
		if cs == "" {
			return collOperand{}, false
		}
		text := x.Value
		return collOperand{name: name, charset: cs, deriv: derivCoercible, ascii: isASCIIText(text), text: &text}, true
	case *query.CastExpr:
		if !query.IsCharCast(x) || x.Charset == "binary" {
			return collOperand{}, false
		}
		name := c.literalCollation()
		if x.Charset != "" {
			name = query.CharsetDefaultCollation(x.Charset)
		}
		cs := collationCharsetName(name)
		if cs == "" {
			return collOperand{}, false
		}
		return collOperand{name: name, charset: cs, deriv: derivImplicit, ascii: cs == "ascii"}, true
	case *query.FunctionCall:
		if name, ok := explicitCollation(x); ok {
			name = strings.ToLower(name)
			if rest, ok := strings.CutPrefix(name, "utf8_"); ok {
				name = "utf8mb3_" + rest
			}
			cs := collationCharsetName(name)
			if cs == "" || cs == "binary" {
				return collOperand{}, false
			}
			return collOperand{name: name, charset: cs, deriv: derivExplicit}, true
		}
		switch strings.ToUpper(x.Name) {
		case "LOWER", "UPPER", "LCASE", "UCASE", "LTRIM", "RTRIM", "REVERSE", "MIN", "MAX", "ANY_VALUE":
			if len(x.Args) == 1 {
				return c.collOperandOf(s, x.Args[0], clause, depth+1)
			}
		case "MYSQL_TRIM", "TRIM":
			if len(x.Args) >= 1 {
				o, ok := c.collOperandOf(s, x.Args[0], clause, depth+1)
				o.text = nil // the trimmed text
				return o, ok
			}
		case "CONCAT":
			if len(x.Args) == 0 {
				return collOperand{}, false
			}
			ops := make([]collOperand, len(x.Args))
			text := ""
			constant := true
			for i, a := range x.Args {
				o, ok := c.collOperandOf(s, a, clause, depth+1)
				if !ok {
					return collOperand{}, false
				}
				ops[i] = o
				if o.text == nil {
					constant = false
				} else {
					text += *o.text
				}
			}
			res, ok := aggregateAll(ops, true)
			if !ok {
				return collOperand{}, false // MySQL's own 1267/1270 for CONCAT: not followed
			}
			if constant {
				res.text = &text
				res.ascii = isASCIIText(text)
			}
			return res, true
		}
	}
	return collOperand{}, false
}

func isASCIIText(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

// checkCollationMix refuses, in MySQL sessions, a SELECT whose comparisons
// (=, <>, <, <=, >, >=, <=>, LIKE, IN lists, BETWEEN, STRCMP) mix
// collations MySQL cannot aggregate, as MySQL does when it resolves the
// statement (no row read). Subqueries are checked with their own tables.
func (c *Catalog) checkCollationMix(stmt *query.SelectStmt) error {
	if stmt == nil || !updateSetSequential() {
		return nil
	}
	return c.checkCollationMixIn(stmt, nil)
}

// CheckDataChangeCollationMix is checkCollationMix for UPDATE and DELETE
// of a MySQL session (their WHERE, SET values and joins).
func (c *Catalog) CheckDataChangeCollationMix(stmt query.Statement) error {
	var refs []*query.TableRef
	var exprs []query.Expression
	joins := func(js []*query.JoinClause) {
		for _, j := range js {
			if j != nil {
				refs = append(refs, j.Table)
				exprs = append(exprs, j.Condition)
			}
		}
	}
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		refs = append(refs, &query.TableRef{Name: s.Table, Alias: s.Alias})
		if s.From != nil {
			refs = append(refs, s.From)
		}
		joins(s.Joins)
		exprs = append(exprs, s.Where)
		for _, set := range s.Set {
			if set != nil {
				exprs = append(exprs, set.Value)
			}
		}
	case *query.DeleteStmt:
		if s.Truncate {
			return nil
		}
		refs = append(refs, &query.TableRef{Name: s.Table, Alias: s.Alias})
		refs = append(refs, s.Using...)
		joins(s.Joins)
		exprs = append(exprs, s.Where)
	default:
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	sc := c.newCollScope(refs, nil)
	for _, e := range exprs {
		if err := c.collationMixWalk(sc, e, false, 0); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) checkCollationMixIn(stmt *query.SelectStmt, parent *collScope) error {
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	sc := c.newCollScope(refs, parent)
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok && a.Alias != "" {
			sc.aliases[strings.ToLower(a.Alias)] = true
		}
	}
	for _, col := range stmt.Columns {
		if err := c.collationMixWalk(sc, col, false, 0); err != nil {
			return err
		}
	}
	for _, j := range stmt.Joins {
		if j != nil {
			if err := c.collationMixWalk(sc, j.Condition, false, 0); err != nil {
				return err
			}
		}
	}
	if err := c.collationMixWalk(sc, stmt.Where, false, 0); err != nil {
		return err
	}
	for _, g := range stmt.GroupBy {
		if err := c.collationMixWalk(sc, g, true, 0); err != nil {
			return err
		}
	}
	if err := c.collationMixWalk(sc, stmt.Having, true, 0); err != nil {
		return err
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if err := c.collationMixWalk(sc, ob.Expr, true, 0); err != nil {
				return err
			}
		}
	}
	return nil
}

// compareOperands checks one comparison's string operands; non-string or
// unknown operands leave it alone.
func (c *Catalog) compareOperands(sc *collScope, op string, clause bool, exprs ...query.Expression) error {
	ops := make([]collOperand, len(exprs))
	for i, e := range exprs {
		o, ok := c.collOperandOf(sc, e, clause, 0)
		if !ok {
			return nil
		}
		ops[i] = o
	}
	if _, ok := aggregateAll(ops, false); !ok {
		return collationMixError(op, ops)
	}
	return nil
}

var comparisonOpNames = map[query.TokenType]string{
	query.TokenEq: "=", query.TokenNeq: "<>", query.TokenLt: "<", query.TokenLte: "<=",
	query.TokenGt: ">", query.TokenGte: ">=", query.TokenNullSafeEq: "<=>",
}

func (c *Catalog) collationMixWalk(sc *collScope, e query.Expression, clause bool, depth int) error {
	if e == nil || depth > 64 {
		return nil
	}
	walk := func(x query.Expression) error { return c.collationMixWalk(sc, x, clause, depth+1) }
	switch x := e.(type) {
	case *query.AliasExpr:
		return walk(x.Expr)
	case *query.UnaryExpr:
		return walk(x.Expr)
	case *query.BinaryExpr:
		if op, ok := comparisonOpNames[x.Operator]; ok {
			if err := c.compareOperands(sc, op, clause, x.Left, x.Right); err != nil {
				return err
			}
		}
		if err := walk(x.Left); err != nil {
			return err
		}
		return walk(x.Right)
	case *query.LikeExpr:
		if err := c.compareOperands(sc, "like", clause, x.Expr, x.Pattern); err != nil {
			return err
		}
		if err := walk(x.Expr); err != nil {
			return err
		}
		return walk(x.Pattern)
	case *query.BetweenExpr:
		if err := c.compareOperands(sc, "between", clause, x.Expr, x.Lower, x.Upper); err != nil {
			return err
		}
		for _, p := range []query.Expression{x.Expr, x.Lower, x.Upper} {
			if err := walk(p); err != nil {
				return err
			}
		}
	case *query.InExpr:
		if x.Subquery != nil {
			if err := walk(x.Expr); err != nil {
				return err
			}
			return c.checkCollationMixIn(x.Subquery, sc)
		}
		if x.Compare == 0 && len(x.List) > 0 {
			if _, row := x.Expr.(*query.RowExpr); !row {
				var err error
				if len(x.List) == 1 {
					// MySQL's parser makes a one-value IN an equality.
					op := "="
					if x.Not {
						op = "<>"
					}
					err = c.compareOperands(sc, op, clause, x.Expr, x.List[0])
				} else {
					err = c.compareOperands(sc, " IN ", clause, append([]query.Expression{x.Expr}, x.List...)...)
				}
				if err != nil {
					return err
				}
			}
		}
		if err := walk(x.Expr); err != nil {
			return err
		}
		for _, item := range x.List {
			if err := walk(item); err != nil {
				return err
			}
		}
	case *query.FunctionCall:
		if strings.EqualFold(x.Name, "STRCMP") && len(x.Args) == 2 {
			if err := c.compareOperands(sc, "strcmp", clause, x.Args[0], x.Args[1]); err != nil {
				return err
			}
		}
		if op, args := stringResultArguments(x); args != nil {
			if err := c.stringResultOperands(sc, op, clause, args); err != nil {
				return err
			}
		}
		for _, a := range x.Args {
			if err := walk(a); err != nil {
				return err
			}
		}
	case *query.CaseExpr:
		results := []query.Expression{}
		for _, w := range x.Whens {
			if w != nil {
				results = append(results, w.Result)
			}
		}
		if x.Else != nil {
			results = append(results, x.Else)
		}
		if len(results) > 1 {
			if err := c.stringResultOperands(sc, "case", clause, results); err != nil {
				return err
			}
		}
		parts := []query.Expression{x.Expr, x.Else}
		for _, w := range x.Whens {
			if w != nil {
				parts = append(parts, w.Condition, w.Result)
			}
		}
		for _, p := range parts {
			if err := walk(p); err != nil {
				return err
			}
		}
	case *query.IsNullExpr:
		return walk(x.Expr)
	case *query.SubqueryExpr:
		if x.Query != nil {
			return c.checkCollationMixIn(x.Query, sc)
		}
	case *query.ExistsExpr:
		if x.Subquery != nil {
			return c.checkCollationMixIn(x.Subquery, sc)
		}
	}
	return nil
}

// stringResultArguments are the arguments whose collations a string
// function aggregates for its result, with MySQL's operation name; nil
// for other calls.
func stringResultArguments(x *query.FunctionCall) (string, []query.Expression) {
	name := strings.ToUpper(x.Name)
	a := x.Args
	switch name {
	case "CONCAT", "CONCAT_WS", "COALESCE", "IFNULL", "NULLIF":
		if len(a) > 1 {
			return strings.ToLower(name), a
		}
	case "GREATEST", "LEAST":
		if len(a) > 1 {
			for _, e := range a {
				if _, num := e.(*query.NumberLiteral); num {
					return "", nil // numbers make it a numeric comparison
				}
			}
			return strings.ToLower(name), a
		}
	case "ELT", "MAKE_SET":
		if len(a) > 2 {
			return strings.ToLower(name), a[1:]
		}
	case "IF", "IIF":
		if len(a) == 3 {
			return "if", a[1:]
		}
	case "EXPORT_SET":
		if len(a) >= 3 {
			return "export_set", a[1:min(len(a), 4)]
		}
	}
	return "", nil
}

// stringResultOperands checks the collations a string function's result
// aggregates (MySQL's agg_arg_charsets_for_string_result): a constant
// its winning character set cannot hold is 1267/1270 (CONCAT(CONVERT('a'
// USING latin1), '💡')). Number literals and NULL take part as MySQL's
// NUMERIC latin1 and IGNORABLE binary operands; other operands the
// catalog cannot type leave the call alone.
func (c *Catalog) stringResultOperands(sc *collScope, op string, clause bool, exprs []query.Expression) error {
	ops := make([]collOperand, len(exprs))
	str := false
	for i, e := range exprs {
		switch e.(type) {
		case *query.NumberLiteral:
			ops[i] = collOperand{name: "latin1_swedish_ci", charset: "latin1", deriv: derivNumeric, ascii: true}
			continue
		case *query.NullLiteral:
			ops[i] = collOperand{name: "binary", charset: "binary", deriv: derivIgnorable, ascii: true}
			continue
		}
		o, ok := c.collOperandOf(sc, e, clause, 0)
		if !ok {
			return nil
		}
		ops[i] = o
		str = true
	}
	if !str {
		return nil
	}
	if _, ok := aggregateAll(ops, true); !ok {
		return collationMixError(op, ops)
	}
	return nil
}
