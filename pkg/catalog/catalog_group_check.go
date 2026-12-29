package catalog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ONLY_FULL_GROUP_BY (catalog_group_check.go). A session whose sql_mode has
// it (SQLModeFlags.OnlyFullGroupBy, bound by the engine for MySQL protocol
// sessions) refuses a grouped query whose SELECT list, ORDER BY or window
// specifications name a column that is neither grouped nor functionally
// dependent on the grouped columns (1055), and an aggregated query without
// GROUP BY whose SELECT list names a column outside aggregates (1140), as
// MySQL does when it prepares the statement:
// https://dev.mysql.com/doc/refman/8.4/en/group-by-handling.html and
// https://dev.mysql.com/doc/refman/8.4/en/group-by-functional-dependence.html.
//
// The check reads definitions and the statement only (no row, no rewrite of
// the AST), so empty tables, WHERE 1=0, LIMIT 0, the aggregate fast paths
// and COM_STMT_PREPARE's probe fail alike. It runs once, at the outermost
// SELECT of a catalog call (checkOnlyFullGroupBy turns the binding off for
// the statement's nested selects and parallel workers), and walks the
// statement's nested query blocks itself.
//
// Functional dependencies proven (MySQL 8.4.13 and 8.0.46 agree on each):
//   - grouped columns; an expression equal to a GROUP BY expression, or
//     built from grouped columns and constants;
//   - every column of a table whose PRIMARY KEY, or whose UNIQUE key of NOT
//     NULL whole-value columns (no column prefix, no functional part), is
//     determined: a nullable UNIQUE key and a prefix key prove nothing;
//   - col = constant, col IN (constant) and col = col (both ways; NOT
//     (a <> b) counts as a = b) in a top-level AND of WHERE or of an inner
//     join's ON; placeholders are no constants, and OR, <=>, IS NULL and an
//     equality with an expression of columns (g.id = ch.gid + 0) prove
//     nothing;
//   - in a LEFT JOIN's ON (or a lone RIGHT JOIN's), only the equalities
//     giving the null-supplying table's column from a preserved column or
//     a constant; a WHERE (or later inner ON) comparison on the
//     null-supplying table's columns makes the join inner first, as
//     MySQL's outer join simplification does;
//   - WITH ROLLUP: grouped columns and expressions only (no key, constant
//     or equality), as MySQL.
//
// Shapes it does not prove are left to run as before (the statement is not
// refused): derived tables, views, CTEs, JSON_TABLE, LATERAL, join groups,
// NATURAL and FULL joins, RIGHT JOIN beside other joins, USING with RIGHT
// JOIN or a bare star, named windows (expanded before parsing, so the name
// MySQL's message shows is gone), HAVING (MySQL's 1054 there is a name
// resolution rule of its own), IN/EXISTS subqueries without aggregates
// (MySQL drops their GROUP BY first) and correlated subqueries whose
// aggregates read the outer query.

// errGroupByCheckSkip ends the check of a query block it does not prove.
var errGroupByCheckSkip = errors.New("group check skipped")

const groupByModeSuffix = "this is incompatible with sql_mode=only_full_group_by"

func groupByNotDependentError(index int, clause, column string) error {
	return fmt.Errorf("Expression #%d of %s is not in GROUP BY clause and contains nonaggregated column '%s' which is not functionally dependent on columns in GROUP BY clause; %s", //nolint:staticcheck // MySQL's message (1055)
		index, clause, column, groupByModeSuffix)
}

func groupByImplicitError(index int, clause, column string) error {
	return fmt.Errorf("In aggregated query without GROUP BY, expression #%d of %s contains nonaggregated column '%s'; %s", //nolint:staticcheck // MySQL's message (1140)
		index, clause, column, groupByModeSuffix)
}

// checkOnlyFullGroupBy checks stmt and its nested query blocks when the
// statement's session enforces ONLY_FULL_GROUP_BY, and turns the binding off
// for the rest of the statement (its nested selects, rollup levels, parallel
// workers) until the returned function restores it. Callers hold c.mu.
func (c *Catalog) checkOnlyFullGroupBy(stmt *query.SelectStmt) (func(), error) {
	f := boundSQLModeFlags()
	if !f.OnlyFullGroupBy || stmt == nil {
		return func() {}, nil
	}
	if err := c.checkGroupBlock(stmt, 0); err != nil {
		return func() {}, err
	}
	f.OnlyFullGroupBy = false
	return BindSQLModeFlags(f), nil
}

// bindRoutineGroupMode binds ONLY_FULL_GROUP_BY for a stored function's
// or trigger's body by mode, the sql_mode it was created with (MySQL runs
// a routine under its creation mode, whatever the caller's): on when the
// mode has it, off when it does not or when the definition stored no mode
// (created before modes were kept, or without a session: the grouping
// such bodies always had). Only sessions that enforce the check
// (GroupByChecks) are affected. The returned function restores the
// caller's binding.
func bindRoutineGroupMode(mode *string) func() {
	f := boundSQLModeFlags()
	if !f.GroupByChecks {
		return func() {}
	}
	f.OnlyFullGroupBy = mode != nil && sqlModeHas(*mode, "ONLY_FULL_GROUP_BY")
	return BindSQLModeFlags(f)
}

// sqlModeHas reports whether the sql_mode text names the mode.
func sqlModeHas(mode, name string) bool {
	for _, m := range strings.Split(mode, ",") {
		if strings.EqualFold(strings.TrimSpace(m), name) {
			return true
		}
	}
	return false
}

// gcCol is a column of a query block's source.
type gcCol struct {
	src int
	col string // lower case
}

type gcSource struct {
	qual string            // the name the query refers to it by (alias, else table)
	def  *TableDef         // the base table
	cols map[string]string // lower name -> declared name
}

type gcEdge struct {
	from []gcCol
	to   gcCol
}

// gcBlock is one query block under check.
type gcBlock struct {
	c        *Catalog
	stmt     *query.SelectStmt
	srcs     []gcSource
	using    map[string]bool // names merged by inner USING joins
	implicit bool            // aggregated without GROUP BY
	det      map[gcCol]bool  // determined columns
	group    map[string]bool // canonical GROUP BY expressions
	exprGrp  bool            // GROUP BY has an expression that is no column
	aliases  map[string]bool // lower SELECT aliases
}

// checkGroupBlock checks one query block, then the blocks nested in it.
func (c *Catalog) checkGroupBlock(stmt *query.SelectStmt, depth int) error {
	if stmt == nil || depth > 32 {
		return nil
	}
	b, err := c.newGroupBlock(stmt)
	switch {
	case err == errGroupByCheckSkip:
	case err != nil:
		return err
	case b != nil:
		if err := b.check(); err != nil {
			if err == errGroupByCheckSkip {
				err = nil
			}
			if err != nil {
				return err
			}
		}
	}
	for _, n := range groupNestedBlocks(stmt) {
		if err := c.checkGroupBlock(n, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// groupNestedBlocks lists the query blocks nested in stmt that MySQL checks
// as blocks of their own: scalar subqueries, IN/EXISTS subqueries that
// aggregate (MySQL drops the GROUP BY of the others before checking), and
// derived tables.
func groupNestedBlocks(stmt *query.SelectStmt) []*query.SelectStmt {
	var out []*query.SelectStmt
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		switch x := e.(type) {
		case nil:
		case *query.SubqueryExpr:
			if x.Query != nil {
				out = append(out, x.Query)
			}
			return
		case *query.ExistsExpr:
			if x.Subquery != nil && blockAggregates(x.Subquery) {
				out = append(out, x.Subquery)
			}
			return
		case *query.InExpr:
			walk(x.Expr)
			for _, item := range x.List {
				walk(item)
			}
			if x.Subquery != nil && blockAggregates(x.Subquery) {
				out = append(out, x.Subquery)
			}
			return
		}
		for _, child := range groupChildren(e) {
			walk(child)
		}
	}
	for _, exprs := range queryClauseExprs(stmt) {
		for _, e := range exprs {
			walk(e)
		}
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, r := range refs {
		switch {
		case r == nil || r.Lateral:
		case r.Subquery != nil:
			out = append(out, r.Subquery)
		case r.SubqueryStmt != nil:
			// A derived set operation (INSERT ... SELECT and CREATE TABLE
			// ... SELECT of one read it so): each branch is a block.
			out = append(out, setOpBlocks(r.SubqueryStmt)...)
		}
	}
	return out
}

// setOpBlocks is statementBlocks(s) when its set operations' branches
// have one number of columns (none with a star), else nil: MySQL reports
// 1222 for a mismatch first, which running the statement gives.
func setOpBlocks(s query.Statement) []*query.SelectStmt {
	if !setOpWidthsAgree(s, -1, 0) {
		return nil
	}
	return statementBlocks(s, 0)
}

// setOpWidthsAgree reports that every branch of s's set operations has
// width columns (any one width when width < 0) and no star.
func setOpWidthsAgree(s query.Statement, width, depth int) bool {
	if depth > 32 {
		return false
	}
	switch x := s.(type) {
	case *query.SelectStmt:
		if inner := parenthesizedQueryOf(x); inner != nil {
			return setOpWidthsAgree(inner, width, depth+1)
		}
		for _, col := range x.Columns {
			if _, star := col.(*query.StarExpr); star {
				return false
			}
		}
		return width < 0 || len(x.Columns) == width
	case *query.UnionStmt:
		if width < 0 {
			first := firstSetOpBranch(x)
			for i := 0; first != nil && i < 32; i++ {
				inner, ok := parenthesizedQueryOf(first).(*query.SelectStmt)
				if !ok {
					break
				}
				first = inner
			}
			if first != nil {
				width = len(first.Columns)
			}
		}
		return width >= 0 && setOpWidthsAgree(x.Left, width, depth+1) && setOpWidthsAgree(x.Right, width, depth+1)
	case *query.SelectStmtWithCTE:
		return setOpWidthsAgree(x.Select, width, depth+1)
	}
	return false
}

// parenthesizedQueryOf is the query of a parenthesized query block, which
// the parser wraps as SELECT * FROM (query) AS __derived_n, or nil.
func parenthesizedQueryOf(s *query.SelectStmt) query.Statement {
	if s == nil || len(s.Columns) != 1 || s.From == nil || len(s.Joins) > 0 || s.Where != nil ||
		!strings.HasPrefix(s.From.Alias, "__derived_") {
		return nil
	}
	if star, ok := s.Columns[0].(*query.StarExpr); !ok || star.Table != "" {
		return nil
	}
	if s.From.Subquery != nil {
		return s.From.Subquery
	}
	return s.From.SubqueryStmt
}

// statementBlocks lists the query blocks of a set operation or WITH
// query: its branches, and the bodies of its common table expressions.
func statementBlocks(s query.Statement, depth int) []*query.SelectStmt {
	if depth > 32 {
		return nil
	}
	switch x := s.(type) {
	case *query.SelectStmt:
		return []*query.SelectStmt{x}
	case *query.UnionStmt:
		return append(statementBlocks(x.Left, depth+1), statementBlocks(x.Right, depth+1)...)
	case *query.SelectStmtWithCTE:
		var out []*query.SelectStmt
		for _, cte := range x.CTEs {
			if cte != nil {
				out = append(out, statementBlocks(cte.Query, depth+1)...)
			}
		}
		return append(out, statementBlocks(x.Select, depth+1)...)
	}
	return nil
}

// checkCTEGroupBlocks checks the bodies of stmt's common table
// expressions under ONLY_FULL_GROUP_BY before any runs, as MySQL does
// when it resolves the statement (a set operation body's branches ran
// with the check reported under the CTE's name).
func (c *Catalog) checkCTEGroupBlocks(stmt *query.SelectStmtWithCTE) error {
	if !boundSQLModeFlags().OnlyFullGroupBy || stmt == nil {
		return nil
	}
	for _, cte := range stmt.CTEs {
		if cte == nil {
			continue
		}
		for _, b := range setOpBlocks(cte.Query) {
			if err := c.checkGroupBlock(b, 1); err != nil {
				return err
			}
		}
	}
	return nil
}

// blockAggregates reports a block with HAVING or an aggregate in its SELECT
// list: an IN or EXISTS subquery without them is checked by MySQL only
// after its GROUP BY was dropped.
func blockAggregates(q *query.SelectStmt) bool {
	if q.Having != nil {
		return true
	}
	for _, col := range q.Columns {
		if groupHasAggregate(col) {
			return true
		}
	}
	return false
}

// groupHasAggregate reports an aggregate of this block in e (not inside a
// subquery; the arguments and specification of a window function count).
func groupHasAggregate(e query.Expression) bool {
	switch x := e.(type) {
	case nil:
		return false
	case *query.FunctionCall:
		if isAggregateCall(x) {
			return true
		}
	case *query.SubqueryExpr:
		// An aggregate of this block inside it (markNestedOuterAggregates).
		return x.Query != nil && x.Query.OuterAggregates
	case *query.ExistsExpr:
		return x.Subquery != nil && x.Subquery.OuterAggregates
	case *query.InExpr:
		if groupHasAggregate(x.Expr) || (x.Subquery != nil && x.Subquery.OuterAggregates) {
			return true
		}
		for _, item := range x.List {
			if groupHasAggregate(item) {
				return true
			}
		}
		return false
	}
	for _, child := range groupChildren(e) {
		if groupHasAggregate(child) {
			return true
		}
	}
	return false
}

// groupChildren are the expressions directly inside e, nested queries
// excluded.
func groupChildren(e query.Expression) []query.Expression {
	switch x := e.(type) {
	case *query.AliasExpr:
		return []query.Expression{x.Expr}
	case *query.BinaryExpr:
		return []query.Expression{x.Left, x.Right}
	case *query.UnaryExpr:
		return []query.Expression{x.Expr}
	case *query.FunctionCall:
		out := append([]query.Expression{}, x.Args...)
		if x.Filter != nil {
			out = append(out, x.Filter)
		}
		for _, ob := range x.OrderBy {
			if ob != nil {
				out = append(out, ob.Expr)
			}
		}
		return out
	case *query.WindowExpr:
		out := append([]query.Expression{}, x.Args...)
		if x.Filter != nil {
			out = append(out, x.Filter)
		}
		out = append(out, x.PartitionBy...)
		for _, ob := range x.OrderBy {
			if ob != nil {
				out = append(out, ob.Expr)
			}
		}
		return out
	case *query.CastExpr:
		return []query.Expression{x.Expr}
	case *query.CaseExpr:
		out := []query.Expression{x.Expr}
		for _, w := range x.Whens {
			if w != nil {
				out = append(out, w.Condition, w.Result)
			}
		}
		return append(out, x.Else)
	case *query.InExpr:
		return append([]query.Expression{x.Expr}, x.List...)
	case *query.BetweenExpr:
		return []query.Expression{x.Expr, x.Lower, x.Upper}
	case *query.LikeExpr:
		return []query.Expression{x.Expr, x.Pattern, x.Escape}
	case *query.IsNullExpr:
		return []query.Expression{x.Expr}
	case *query.JSONPathExpr:
		return []query.Expression{x.Column}
	case *query.JSONContainsExpr:
		return []query.Expression{x.Column, x.Value}
	case *query.RowExpr:
		return x.Items
	case *query.IntervalExpr:
		return []query.Expression{x.Value}
	}
	return nil
}

// newGroupBlock prepares the check of a block, nil when the block does not
// group. errGroupByCheckSkip: a shape the check does not prove.
func (c *Catalog) newGroupBlock(stmt *query.SelectStmt) (*gcBlock, error) {
	implicit := false
	if len(stmt.GroupBy) == 0 {
		for _, col := range stmt.Columns {
			if groupHasAggregate(col) {
				implicit = true
				break
			}
		}
		if !implicit && (stmt.Having == nil || !groupHasAggregate(stmt.Having)) {
			return nil, nil
		}
		implicit = true
	}
	if stmt.From == nil {
		return nil, nil
	}
	return c.newSourceBlock(stmt, implicit)
}

// newSourceBlock is a gcBlock over stmt's FROM and JOIN sources (base
// tables only: errGroupByCheckSkip otherwise), for the checks that
// resolve its column references.
func (c *Catalog) newSourceBlock(stmt *query.SelectStmt, implicit bool) (*gcBlock, error) {
	b := &gcBlock{c: c, stmt: stmt, implicit: implicit, using: map[string]bool{},
		det: map[gcCol]bool{}, group: map[string]bool{}, aliases: map[string]bool{}}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j == nil || j.Table == nil || j.Natural || j.Type == query.TokenFull {
			return nil, errGroupByCheckSkip
		}
		switch j.Type {
		case query.TokenInner, query.TokenJoin, query.TokenCross, query.TokenLeft:
		case query.TokenRight:
			if len(stmt.Joins) != 1 || len(j.Using) > 0 {
				return nil, errGroupByCheckSkip
			}
		default:
			return nil, errGroupByCheckSkip
		}
		refs = append(refs, j.Table)
	}
	for _, r := range refs {
		if r.Subquery != nil || r.SubqueryStmt != nil || r.JoinGroup != nil || r.JSONTable != nil || r.Lateral {
			return nil, errGroupByCheckSkip
		}
		if _, isCTE := c.lookupCTEResult(r.Name); isCTE {
			return nil, errGroupByCheckSkip
		}
		def, err := c.getTableLocked(r.Name)
		if err != nil || def == nil {
			return nil, errGroupByCheckSkip
		}
		qual := r.Alias
		if qual == "" {
			qual = r.Name
		}
		s := gcSource{qual: qual, def: def, cols: make(map[string]string, len(def.Columns))}
		for _, col := range def.Columns {
			s.cols[toLowerFast(col.Name)] = col.Name
		}
		b.srcs = append(b.srcs, s)
	}
	for _, col := range stmt.Columns {
		if ae, ok := col.(*query.AliasExpr); ok && ae.Alias != "" {
			b.aliases[toLowerFast(ae.Alias)] = true
		}
	}
	return b, nil
}

// resolve finds the source column a column reference of this block names.
func (b *gcBlock) resolve(e query.Expression) (gcCol, bool) {
	var qual, name string
	switch x := e.(type) {
	case *query.Identifier:
		name = x.Name
	case *query.QualifiedIdentifier:
		qual, name = x.Table, x.Column
	case *query.ColumnRef:
		if x.Column == "*" {
			return gcCol{}, false
		}
		qual, name = x.Table, x.Column
	default:
		return gcCol{}, false
	}
	if name == "" || strings.HasPrefix(name, "@") || (qual == "" && strings.Contains(name, ".")) {
		return gcCol{}, false
	}
	lower := toLowerFast(name)
	if qual != "" {
		for i, s := range b.srcs {
			if strings.EqualFold(s.qual, qual) {
				if _, ok := s.cols[lower]; ok {
					return gcCol{i, lower}, true
				}
				return gcCol{}, false
			}
		}
		return gcCol{}, false
	}
	found := -1
	for i, s := range b.srcs {
		if _, ok := s.cols[lower]; ok {
			if found >= 0 {
				if b.using[lower] {
					break
				}
				return gcCol{}, false // ambiguous: reported elsewhere
			}
			found = i
		}
	}
	if found < 0 {
		return gcCol{}, false
	}
	return gcCol{found, lower}, true
}

func (b *gcBlock) columnText(col gcCol) string {
	s := b.srcs[col.src]
	return b.c.currentSchemaName() + "." + s.qual + "." + s.cols[col.col]
}

// canon is e's canonical text: column references by source and column, so
// g.label and label compare equal.
func (b *gcBlock) canon(e query.Expression) string {
	switch x := e.(type) {
	case nil:
		return "<nil>"
	case *query.AliasExpr:
		return b.canon(x.Expr)
	case *query.Identifier, *query.QualifiedIdentifier, *query.ColumnRef:
		if col, ok := b.resolve(e); ok {
			return "#" + strconv.Itoa(col.src) + "." + col.col
		}
		return "?" + toLowerFast(exprToSQL(e))
	case *query.BinaryExpr:
		return "(" + b.canon(x.Left) + " " + strconv.Itoa(int(x.Operator)) + " " + b.canon(x.Right) + ")"
	case *query.UnaryExpr:
		return "u" + strconv.Itoa(int(x.Operator)) + "(" + b.canon(x.Expr) + ")"
	case *query.FunctionCall:
		var sb strings.Builder
		sb.WriteString(toUpperFast(x.Name))
		sb.WriteString("(")
		if x.Distinct {
			sb.WriteString("DISTINCT ")
		}
		for i, a := range x.Args {
			if i > 0 {
				sb.WriteString(",")
			}
			sb.WriteString(b.canon(a))
		}
		sb.WriteString(")")
		if x.Filter != nil || len(x.OrderBy) > 0 {
			sb.WriteString("!" + exprToSQL(x))
		}
		return sb.String()
	case *query.CastExpr:
		return "CAST(" + b.canon(x.Expr) + " AS " + x.TypeName + "," + strconv.Itoa(int(x.DataType)) + "," +
			strconv.Itoa(x.Length) + "," + strconv.Itoa(x.Scale) + "," + strconv.FormatBool(x.Array) + ")"
	case *query.CaseExpr:
		var sb strings.Builder
		sb.WriteString("CASE(" + b.canon(x.Expr))
		for _, w := range x.Whens {
			if w != nil {
				sb.WriteString(";" + b.canon(w.Condition) + "=>" + b.canon(w.Result))
			}
		}
		sb.WriteString(";" + b.canon(x.Else) + ")")
		return sb.String()
	case *query.IsNullExpr:
		return "ISNULL(" + b.canon(x.Expr) + "," + strconv.FormatBool(x.Not) + ")"
	case *query.StringLiteral, *query.NumberLiteral, *query.BooleanLiteral, *query.NullLiteral:
		return "L" + exprToSQL(e)
	}
	return "!" + exprToSQL(e)
}

// isConstant reports an expression with one value for the whole statement:
// literals and deterministic functions of them (no column, placeholder,
// variable, subquery or session value).
func (b *gcBlock) isConstant(e query.Expression) bool {
	switch x := e.(type) {
	case *query.StringLiteral, *query.BooleanLiteral:
		return true
	case *query.NumberLiteral:
		return x.Session == ""
	case *query.UnaryExpr:
		return b.isConstant(x.Expr)
	case *query.BinaryExpr:
		return b.isConstant(x.Left) && b.isConstant(x.Right)
	case *query.CastExpr:
		return b.isConstant(x.Expr)
	case *query.FunctionCall:
		if isAggregateCall(x) || x.Filter != nil || len(x.OrderBy) > 0 || nonDeterministicValue(x) {
			return false
		}
		for _, a := range x.Args {
			if !b.isConstant(a) {
				return false
			}
		}
		return true
	}
	return false
}

// equality returns the operands of an equality condition: a = b, or
// NOT (a <> b), which MySQL reads as a = b.
func equality(cond query.Expression) (query.Expression, query.Expression, bool) {
	if u, ok := cond.(*query.UnaryExpr); ok && u.Operator == query.TokenNot {
		if be, ok := u.Expr.(*query.BinaryExpr); ok && be.Operator == query.TokenNeq {
			return be.Left, be.Right, true
		}
		return nil, nil, false
	}
	if be, ok := cond.(*query.BinaryExpr); ok && be.Operator == query.TokenEq {
		return be.Left, be.Right, true
	}
	return nil, nil, false
}

// conjuncts splits e at top-level ANDs.
func conjuncts(e query.Expression, out []query.Expression) []query.Expression {
	if be, ok := e.(*query.BinaryExpr); ok && be.Operator == query.TokenAnd {
		return conjuncts(be.Right, conjuncts(be.Left, out))
	}
	if e != nil {
		out = append(out, e)
	}
	return out
}

// nullRejected lists the sources a condition is false or unknown for when
// their columns are NULL: comparisons naming a column (not <=>), IN, BETWEEN,
// LIKE and IS NOT NULL.
func (b *gcBlock) nullRejected(e query.Expression) map[int]bool {
	out := map[int]bool{}
	note := func(x query.Expression) {
		if col, ok := b.resolve(x); ok {
			out[col.src] = true
		}
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			note(x.Left)
			note(x.Right)
		}
	case *query.InExpr:
		if !x.Not {
			note(x.Expr)
		}
	case *query.BetweenExpr:
		if !x.Not {
			note(x.Expr)
		}
	case *query.LikeExpr:
		if !x.Not {
			note(x.Expr)
		}
	case *query.IsNullExpr:
		if x.Not {
			note(x.Expr)
		}
	}
	return out
}

// nullRejectedColumns lists the columns a condition is never true for
// when they are NULL (nullRejected's cases, and NOT (c IS NULL)).
func (b *gcBlock) nullRejectedColumns(e query.Expression) []gcCol {
	var out []gcCol
	note := func(x query.Expression) {
		if col, ok := b.resolve(x); ok {
			out = append(out, col)
		}
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		switch x.Operator {
		case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			note(x.Left)
			note(x.Right)
		}
	case *query.InExpr:
		if !x.Not || (x.Subquery == nil && x.Compare == 0) {
			note(x.Expr)
		}
	case *query.BetweenExpr:
		note(x.Expr)
	case *query.LikeExpr:
		note(x.Expr)
	case *query.IsNullExpr:
		if x.Not {
			note(x.Expr)
		}
	case *query.UnaryExpr:
		if n, ok := x.Expr.(*query.IsNullExpr); ok && x.Operator == query.TokenNot && !n.Not {
			note(n.Expr)
		}
	}
	return out
}

// dependencies works out the determined columns: grouped columns, then
// (without ROLLUP) constants, equalities and keys to a fixpoint.
func (b *gcBlock) dependencies() error {
	stmt := b.stmt
	for _, g := range stmt.GroupBy {
		e, err := b.groupExpr(g)
		if err != nil {
			return err
		}
		b.group[b.canon(e)] = true
		if col, ok := b.resolve(e); ok {
			b.det[col] = true
		} else {
			b.exprGrp = true
		}
	}
	if stmt.Rollup {
		return nil
	}
	// The null-supplying source of each outer join, and whether a WHERE or
	// later inner ON condition makes it inner.
	nullSide := map[int]bool{}
	for i, j := range stmt.Joins {
		switch j.Type {
		case query.TokenLeft:
			nullSide[i+1] = true
		case query.TokenRight:
			nullSide[0] = true
		}
	}
	rejecting := conjuncts(stmt.Where, nil)
	for i, j := range stmt.Joins {
		if j.Type == query.TokenLeft || j.Type == query.TokenRight {
			continue
		}
		for _, cond := range conjuncts(j.Condition, nil) {
			for src := range b.nullRejectedAfter(cond, i+1) {
				delete(nullSide, src)
			}
		}
	}
	for _, cond := range rejecting {
		for src := range b.nullRejected(cond) {
			delete(nullSide, src)
		}
	}
	var edges []gcEdge
	var inner []query.Expression
	rejected := map[gcCol]bool{}
	inner = conjuncts(stmt.Where, inner)
	for i, j := range stmt.Joins {
		src := i + 1
		outer := (j.Type == query.TokenLeft && nullSide[src]) || (j.Type == query.TokenRight && nullSide[0])
		if !outer {
			inner = conjuncts(j.Condition, inner)
			for _, u := range j.Using {
				lu := toLowerFast(u)
				b.using[lu] = true
				if l, r, ok := b.usingPair(lu, src); ok {
					edges = append(edges, gcEdge{[]gcCol{l}, r}, gcEdge{[]gcCol{r}, l})
				}
			}
			continue
		}
		nullSrc, preserved := src, func(s int) bool { return s < src }
		if j.Type == query.TokenRight {
			nullSrc, preserved = 0, func(s int) bool { return s == 1 }
		}
		for _, u := range j.Using {
			lu := toLowerFast(u)
			if l, r, ok := b.usingPair(lu, src); ok {
				edges = append(edges, gcEdge{[]gcCol{l}, r})
			}
		}
		for _, cond := range conjuncts(j.Condition, nil) {
			for _, col := range b.nullRejectedColumns(cond) {
				if col.src == nullSrc {
					rejected[col] = true
				}
			}
		}
		// Equalities give the null-supplying table's column from a
		// preserved column or a constant (the column is that value or NULL
		// for the whole group); an expression of columns proves nothing.
		for _, cond := range conjuncts(j.Condition, nil) {
			l, r, ok := equality(cond)
			if !ok {
				continue
			}
			for _, side := range [2][2]query.Expression{{l, r}, {r, l}} {
				col, ok := b.resolve(side[0])
				if !ok || col.src != nullSrc {
					continue
				}
				if b.isConstant(side[1]) {
					b.det[col] = true
					continue
				}
				if from, ok := b.resolve(side[1]); ok && preserved(from.src) {
					edges = append(edges, gcEdge{[]gcCol{from}, col})
				}
			}
		}
	}
	for _, cond := range inner {
		if l, r, ok := equality(cond); ok {
			for _, side := range [2][2]query.Expression{{l, r}, {r, l}} {
				col, ok := b.resolve(side[0])
				if !ok {
					continue
				}
				if b.isConstant(side[1]) {
					b.det[col] = true
				} else if from, ok := b.resolve(side[1]); ok {
					edges = append(edges, gcEdge{[]gcCol{from}, col})
				}
			}
			continue
		}
		if x, ok := cond.(*query.InExpr); ok && !x.Not && x.Subquery == nil && len(x.List) == 1 && x.Compare == 0 {
			if col, ok := b.resolve(x.Expr); ok && b.isConstant(x.List[0]) {
				b.det[col] = true
			}
		}
	}
	// A column an inner condition rejects NULL for is NOT NULL in the
	// result, so a UNIQUE key over it determines its row (MySQL: WHERE
	// c IS NOT NULL, c <> 'x', c = c, c LIKE 'p%'); an outer join's ON
	// does so for its null-supplying table, whose other NULLs are padding.
	for _, cond := range inner {
		for _, col := range b.nullRejectedColumns(cond) {
			rejected[col] = true
		}
	}
	keys := b.keys(rejected)
	for changed := true; changed; {
		changed = false
		for _, e := range edges {
			if b.det[e.to] {
				continue
			}
			all := true
			for _, f := range e.from {
				all = all && b.det[f]
			}
			if all {
				b.det[e.to] = true
				changed = true
			}
		}
		for src, ks := range keys {
			for _, k := range ks {
				all := true
				for _, col := range k {
					all = all && b.det[gcCol{src, col}]
				}
				if !all {
					continue
				}
				for lower := range b.srcs[src].cols {
					if !b.det[gcCol{src, lower}] {
						b.det[gcCol{src, lower}] = true
						changed = true
					}
				}
			}
		}
	}
	return nil
}

// nullRejectedAfter is nullRejected limited to sources before src (an
// inner join's ON reads only the sources joined so far).
func (b *gcBlock) nullRejectedAfter(cond query.Expression, src int) map[int]bool {
	out := b.nullRejected(cond)
	for s := range out {
		if s >= src {
			delete(out, s)
		}
	}
	return out
}

// usingPair is the left and right column a USING name joins at source src.
func (b *gcBlock) usingPair(name string, src int) (gcCol, gcCol, bool) {
	if _, ok := b.srcs[src].cols[name]; !ok {
		return gcCol{}, gcCol{}, false
	}
	for i := 0; i < src; i++ {
		if _, ok := b.srcs[i].cols[name]; ok {
			return gcCol{i, name}, gcCol{src, name}, true
		}
	}
	return gcCol{}, gcCol{}, false
}

// keys lists each source's keys that determine its rows: the primary key,
// and UNIQUE keys whose columns are all NOT NULL and indexed whole (no
// prefix, no functional part).
func (b *gcBlock) keys(rejected map[gcCol]bool) map[int][][]string {
	out := map[int][][]string{}
	for i, s := range b.srcs {
		def := s.def
		notNull := map[string]bool{}
		for _, col := range def.Columns {
			if col.NotNull || col.PrimaryKey || rejected[gcCol{i, toLowerFast(col.Name)}] {
				notNull[toLowerFast(col.Name)] = true
			}
		}
		if len(def.PrimaryKey) > 0 {
			var k []string
			for _, name := range def.PrimaryKey {
				k = append(k, toLowerFast(name))
				notNull[toLowerFast(name)] = true
			}
			out[i] = append(out[i], k)
		}
		for _, col := range def.Columns {
			if col.Unique && !col.Hidden && notNull[toLowerFast(col.Name)] {
				out[i] = append(out[i], []string{toLowerFast(col.Name)})
			}
		}
		for _, idx := range b.c.indexes {
			if idx == nil || !idx.Unique || idx.Hidden || !strings.EqualFold(idx.TableName, def.Name) || len(idx.Columns) == 0 || idx.prefixKeyed() {
				continue
			}
			var k []string
			whole := true
			for p, name := range idx.Columns {
				lower := toLowerFast(name)
				if _, ok := s.cols[lower]; !ok || !notNull[lower] || query.IsFunctionalKeyPart(name) {
					whole = false
					break
				}
				if p < len(idx.ColumnOptions) && strings.HasPrefix(strings.TrimSpace(idx.ColumnOptions[p]), "(") {
					whole = false // a column prefix
					break
				}
				for _, col := range def.Columns {
					if strings.EqualFold(col.Name, name) && col.Hidden {
						whole = false
					}
				}
				k = append(k, lower)
			}
			if whole {
				out[i] = append(out[i], k)
			}
		}
	}
	return out
}

// groupExpr is the expression a GROUP BY item stands for: the n-th SELECT
// item for a position, a FROM column before a SELECT alias for a name.
func (b *gcBlock) groupExpr(g query.Expression) (query.Expression, error) {
	if n, ok := g.(*query.NumberLiteral); ok {
		k, err := strconv.Atoi(n.Raw)
		if err != nil || k < 1 || k > len(b.stmt.Columns) {
			return nil, errGroupByCheckSkip
		}
		for _, col := range b.stmt.Columns[:k] {
			if _, star := col.(*query.StarExpr); star {
				return nil, errGroupByCheckSkip
			}
		}
		e := b.stmt.Columns[k-1]
		if ae, ok := e.(*query.AliasExpr); ok {
			e = ae.Expr
		}
		return e, nil
	}
	if id, ok := g.(*query.Identifier); ok {
		if _, ok := b.resolve(id); ok {
			return id, nil
		}
		for _, col := range b.stmt.Columns {
			if ae, ok := col.(*query.AliasExpr); ok && strings.EqualFold(ae.Alias, id.Name) {
				return ae.Expr, nil
			}
		}
		return nil, errGroupByCheckSkip
	}
	switch g.(type) {
	case *query.QualifiedIdentifier, *query.ColumnRef:
		if _, ok := b.resolve(g); !ok {
			return nil, errGroupByCheckSkip
		}
	}
	return g, nil
}

// groupItem is one SELECT item after star expansion.
type groupItem struct {
	expr query.Expression
}

func (b *gcBlock) selectItems() ([]groupItem, error) {
	var out []groupItem
	for _, col := range b.stmt.Columns {
		star, ok := col.(*query.StarExpr)
		if !ok {
			if cr, isRef := col.(*query.ColumnRef); isRef && cr.Column == "*" {
				star, ok = &query.StarExpr{Table: cr.Table}, true
			}
		}
		if !ok {
			out = append(out, groupItem{col})
			continue
		}
		if len(b.using) > 0 || b.hasUsing() {
			return nil, errGroupByCheckSkip
		}
		matched := false
		for i, s := range b.srcs {
			if star.Table != "" && !strings.EqualFold(star.Table, s.qual) {
				continue
			}
			matched = true
			for _, c := range s.def.Columns {
				if c.Hidden || c.Invisible {
					continue
				}
				out = append(out, groupItem{&query.QualifiedIdentifier{Table: b.srcs[i].qual, Column: c.Name}})
			}
		}
		if !matched {
			return nil, errGroupByCheckSkip
		}
	}
	return out, nil
}

func (b *gcBlock) hasUsing() bool {
	for _, j := range b.stmt.Joins {
		if len(j.Using) > 0 {
			return true
		}
	}
	return false
}

// check reports the first expression that names a column not determined by
// the grouping.
func (b *gcBlock) check() error {
	if err := b.dependencies(); err != nil {
		return err
	}
	items, err := b.selectItems()
	if err != nil {
		return err
	}
	// MySQL reports the SELECT list (window arguments included), then
	// ORDER BY, then the window specifications: SELECT c,
	// ROW_NUMBER() OVER (ORDER BY id) FROM t GROUP BY c ORDER BY id names
	// the ORDER BY.
	if b.implicit {
		for i, it := range items {
			if col, bad := b.violation(it.expr, true); bad {
				return groupByImplicitError(i+1, "SELECT list", b.columnText(col))
			}
		}
		return b.checkWindowSpecs(items)
	}
	for i, it := range items {
		if col, bad := b.violation(it.expr, false); bad {
			return groupByNotDependentError(i+1, "SELECT list", b.columnText(col))
		}
	}
	selectCanon := map[string]bool{}
	for _, it := range items {
		selectCanon[b.canon(it.expr)] = true
	}
	for k, ob := range b.stmt.OrderBy {
		if ob == nil {
			continue
		}
		e := ob.Expr
		if _, pos := e.(*query.NumberLiteral); pos {
			continue
		}
		if id, ok := e.(*query.Identifier); ok && b.aliases[toLowerFast(id.Name)] {
			continue
		}
		if selectCanon[b.canon(e)] {
			continue
		}
		if col, bad := b.violationAliased(e); bad {
			return groupByNotDependentError(k+1, "ORDER BY clause", b.columnText(col))
		}
	}
	return b.checkWindowSpecs(items)
}

// checkWindowSpecs reports the first window PARTITION BY or ORDER BY
// expression naming a column the grouping does not determine.
func (b *gcBlock) checkWindowSpecs(items []groupItem) error {
	for _, it := range items {
		for _, w := range windowsOf(it.expr) {
			var spec []query.Expression
			spec = append(spec, w.PartitionBy...)
			for _, ob := range w.OrderBy {
				if ob != nil {
					spec = append(spec, ob.Expr)
				}
			}
			for k, e := range spec {
				if col, bad := b.violation(e, b.implicit); bad {
					if b.implicit {
						return groupByImplicitError(k+1, "PARTITION BY or ORDER BY clause of window '<unnamed window>'", b.columnText(col))
					}
					return groupByNotDependentError(k+1, "PARTITION BY or ORDER BY clause of window '<unnamed window>'", b.columnText(col))
				}
			}
		}
	}
	return nil
}

// windowsOf lists the window functions of this block in e.
func windowsOf(e query.Expression) []*query.WindowExpr {
	var out []*query.WindowExpr
	var walk func(e query.Expression)
	walk = func(e query.Expression) {
		if w, ok := e.(*query.WindowExpr); ok {
			out = append(out, w)
		}
		for _, child := range groupChildren(e) {
			walk(child)
		}
	}
	walk(e)
	return out
}

// violationAliased is violation for an ORDER BY expression, where a name
// that is a SELECT alias reads the select item.
func (b *gcBlock) violationAliased(e query.Expression) (gcCol, bool) {
	return b.violationWith(e, false, true)
}

func (b *gcBlock) violation(e query.Expression, implicit bool) (gcCol, bool) {
	return b.violationWith(e, implicit, false)
}

// violationWith returns a column e names outside aggregates, ANY_VALUE and
// GROUP BY expressions that the grouping does not determine.
func (b *gcBlock) violationWith(e query.Expression, implicit, aliasNames bool) (gcCol, bool) {
	if e == nil {
		return gcCol{}, false
	}
	if !implicit && b.group[b.canon(e)] {
		return gcCol{}, false
	}
	switch x := e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier, *query.ColumnRef:
		if id, ok := e.(*query.Identifier); ok && aliasNames && b.aliases[toLowerFast(id.Name)] {
			return gcCol{}, false
		}
		col, ok := b.resolve(e)
		if !ok || b.det[col] {
			return gcCol{}, false
		}
		return col, true
	case *query.FunctionCall:
		if isAggregateCall(x) || toUpperFast(x.Name) == "ANY_VALUE" {
			return gcCol{}, false
		}
	case *query.WindowExpr:
		// The arguments are this block's expressions; the specification is
		// checked on its own (check).
		for _, a := range x.Args {
			if col, bad := b.violationWith(a, implicit, aliasNames); bad {
				return col, true
			}
		}
		return gcCol{}, false
	case *query.SubqueryExpr:
		return b.outerViolation(x.Query, implicit)
	case *query.ExistsExpr:
		return b.outerViolation(x.Subquery, implicit)
	case *query.InExpr:
		if col, bad := b.violationWith(x.Expr, implicit, aliasNames); bad {
			return col, true
		}
		for _, item := range x.List {
			if col, bad := b.violationWith(item, implicit, aliasNames); bad {
				return col, true
			}
		}
		if x.Subquery != nil {
			return b.outerViolation(x.Subquery, implicit)
		}
		return gcCol{}, false
	case *query.MatchExpr:
		return gcCol{}, false
	}
	for _, child := range groupChildren(e) {
		if col, bad := b.violationWith(child, implicit, aliasNames); bad {
			return col, true
		}
	}
	return gcCol{}, false
}

// outerViolation returns a column of this block that sub (a subquery in an
// expression of the block) reads outside aggregates and that the grouping
// does not determine. A subquery whose scope is not known from definitions,
// or whose aggregates read this block (an outer aggregate), is not checked;
// neither are outer references when the block groups by expressions.
func (b *gcBlock) outerViolation(sub *query.SelectStmt, implicit bool) (gcCol, bool) {
	if sub == nil || (!implicit && b.exprGrp) {
		return gcCol{}, false
	}
	var found *gcCol
	skip := false
	var visit func(q *query.SelectStmt, names, quals map[string]bool, depth int)
	visit = func(q *query.SelectStmt, names, quals map[string]bool, depth int) {
		if skip || found != nil || depth > 16 {
			skip = skip || depth > 16
			return
		}
		scope, known := b.c.staticScopeColumns(q)
		if !known {
			skip = true
			return
		}
		innerNames := map[string]bool{}
		for k := range names {
			innerNames[k] = true
		}
		for k := range scope {
			innerNames[k] = true
		}
		innerQuals := map[string]bool{}
		for k := range quals {
			innerQuals[k] = true
		}
		refs := []*query.TableRef{q.From}
		for _, j := range q.Joins {
			if j != nil {
				refs = append(refs, j.Table)
			}
		}
		for _, r := range refs {
			if r == nil {
				continue
			}
			innerQuals[toLowerFast(r.Alias)] = true
			if r.Alias == "" {
				innerQuals[toLowerFast(r.Name)] = true
			}
		}
		outerRef := func(e query.Expression) (gcCol, bool) {
			switch x := e.(type) {
			case *query.Identifier:
				if innerNames[toLowerFast(x.Name)] {
					return gcCol{}, false
				}
			case *query.QualifiedIdentifier:
				if innerQuals[toLowerFast(x.Table)] {
					return gcCol{}, false
				}
			case *query.ColumnRef:
				if x.Table == "" || innerQuals[toLowerFast(x.Table)] {
					return gcCol{}, false
				}
			default:
				return gcCol{}, false
			}
			return b.resolve(e)
		}
		var walk func(e query.Expression, inAgg bool)
		walk = func(e query.Expression, inAgg bool) {
			if skip || found != nil || e == nil {
				return
			}
			switch x := e.(type) {
			case *query.Identifier, *query.QualifiedIdentifier, *query.ColumnRef:
				col, ok := outerRef(e)
				if !ok {
					return
				}
				if inAgg {
					skip = true // an aggregate over this block's columns
					return
				}
				if !b.det[col] {
					c := col
					found = &c
				}
				return
			case *query.FunctionCall:
				if isAggregateCall(x) {
					inAgg = true
				}
			case *query.SubqueryExpr:
				visit(x.Query, innerNames, innerQuals, depth+1)
				return
			case *query.ExistsExpr:
				visit(x.Subquery, innerNames, innerQuals, depth+1)
				return
			case *query.InExpr:
				walk(x.Expr, inAgg)
				for _, item := range x.List {
					walk(item, inAgg)
				}
				if x.Subquery != nil {
					visit(x.Subquery, innerNames, innerQuals, depth+1)
				}
				return
			}
			for _, child := range groupChildren(e) {
				walk(child, inAgg)
			}
		}
		for _, exprs := range queryClauseExprs(q) {
			for _, e := range exprs {
				walk(e, false)
			}
		}
	}
	visit(sub, map[string]bool{}, map[string]bool{}, 0)
	if skip || found == nil {
		return gcCol{}, false
	}
	return *found, true
}
