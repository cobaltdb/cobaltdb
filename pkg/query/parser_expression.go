package query

import (
	"fmt"
	"strconv"
	"strings"
)

// parseOrderByList parses ORDER BY expressions
func (p *Parser) parseOrderByList() ([]*OrderByExpr, error) {
	var exprs []*OrderByExpr

	for {
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}

		orderExpr := &OrderByExpr{Expr: expr}

		if p.match(TokenDesc) {
			orderExpr.Desc = true
		} else {
			p.match(TokenAsc) // ASC is default
		}

		// Optional NULLS FIRST / NULLS LAST (NULLS/FIRST/LAST are non-keyword
		// identifiers in this lexer).
		if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "NULLS") {
			p.advance() // consume NULLS
			switch {
			case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "FIRST"):
				p.advance()
				orderExpr.NullsFirst = true
				orderExpr.NullsSpecified = true
			case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "LAST"):
				p.advance()
				orderExpr.NullsFirst = false
				orderExpr.NullsSpecified = true
			default:
				return nil, fmt.Errorf("expected FIRST or LAST after NULLS, got %s", p.current().Literal)
			}
		}

		exprs = append(exprs, orderExpr)
		if len(exprs) > maxParserListItems {
			return nil, fmt.Errorf("ORDER BY expression count exceeds maximum (%d)", maxParserListItems)
		}

		if !p.match(TokenComma) {
			break
		}
	}

	return exprs, nil
}

// parseExpressionList parses a comma-separated list of expressions
func (p *Parser) parseExpressionList() ([]Expression, error) {
	return p.parseExpressionListWithOffset(0)
}

// parseExpressionListWithOffset parses a comma-separated list of expressions.
// The offset parameter is retained for call-site compatibility; placeholder
// ordinals are assigned at creation (parsePrimary) in appearance order, so no
// post-hoc reindexing is needed.
func (p *Parser) parseExpressionListWithOffset(placeholderOffset int) ([]Expression, error) {
	var exprs []Expression

	for {
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}

		exprs = append(exprs, expr)
		if len(exprs) > maxParserListItems {
			return nil, fmt.Errorf("expression list count exceeds maximum (%d)", maxParserListItems)
		}

		if !p.match(TokenComma) {
			break
		}
	}

	return exprs, nil
}

// parseExpression parses an expression
func (p *Parser) parseExpression() (Expression, error) {
	return p.parseOr()
}

// parseExpressionWithOffset parses an expression with placeholder offset.
//
//nolint:unused // retained for parser compatibility tests and future placeholder rewrites.
func (p *Parser) parseExpressionWithOffset(offset int) (Expression, error) {
	expr, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	// Apply offset to all placeholders in the expression
	applyPlaceholderOffset(expr, offset)
	return expr, nil
}

// parseBinaryOpLevel is a generic helper for binary operator precedence levels.
// It parses a left-hand side, then consumes operators matching any of `ops`,
// building left-associative BinaryExpr nodes until no more operators match.
func (p *Parser) parseBinaryOpLevel(next func() (Expression, error), ops ...TokenType) (Expression, error) {
	left, err := next()
	if err != nil {
		return nil, err
	}
	for p.current().Type.isOneOf(ops...) {
		op := p.current().Type
		p.advance()
		right, err := next()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Left: left, Operator: op, Right: right}
	}
	return left, nil
}

// parseOr parses OR expressions
func (p *Parser) parseOr() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseXor, TokenOr)
}

// parseXor parses MySQL's logical XOR, which binds tighter than OR and
// looser than AND; it becomes the function XOR(a, b).
func (p *Parser) parseXor() (Expression, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for isKeywordIdentifier(p.current(), "XOR") {
		p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &FunctionCall{Name: "XOR", Args: []Expression{left, right}}
	}
	return left, nil
}

// parseAnd parses AND expressions
func (p *Parser) parseAnd() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseNot, TokenAnd)
}

// parseNot parses NOT expressions
func (p *Parser) parseNot() (Expression, error) {
	if p.current().Type == TokenNot && !p.highNotPrecedence {
		// Check for NOT EXISTS - handle directly as ExistsExpr{Not: true}
		if p.peek().Type == TokenExists {
			p.advance() // consume NOT
			return p.parseExistsExpr(true)
		}
		p.advance() // consume NOT
		if err := p.enterDepth(); err != nil {
			return nil, err
		}
		defer p.leaveDepth()
		expr, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	}

	return p.parseComparison()
}

// parseComparison parses comparison expressions left-associatively, so a
// chained predicate like `a = b = c` parses as `(a = b) = c` (standard SQL)
// rather than dropping the trailing `= c` — which, under the permissive parser,
// silently changed the meaning of the WHERE clause. Each recognized operator
// folds the prior result into the new left operand; the loop ends when the next
// token is not a comparison/postfix operator.
func (p *Parser) parseComparison() (Expression, error) {
	left, err := p.parsePredicate()
	if err != nil {
		return nil, err
	}

	for {
		switch p.current().Type {
		case TokenEq, TokenNeq, TokenLt, TokenGt, TokenLte, TokenGte, TokenNullSafeEq:
			op := p.current().Type
			p.advance()
			if op != TokenNullSafeEq && isQuantifier(p.current()) && p.peek().Type == TokenLParen {
				if left, err = p.parseQuantifiedComparison(left, op); err != nil {
					return nil, err
				}
				continue
			}
			// The right operand is a predicate: IN, BETWEEN, LIKE and
			// REGEXP bind tighter than comparisons, as in MySQL, so
			// a = b IN (0) is a = (b IN (0)).
			right, rerr := p.parsePredicate()
			if rerr != nil {
				return nil, rerr
			}
			if left, err = comparisonExpr(left, op, right); err != nil {
				return nil, err
			}
			continue
		case TokenIs:
			if left, err = p.parseIsTail(left); err != nil {
				return nil, err
			}
			continue
		}
		next, matched, err := p.parsePredicateTail(left)
		if err != nil {
			return nil, err
		}
		if !matched {
			return left, nil
		}
		left = next
	}
}

// parsePredicate parses a bit expression followed by [NOT] IN, BETWEEN,
// LIKE, REGEXP, GLOB or MEMBER OF (MySQL's predicate level, below the
// comparison operators).
func (p *Parser) parsePredicate() (Expression, error) {
	left, err := p.parseBitOr()
	if err != nil {
		return nil, err
	}
	for {
		next, matched, err := p.parsePredicateTail(left)
		if err != nil {
			return nil, err
		}
		if !matched {
			return left, nil
		}
		left = next
	}
}

// parsePredicateTail applies one predicate operator to left; matched is
// false when the current token starts none.
func (p *Parser) parsePredicateTail(left Expression) (Expression, bool, error) {
	var next Expression
	var err error
	switch p.current().Type {
	case TokenLike:
		next, err = p.parseLikeExpr(left, false)
	case TokenNot:
		switch {
		case p.peek().Type == TokenIn:
			p.advance()
			next, err = p.parseInExpr(left, true)
		case p.peek().Type == TokenLike:
			p.advance()
			next, err = p.parseLikeExpr(left, true)
		case p.peek().Type == TokenRegexp:
			p.advance()
			next, err = p.parseRegexpExpr(left, true)
		case isKeywordIdentifier(p.peek(), "GLOB"):
			p.advance()
			next, err = p.parseGlobExpr(left, true)
		case p.peek().Type == TokenBetween:
			p.advance()
			next, err = p.parseBetweenExpr(left, true)
		default:
			return left, false, nil
		}
	case TokenIn:
		if p.stopAtMatchAgainstMode && (p.peek().Type == TokenBoolean || p.peek().Type == TokenNatural) {
			return left, false, nil
		}
		next, err = p.parseInExpr(left, false)
	case TokenRegexp:
		next, err = p.parseRegexpExpr(left, false)
	case TokenBetween:
		next, err = p.parseBetweenExpr(left, false)
	default:
		switch {
		case isKeywordIdentifier(p.current(), "SOUNDS") && p.peek().Type == TokenLike:
			// a SOUNDS LIKE b is SOUNDEX(a) = SOUNDEX(b), as in MySQL.
			p.advance()
			p.advance()
			right, rerr := p.parseBitOr()
			if rerr != nil {
				return nil, false, rerr
			}
			next = &BinaryExpr{
				Left:     &FunctionCall{Name: "SOUNDEX", Args: []Expression{left}},
				Operator: TokenEq,
				Right:    &FunctionCall{Name: "SOUNDEX", Args: []Expression{right}},
			}
		case isKeywordIdentifier(p.current(), "GLOB"):
			next, err = p.parseGlobExpr(left, false)
		case isKeywordIdentifier(p.current(), "MEMBER") && p.peek().Type == TokenOf:
			// MySQL: value MEMBER OF (json_array).
			p.advance()
			p.advance()
			if _, err := p.expect(TokenLParen); err != nil {
				return nil, false, err
			}
			array, err := p.parseExpression()
			if err != nil {
				return nil, false, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, false, err
			}
			next = &FunctionCall{Name: "MEMBER_OF", Args: []Expression{left, array}}
		default:
			return left, false, nil
		}
	}
	if err != nil {
		return nil, false, err
	}
	return next, true, nil
}

// parseIsTail parses the tail of an `IS [NOT] {NULL | TRUE | FALSE | UNKNOWN |
// DISTINCT FROM expr}` predicate, with `left` as the already-parsed operand.
func (p *Parser) parseIsTail(left Expression) (Expression, error) {
	p.advance() // consume IS
	not := p.match(TokenNot)
	if p.current().Type == TokenDistinct {
		p.advance()
		if p.current().Type != TokenFrom {
			return nil, fmt.Errorf("expected FROM after IS DISTINCT")
		}
		p.advance()
		right, err := p.parseBitOr()
		if err != nil {
			return nil, err
		}
		expr := &BinaryExpr{Left: left, Operator: TokenNullSafeEq, Right: right}
		if not {
			return expr, nil
		}
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	}
	if p.current().Type == TokenTrue || p.current().Type == TokenFalse || p.current().Type == TokenUnknown {
		test := p.current().Type
		p.advance()
		var name string
		switch test {
		case TokenTrue:
			name = "IS_TRUE"
		case TokenFalse:
			name = "IS_FALSE"
		case TokenUnknown:
			name = "IS_UNKNOWN"
		}
		expr := &FunctionCall{Name: name, Args: []Expression{left}}
		if not {
			return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
		}
		return expr, nil
	}
	if !p.match(TokenNull) {
		return nil, fmt.Errorf("expected NULL after IS")
	}
	return &IsNullExpr{Expr: left, Not: not}, nil
}

func (p *Parser) parseInExpr(left Expression, not bool) (Expression, error) {
	p.advance() // consume IN
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	var subquery *SelectStmt
	var list []Expression
	if t := p.current().Type; t == TokenSelect || t == TokenWith {
		var err error
		subquery, err = p.parseSubquerySelect()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	} else {
		var err error
		list, err = p.parseExpressionList()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		if len(list) == 1 {
			// IN ((SELECT ...)) is an IN subquery in MySQL, not a list of
			// one scalar subquery.
			if sq, ok := list[0].(*SubqueryExpr); ok && sq.Query != nil {
				subquery, list = sq.Query, nil
			}
		}
	}
	if subquery != nil && queryExprHasLimit(subquery) {
		return nil, notSupportedYet("LIMIT & IN/ALL/ANY/SOME subquery")
	}
	if row, ok := left.(*RowExpr); ok {
		return rowInList(row, list, subquery, not)
	}
	return &InExpr{Expr: left, List: list, Not: not, Subquery: subquery}, nil
}

// queryExprHasLimit reports whether a subquery's own query expression has
// a LIMIT, which MySQL refuses in IN/ALL/ANY/SOME subqueries (1235): its
// SELECT, or the branches of the set operation, WITH query or
// parenthesized query the parser wrapped as SELECT * FROM (...) AS
// __derived_n; not a derived table the query reads.
func queryExprHasLimit(st Statement) bool {
	switch s := st.(type) {
	case *SelectStmt:
		if s == nil {
			return false
		}
		if s.Limit != nil {
			return true
		}
		if s.From != nil && strings.HasPrefix(s.From.Alias, "__derived_") && len(s.Joins) == 0 &&
			len(s.Columns) == 1 && isStar(s.Columns[0]) && s.Where == nil && len(s.GroupBy) == 0 {
			if s.From.Subquery != nil {
				return queryExprHasLimit(s.From.Subquery)
			}
			return queryExprHasLimit(s.From.SubqueryStmt)
		}
	case *UnionStmt:
		return s != nil && (s.Limit != nil || queryExprHasLimit(s.Left) || queryExprHasLimit(s.Right))
	case *SelectStmtWithCTE:
		return s != nil && queryExprHasLimit(s.Select)
	}
	return false
}

// comparisonExpr builds left op right; a comparison of two rows becomes
// scalar comparisons (rowComparison).
func isQuantifier(tok Token) bool {
	return tok.Type == TokenAll || isKeywordIdentifier(tok, "ANY") || isKeywordIdentifier(tok, "SOME")
}

// parseQuantifiedComparison parses ANY|SOME|ALL (SELECT ...) after the
// comparison operator op. = ANY is IN and <> ALL is NOT IN.
func (p *Parser) parseQuantifiedComparison(left Expression, op TokenType) (Expression, error) {
	all := p.current().Type == TokenAll
	p.advance() // ANY, SOME or ALL
	p.advance() // (
	isValues := p.current().Type == TokenValues && p.peek().Type == TokenRow
	isTable := p.current().Type == TokenTable
	if p.current().Type != TokenSelect && p.current().Type != TokenWith && !isValues && !isTable {
		return nil, fmt.Errorf("expected SELECT after %s (", map[bool]string{true: "ALL", false: "ANY"}[all])
	}
	if _, ok := left.(*RowExpr); ok {
		return nil, fmt.Errorf("row values are not supported with ANY/ALL")
	}
	var subquery *SelectStmt
	var err error
	switch {
	case isValues: // x < ALL (VALUES ROW(2), ROW(3))
		subquery, err = p.parseValuesStatement()
	case isTable: // x = ANY (TABLE t)
		subquery, err = p.parseTableStatement()
	default:
		subquery, err = p.parseSubquerySelect()
	}
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	if queryExprHasLimit(subquery) {
		return nil, notSupportedYet("LIMIT & IN/ALL/ANY/SOME subquery")
	}
	switch {
	case op == TokenEq && !all:
		return &InExpr{Expr: left, Subquery: subquery}, nil
	case op == TokenNeq && all:
		return &InExpr{Expr: left, Subquery: subquery, Not: true}, nil
	}
	return &InExpr{Expr: left, Subquery: subquery, Compare: op, All: all}, nil
}

func comparisonExpr(left Expression, op TokenType, right Expression) (Expression, error) {
	lrow, lok := left.(*RowExpr)
	rrow, rok := right.(*RowExpr)
	if !lok && !rok {
		return &BinaryExpr{Left: left, Operator: op, Right: right}, nil
	}
	// (a, b) op (SELECT x, y): the subquery's one row is the other row.
	// It stays an InExpr of the row with Compare set, a shape quantified
	// comparisons never take (they refuse rows; = ANY is IN, Compare 0).
	if sq, ok := right.(*SubqueryExpr); ok && lok && op != TokenNullSafeEq {
		return &InExpr{Expr: lrow, Subquery: sq.Query, Compare: op}, nil
	}
	if sq, ok := left.(*SubqueryExpr); ok && rok && op != TokenNullSafeEq {
		return &InExpr{Expr: rrow, Subquery: sq.Query, Compare: mirroredComparison(op)}, nil
	}
	if !lok || !rok {
		return nil, operandColumnsError(left)
	}
	return rowComparison(lrow.Items, op, rrow.Items)
}

// operandColumnsError is MySQL's 1241 for a row compared with a value of
// another width: the width the left operand e has.
func operandColumnsError(e Expression) error {
	n := 1
	if row, ok := e.(*RowExpr); ok {
		n = len(row.Items)
	}
	return fmt.Errorf("Operand should contain %d column(s)", n) //nolint:staticcheck // MySQL's message (1241)
}

// mirroredComparison is op with its operands swapped (a < b is b > a).
func mirroredComparison(op TokenType) TokenType {
	switch op {
	case TokenLt:
		return TokenGt
	case TokenLte:
		return TokenGte
	case TokenGt:
		return TokenLt
	case TokenGte:
		return TokenLte
	}
	return op
}

// RowComparison is rowComparison for callers outside the parser: l op r
// over rows of equal size as scalar comparisons.
func RowComparison(l []Expression, op TokenType, r []Expression) (Expression, error) {
	return rowComparison(l, op, r)
}

// rowComparison rewrites a row comparison into scalar comparisons with the
// standard semantics: = and <=> compare every pair, <> is true when any
// pair differs, and <, <=, >, >= are decided by the first pair that is not
// equal (lexicographic order). NULL pairs make the result NULL as usual.
// Operands that appear twice are cloned.
func rowComparison(l []Expression, op TokenType, r []Expression) (Expression, error) {
	if len(l) != len(r) {
		return nil, fmt.Errorf("Operand should contain %d column(s)", len(l)) //nolint:staticcheck // MySQL's message (1241)
	}
	// Items that are rows compare as rows themselves; a row next to a
	// scalar is 1241.
	for i := range l {
		lr, lok := l[i].(*RowExpr)
		rr, rok := r[i].(*RowExpr)
		if lok != rok {
			return nil, operandColumnsError(l[i])
		}
		if lok {
			if _, err := rowComparison(lr.Items, op, rr.Items); err != nil {
				return nil, err
			}
		}
	}
	pair := func(i int, op TokenType) Expression {
		lr, lok := l[i].(*RowExpr)
		rr, rok := r[i].(*RowExpr)
		if lok && rok {
			e, _ := rowComparison(lr.Items, op, rr.Items) // checked above
			return e
		}
		return &BinaryExpr{Left: CloneExpression(l[i]), Operator: op, Right: CloneExpression(r[i])}
	}
	combine := func(join TokenType, op TokenType) Expression {
		expr := pair(0, op)
		for i := 1; i < len(l); i++ {
			expr = &BinaryExpr{Left: expr, Operator: join, Right: pair(i, op)}
		}
		return expr
	}
	switch op {
	case TokenEq, TokenNullSafeEq:
		return combine(TokenAnd, op), nil
	case TokenNeq:
		return combine(TokenOr, op), nil
	case TokenLt, TokenLte, TokenGt, TokenGte:
		strict := op
		switch op {
		case TokenLte:
			strict = TokenLt
		case TokenGte:
			strict = TokenGt
		}
		// From the last pair back: l_i strict r_i OR (l_i = r_i AND rest).
		expr := pair(len(l)-1, op)
		for i := len(l) - 2; i >= 0; i-- {
			expr = &BinaryExpr{
				Left:     pair(i, strict),
				Operator: TokenOr,
				Right:    &BinaryExpr{Left: pair(i, TokenEq), Operator: TokenAnd, Right: expr},
			}
		}
		return expr, nil
	}
	return nil, fmt.Errorf("unsupported row comparison operator")
}

// rowInList rewrites (a, b) [NOT] IN ((1, 2), (3, 4)) into row equalities.
// (a, b) [NOT] IN (SELECT x, y ...) stays an InExpr whose Expr is the row
// (EvalContext.EvalRowInSubquery).
func rowInList(row *RowExpr, list []Expression, subquery *SelectStmt, not bool) (Expression, error) {
	if subquery != nil {
		return &InExpr{Expr: row, Subquery: subquery, Not: not}, nil
	}
	if len(list) == 0 {
		return nil, fmt.Errorf("row value IN requires a list of rows")
	}
	var expr Expression
	for _, item := range list {
		other, ok := item.(*RowExpr)
		if !ok {
			return nil, operandColumnsError(row)
		}
		eq, err := rowComparison(row.Items, TokenEq, other.Items)
		if err != nil {
			return nil, err
		}
		if expr == nil {
			expr = eq
		} else {
			expr = &BinaryExpr{Left: expr, Operator: TokenOr, Right: eq}
		}
	}
	if not {
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	}
	return expr, nil
}

func (p *Parser) parseLikeExpr(left Expression, not bool) (Expression, error) {
	p.advance() // consume LIKE
	if !not {
		not = p.match(TokenNot)
	}
	pattern, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	var escape Expression
	if p.current().Type == TokenEscape {
		p.advance()
		escape, err = p.parsePrimary()
		if err != nil {
			return nil, err
		}
	} else if p.noBackslashEscapes {
		escape = &StringLiteral{Value: ""} // no default escape character
	}
	return &LikeExpr{Expr: left, Pattern: pattern, Not: not, Escape: escape}, nil
}

func (p *Parser) parseRegexpExpr(left Expression, not bool) (Expression, error) {
	p.advance() // consume REGEXP/RLIKE
	pattern, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	expr := &FunctionCall{
		Name: "REGEXP_LIKE",
		Args: []Expression{left, pattern},
	}
	if not {
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	}
	return expr, nil
}

func (p *Parser) parseGlobExpr(left Expression, not bool) (Expression, error) {
	p.advance() // consume GLOB
	pattern, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	expr := &FunctionCall{
		Name: "GLOB",
		Args: []Expression{pattern, left},
	}
	if not {
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	}
	return expr, nil
}

// niladicDateTimeFunctions maps the date/time keywords SQL allows without
// parentheses to the function they call.
var niladicDateTimeFunctions = map[string]string{
	"CURRENT_DATE":      "CURRENT_DATE",
	"CURRENT_TIME":      "CURRENT_TIME",
	"CURRENT_TIMESTAMP": "CURRENT_TIMESTAMP",
	"LOCALTIME":         "CURRENT_TIMESTAMP",
	"LOCALTIMESTAMP":    "CURRENT_TIMESTAMP",
	"UTC_TIMESTAMP":     "UTC_TIMESTAMP",
	"UTC_DATE":          "UTC_DATE",
	"UTC_TIME":          "UTC_TIME",
	"CURRENT_USER":      "CURRENT_USER",
}

// notSupportedYet is MySQL's 1235 for syntax it parses but does not run.
func notSupportedYet(what string) error {
	return fmt.Errorf("This version of MySQL doesn't yet support '%s'", what) //nolint:staticcheck // MySQL's message (1235)
}

// windowNullTreatment consumes what MySQL takes between a window
// function's arguments and OVER: FROM FIRST (NTH_VALUE) and RESPECT
// NULLS (LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE), the defaults;
// FROM LAST and IGNORE NULLS are 1235, as in MySQL. They were syntax
// errors.
func (p *Parser) windowNullTreatment(name string) error {
	word := func(t Token, w string) bool { return !t.Quoted && strings.EqualFold(t.Literal, w) }
	at := func(i int) Token {
		if p.pos+i < len(p.tokens) {
			return p.tokens[p.pos+i]
		}
		return Token{Type: TokenEOF}
	}
	switch toUpperFast(name) {
	case "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
	default:
		return nil
	}
	if toUpperFast(name) == "NTH_VALUE" && p.current().Type == TokenFrom &&
		(at(2).Type == TokenOver || word(at(2), "RESPECT") || word(at(2), "IGNORE")) {
		switch {
		case word(at(1), "FIRST"):
			p.advance()
			p.advance()
		case word(at(1), "LAST"):
			return notSupportedYet("FROM LAST")
		}
	}
	if word(at(1), "NULLS") {
		switch {
		case word(p.current(), "RESPECT"):
			p.advance()
			p.advance()
		case word(p.current(), "IGNORE"):
			return notSupportedYet("IGNORE NULLS")
		}
	}
	return nil
}

func isKeywordIdentifier(tok Token, keyword string) bool {
	return tok.Type == TokenIdentifier && strings.EqualFold(tok.Literal, keyword)
}

func (p *Parser) parseBetweenExpr(left Expression, not bool) (Expression, error) {
	p.advance() // consume BETWEEN
	if !not {
		not = p.match(TokenNot)
	}
	lower, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenAnd); err != nil {
		return nil, err
	}
	// MySQL: bit_expr BETWEEN bit_expr AND predicate, so the upper bound
	// takes a trailing IN/LIKE/BETWEEN (x BETWEEN a AND b IN (...)).
	upper, err := p.parsePredicate()
	if err != nil {
		return nil, err
	}
	return &BetweenExpr{Expr: left, Lower: lower, Upper: upper, Not: not}, nil
}

// parseAdditive parses + and - expressions
// Bitwise precedence (MySQL): | lower than &, which is lower than << >>,
// which sits above additive. ^ binds tighter than * / % (just above unary).
func (p *Parser) parseBitOr() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseBitAnd, TokenBitOr)
}

func (p *Parser) parseBitAnd() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseBitShift, TokenBitAnd)
}

func (p *Parser) parseBitShift() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseAdditive, TokenShiftLeft, TokenShiftRight)
}

func (p *Parser) parseAdditive() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseMultiplicative, TokenPlus, TokenMinus, TokenConcat)
}

// parseMultiplicative parses *, /, % expressions
func (p *Parser) parseMultiplicative() (Expression, error) {
	left, err := p.parseBitXor()
	if err != nil {
		return nil, err
	}
	for {
		op := p.current().Type
		intDiv := isKeywordIdentifier(p.current(), "DIV")
		if op != TokenStar && op != TokenSlash && op != TokenPercent && !isModOperator(p.current()) && !intDiv {
			break
		}
		if isModOperator(p.current()) {
			op = TokenPercent
		}
		p.advance()
		right, err := p.parseBitXor()
		if err != nil {
			return nil, err
		}
		if intDiv {
			// MySQL's integer division: a DIV b.
			left = &FunctionCall{Name: "INTDIV", Args: []Expression{left, right}}
			continue
		}
		left = &BinaryExpr{Left: left, Operator: op, Right: right}
	}
	return left, nil
}

func isModOperator(tok Token) bool {
	return tok.Type == TokenIdentifier && strings.EqualFold(tok.Literal, "MOD")
}

func (p *Parser) parseBitXor() (Expression, error) {
	return p.parseBinaryOpLevel(p.parseUnary, TokenBitXor)
}

// parseUnary parses unary expressions
func (p *Parser) parseUnary() (Expression, error) {
	if p.current().Type == TokenMinus || p.current().Type == TokenPlus || p.current().Type == TokenBitNot {
		op := p.current().Type
		p.advance()
		if err := p.enterDepth(); err != nil {
			return nil, err
		}
		defer p.leaveDepth()
		// Fold a leading sign directly into a numeric literal so MinInt64
		// (-9223372036854775808) keeps full int64 precision. Its magnitude
		// (9223372036854775808) overflows a positive int64, so parsing it as a
		// positive literal and negating a float64 afterwards would silently round
		// to -9.223372036854776e+18. Folding makes the raw literal
		// "-9223372036854775808", which strconv.ParseInt decodes exactly.
		if (op == TokenMinus || op == TokenPlus) && p.current().Type == TokenNumber {
			num, err := p.parseNumber()
			if err != nil {
				return nil, err
			}
			nl, ok := num.(*NumberLiteral)
			if !ok { // a hex literal: -0x10 negates its number
				return &UnaryExpr{Operator: op, Expr: num}, nil
			}
			if op == TokenMinus {
				return &NumberLiteral{Value: -nl.Value, Raw: "-" + nl.Raw}, nil
			}
			return nl, nil
		}
		expr, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Operator: op, Expr: expr}, nil
	}
	// MySQL BINARY x and x COLLATE name set the collation the operand is
	// compared under (CollateFunction); BINARY is the binary collation.
	if isKeywordIdentifier(p.current(), "BINARY") {
		next := p.peek().Type
		if p.pos+2 < len(p.tokens) && p.tokens[p.pos+2].Type == TokenLParen && next != TokenLParen && next != TokenEOF {
			// A keyword-named function: BINARY RIGHT(s, 1), BINARY IF(...).
			next = TokenIdentifier
		}
		switch next {
		case TokenString, TokenNumber, TokenIdentifier, TokenLParen, TokenQuestion, TokenNull, TokenTrue, TokenFalse, TokenMinus, TokenBang, TokenCase:
			p.advance()
			expr, err := p.parseUnary()
			if err != nil {
				return nil, err
			}
			return collateExpr(expr, "binary"), nil
		}
	}
	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for isKeywordIdentifier(p.current(), "COLLATE") {
		p.advance()
		if p.current().Type == TokenEOF {
			return nil, fmt.Errorf("expected collation name after COLLATE")
		}
		expr = collateExpr(expr, p.current().Literal)
		p.advance()
	}
	return expr, nil
}

// parsePrimary parses primary expressions
func (p *Parser) parsePrimary() (Expression, error) {
	switch p.current().Type {
	case TokenNumber:
		return p.parseNumber()
	case TokenString:
		lit, err := p.parseString()
		// Adjacent string literals are one string ('a' 'b' is 'ab'), as
		// in MySQL and standard SQL.
		for err == nil && p.current().Type == TokenString {
			lit.(*StringLiteral).Value += p.current().Literal
			lit.(*StringLiteral).Hex = false
			p.advance()
		}
		return lit, err
	case TokenDefault:
		// `DEFAULT` as a value (INSERT ... VALUES (..., DEFAULT)), or
		// MySQL's DEFAULT(col), a column's default value.
		p.advance()
		if p.current().Type == TokenLParen {
			p.advance()
			arg, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
			return &FunctionCall{Name: "DEFAULT", Args: []Expression{arg}}, nil
		}
		return &DefaultExpr{}, nil
	case TokenValues:
		if p.peek().Type == TokenLParen {
			return p.parseIdentifierOrFunction()
		}
		return nil, fmt.Errorf("unexpected token: %s", p.current().Literal)
	case TokenIf:
		// MySQL's IF(cond, then, else) shares a keyword with the DDL
		// `IF [NOT] EXISTS` guards. Only a following '(' makes it the
		// function; DDL guards are parsed in statement context, so they are
		// unaffected. FunctionCall.Evaluate handles IF lazily, like IIF.
		if p.peek().Type == TokenLParen {
			return p.parseIdentifierOrFunction()
		}
		return nil, fmt.Errorf("unexpected token: %s", p.current().Literal)
	case TokenIdentifier:
		if fn, ok := niladicDateTimeFunctions[strings.ToUpper(p.current().Literal)]; ok &&
			!p.current().Quoted && p.peek().Type != TokenLParen && p.peek().Type != TokenDot {
			// SQL-standard niladic functions: CURRENT_DATE without
			// parentheses used to resolve as a column and fail.
			p.advance()
			if p.variables != nil {
				if v, ok := p.variables("@@" + sessionFunctionVariable(fn)); ok {
					return sessionLiteral(fn, v), nil
				}
			}
			return &FunctionCall{Name: fn}, nil
		}
		return p.parseIdentifierOrFunction()
	// JSON functions
	case TokenJsonExtract, TokenJsonSet, TokenJsonRemove, TokenJsonArrayLength,
		TokenJsonValid, TokenJsonType, TokenJsonKeys, TokenJsonPretty, TokenJsonMinify,
		TokenJsonMerge, TokenJsonQuote, TokenJsonUnquote:
		return p.parseIdentifierOrFunction()
	// REGEXP functions
	case TokenRegexMatch, TokenRegexReplace, TokenRegexExtract:
		return p.parseIdentifierOrFunction()
	// Aggregate and other functions
	case TokenCount, TokenSum, TokenAvg, TokenMin, TokenMax,
		TokenLength, TokenUpper, TokenLower, TokenTrim, TokenSubstr, TokenSubstring,
		TokenAbs, TokenRound, TokenFloor, TokenCeil, TokenCoalesce, TokenIfNull,
		TokenNullIf, TokenReplace, TokenInstr, TokenPrintf, TokenTime, TokenDatetime,
		TokenStrftime, TokenConcat, TokenLeft, TokenRight:
		return p.parseIdentifierOrFunction()
	// Vector similarity functions
	case TokenCosineSimilarity, TokenL2Distance, TokenInnerProduct:
		return p.parseIdentifierOrFunction()
	// Window functions
	case TokenRowNumber, TokenRank, TokenDenseRank, TokenLag, TokenLead,
		TokenFirstValue, TokenLastValue, TokenNthValue:
		return p.parseIdentifierOrFunction()
	case TokenTypecast:
		return p.parseCast()
	case TokenInsert:
		// MySQL's INSERT(str, pos, len, newstr) string function.
		if p.peek().Type == TokenLParen {
			return p.parseIdentifierOrFunction()
		}
		return nil, fmt.Errorf("unexpected token in expression: %s", p.current().Literal)
	case TokenLParen:
		return p.parseParenthesized()
	case TokenStar:
		p.advance()
		return &StarExpr{}, nil
	case TokenNull:
		p.advance()
		return &NullLiteral{}, nil
	case TokenTrue:
		p.advance()
		return &BooleanLiteral{Value: true}, nil
	case TokenFalse:
		p.advance()
		return &BooleanLiteral{Value: false}, nil
	case TokenQuestion:
		p.advance()
		// Assign the ordinal at creation: appearance order == wire-arg order.
		// p.placeholderCount is reset per statement by parseStatement and is
		// saved/restored by tryParseIntervalTail on backtrack.
		ph := &PlaceholderExpr{Index: p.placeholderCount}
		p.placeholderCount++
		return ph, nil
	case TokenCase:
		return p.parseCaseExpr()
	case TokenExists:
		return p.parseExistsExpr(false)
	case TokenMinus:
		// Unary minus
		p.advance()
		expr, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Operator: TokenMinus, Expr: expr}, nil
	case TokenBang:
		// ! binds like unary minus: ! (1+1) is 0, ! 1+1 is (!1)+1.
		p.advance()
		expr, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	case TokenNot:
		// Check for NOT EXISTS
		if p.peek().Type == TokenExists {
			p.advance() // consume NOT
			return p.parseExistsExpr(true)
		}
		// Unary NOT
		p.advance()
		expr, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Operator: TokenNot, Expr: expr}, nil
	case TokenMatch:
		return p.parseMatchAgainst()
	case TokenLBracket:
		return p.parseVectorLiteral()
	default:
		// Allow keywords to be used as identifiers (column names)
		// e.g., a column named "text", "date", "key", "status", etc.
		// But exclude SQL structural keywords that should never be identifiers in expression context.
		if p.current().Literal != "" && p.current().Type != TokenEOF && wordToken(p.current()) &&
			(!isStructuralKeyword(p.current().Type) || operandKeyword(p.current())) {
			tok := p.current()
			p.advance()
			if lit, ok := p.typedLiteral(tok); ok {
				return lit, nil
			}
			// INTERVAL <value> <unit> (e.g. INTERVAL 5 DAY) — a temporal literal
			// used in DATE_ADD/DATE_SUB and date +/- arithmetic. Only when it is
			// NOT `interval.col` or `interval(...)`; a shape that isn't a real
			// interval backtracks so a column literally named "interval" still works.
			if strings.EqualFold(tok.Literal, "INTERVAL") && p.current().Type != TokenDot {
				if iv, ok, _ := p.tryParseIntervalTail(); ok {
					return iv, nil
				}
			}
			// Check for qualified identifier (table.column)
			if p.match(TokenDot) {
				// After dot, accept any token as column name (keywords can be column names)
				col := p.current()
				if col.Literal == "" || col.Type == TokenEOF {
					return nil, fmt.Errorf("expected column name after '.'")
				}
				p.advance()
				if p.current().Type == TokenLParen {
					return p.parseFunctionCall(col.Literal) // db.f(...): a stored function of the database
				}
				return p.jsonPathAfter(&QualifiedIdentifier{Table: tok.Literal, Column: col.Literal})
			}
			// Check for function call
			if p.current().Type == TokenLParen {
				return p.parseFunctionCall(tok.Literal)
			}
			if p.current().Type == TokenArrow || p.current().Type == TokenArrow2 {
				return p.jsonPathAfter(&Identifier{Name: tok.Literal}) // a keyword-named column: status->'$.k'
			}
			return p.userVariableExpr(tok.Literal)
		}
		return nil, fmt.Errorf("unexpected token: %s", p.current().Literal)
	}
}

// tryParseIntervalTail parses the `<value> <unit>` tail of an INTERVAL literal
// after the INTERVAL keyword has been consumed. The value is any expression,
// as in MySQL's grammar (INTERVAL DAYOFWEEK(d) - 1 DAY, INTERVAL (h * 60 + m)
// MINUTE: Superset's time grains); it ends at the unit. It returns ok=false
// (restoring the parser position) when the following tokens are not an
// interval — e.g. a column literally named "interval", or the INTERVAL(n,
// ...) function — so those still parse.
func (p *Parser) tryParseIntervalTail() (Expression, bool, error) {
	savedPos := p.pos
	savedPH := p.placeholderCount
	if isStructuralKeyword(p.current().Type) || p.current().Type == TokenEOF {
		return nil, false, nil
	}
	val, err := p.parseExpression()
	if err != nil {
		p.pos = savedPos
		p.placeholderCount = savedPH
		return nil, false, nil
	}
	unitTok := p.current()
	unit := strings.ToUpper(unitTok.Literal)
	if unitTok.Literal == "" || !isIntervalUnit(unit) {
		p.pos = savedPos
		p.placeholderCount = savedPH
		return nil, false, nil
	}
	p.advance()
	return &IntervalExpr{Value: val, Unit: unit}, true, nil
}

// isIntervalUnit reports whether u (uppercased) is a supported single INTERVAL
// time unit.
func isIntervalUnit(u string) bool {
	switch u {
	case "MICROSECOND", "SECOND", "MINUTE", "HOUR",
		"DAY", "WEEK", "MONTH", "QUARTER", "YEAR":
		return true
	}
	return IsCompoundIntervalUnit(u)
}

// parseExistsExpr parses EXISTS (SELECT ...) or NOT EXISTS (SELECT ...)
func (p *Parser) parseExistsExpr(not bool) (Expression, error) {
	p.advance() // consume EXISTS

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	if p.current().Type != TokenSelect && p.current().Type != TokenWith {
		return nil, fmt.Errorf("expected SELECT after EXISTS(")
	}

	subquery, err := p.parseSubquerySelect()
	if err != nil {
		return nil, err
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	return &ExistsExpr{Subquery: subquery, Not: not}, nil
}

// parseCaseExpr parses a CASE expression
// CASE [expr] WHEN cond1 THEN result1 [WHEN cond2 THEN result2]... [ELSE default] END
func (p *Parser) parseCaseExpr() (Expression, error) {
	p.advance() // consume CASE

	caseExpr := &CaseExpr{}
	hasSimpleCase := false

	// Check for simple CASE: CASE expr WHEN ...
	if p.current().Type != TokenWhen {
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		caseExpr.Expr = expr
		hasSimpleCase = true
	}

	// Parse WHEN clauses
	for p.current().Type == TokenWhen {
		p.advance() // consume WHEN

		cond, err := p.parseExpression()
		if err != nil {
			return nil, err
		}

		// For simple CASE, wrap condition as: expr = cond
		if hasSimpleCase && caseExpr.Expr != nil {
			cond = &BinaryExpr{
				Left:     caseExpr.Expr,
				Operator: TokenEq,
				Right:    cond,
			}
		}

		if p.current().Type != TokenThen {
			return nil, fmt.Errorf("expected THEN, got %s", p.current().Literal)
		}
		p.advance() // consume THEN

		result, err := p.parseExpression()
		if err != nil {
			return nil, err
		}

		caseExpr.Whens = append(caseExpr.Whens, &WhenClause{
			Condition: cond,
			Result:    result,
		})
	}

	// Parse optional ELSE
	if p.current().Type == TokenElse {
		p.advance() // consume ELSE
		elseExpr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		caseExpr.Else = elseExpr
	}

	// Expect END
	if p.current().Type != TokenEnd {
		return nil, fmt.Errorf("expected END, got %s", p.current().Literal)
	}
	p.advance() // consume END

	return caseExpr, nil
}

// parseCast parses a CAST(expr AS type) expression
func (p *Parser) parseCast() (Expression, error) {
	p.advance() // consume CAST

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	start := p.pos
	expr, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	exprText := p.textSince(start)

	if p.current().Type != TokenAs {
		return nil, fmt.Errorf("expected AS in CAST, got %s", p.current().Literal)
	}
	p.advance() // consume AS
	cast, err := p.parseCastTarget(expr)
	if err != nil {
		return nil, err
	}
	if err := checkCastDecimal(cast, exprText); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	return cast, nil
}

// textSince is the SQL text of the tokens from index start up to the
// current one ("" when the parser has no input text).
func (p *Parser) textSince(start int) string {
	if p.input == "" || start >= p.pos || p.pos-1 >= len(p.tokens) {
		return ""
	}
	from, to := p.tokens[start].Pos, p.tokens[p.pos-1].End
	if from < 0 || to > len(p.input) || from >= to {
		return ""
	}
	return p.input[from:to]
}

// checkCastDecimal refuses a DECIMAL(M,D) target MySQL refuses: a scale
// past 30 (1425), a precision past 65 (1426) or a scale past the
// precision (1427). CAST(1/3 AS DECIMAL(40,35)) returned 0.
func checkCastDecimal(cast *CastExpr, exprText string) error {
	switch cast.TypeName {
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
	default:
		return nil
	}
	switch {
	case cast.Scale > 30:
		return fmt.Errorf("Too big scale %d specified for column '%s'. Maximum is 30.", cast.Scale, exprText) //nolint:staticcheck // MySQL's message (1425)
	case cast.Length > 65:
		return fmt.Errorf("Too-big precision %d specified for '%s'. Maximum is 65.", cast.Length, exprText) //nolint:staticcheck // MySQL's message (1426)
	case cast.Scale > 0 && cast.Length > 0 && cast.Scale > cast.Length:
		// MySQL names no column here (column '').
		return fmt.Errorf("For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '').") //nolint:staticcheck // MySQL's message (1427)
	}
	return nil
}

// parseCastTarget parses the target type of CAST(expr AS type) and
// CONVERT(expr, type): a type name with optional parameters.
func (p *Parser) parseCastTarget(expr Expression) (*CastExpr, error) {
	// Parse the target data type
	cast := &CastExpr{Expr: expr, DataType: p.current().Type, TypeName: toUpperFast(p.current().Literal), Length: -1, Scale: -1}
	if cast.DataType == TokenIdentifier && !castTypeNames[cast.TypeName] {
		// CAST(1 AS INTEGERX) is 1064 in MySQL; it returned its operand.
		return nil, fmt.Errorf("syntax error near '%s': no such CAST type", p.current().Literal)
	}
	p.advance()
	// SIGNED INTEGER, UNSIGNED INT
	if (cast.TypeName == "SIGNED" || cast.TypeName == "UNSIGNED") &&
		(p.current().Type == TokenInteger || isKeywordIdentifier(p.current(), "INT")) {
		p.advance()
	}

	// Type parameters: DECIMAL(10, 2), VARCHAR(255).
	if p.match(TokenLParen) {
		params := []*int{&cast.Length, &cast.Scale}
		for i := 0; p.current().Type != TokenRParen; i++ {
			tok := p.current()
			if tok.Type == TokenEOF {
				return nil, fmt.Errorf("unterminated type parameters in CAST")
			}
			if n, err := strconv.Atoi(tok.Literal); err == nil && i/2 < len(params) && i%2 == 0 {
				*params[i/2] = n
			}
			p.advance()
		}
		p.advance() // consume )
	}
	// CHAR CHARACTER SET cs / CHAR CHARSET cs / CHAR ASCII|UNICODE|BINARY:
	// text is UTF-8 already, so the character set is accepted and ignored
	// (phpMyAdmin casts names AS CHAR CHARACTER SET utf8).
	switch {
	case strings.EqualFold(p.current().Literal, "CHARACTER") && strings.EqualFold(p.peek().Literal, "SET"):
		p.advance()
		p.advance()
		cast.Charset = strings.ToLower(p.current().Literal)
		p.advance() // the character set name
	case isKeywordIdentifier(p.current(), "CHARSET"):
		p.advance()
		cast.Charset = strings.ToLower(p.current().Literal)
		p.advance()
	case isKeywordIdentifier(p.current(), "ASCII"):
		cast.Charset = "latin1"
		p.advance()
	case isKeywordIdentifier(p.current(), "UNICODE"):
		cast.Charset = "ucs2"
		p.advance()
	}
	// CAST(j->'$.tags' AS UNSIGNED ARRAY): a multi-valued index key part.
	if isKeywordIdentifier(p.current(), "ARRAY") {
		cast.Array = true
		p.advance()
	}

	return cast, nil
}

// parseConvert parses MySQL's CONVERT after its name: CONVERT(expr, type)
// is CAST(expr AS type); CONVERT(expr USING charset) returns expr (text is
// UTF-8 already).
func (p *Parser) parseConvert() (Expression, error) {
	p.advance() // consume (
	start := p.pos
	expr, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	exprText := p.textSince(start)
	result := expr
	switch {
	case p.match(TokenComma):
		cast, err := p.parseCastTarget(expr)
		if err != nil {
			return nil, err
		}
		if err := checkCastDecimal(cast, exprText); err != nil {
			return nil, err
		}
		result = cast
	case p.current().Type == TokenUsing:
		p.advance()
		cs := p.current().Literal
		p.advance() // charset name
		// CONVERT(0xC3A7 USING utf8mb4) is the text 'ç', as the
		// introduced literal _utf8mb4 0xC3A7 is; other operands are
		// stored as UTF-8 already.
		lit, isLit := expr.(*StringLiteral)
		switch {
		case isLit && lit.Hex:
			if _, ok := introducedHexText(cs, lit.Value); ok {
				// The cast reads the bytes in cs (CONVERT(0xFF USING
				// utf8mb4) is NULL in strict mode, with warning 1300, as
				// CAST(0xFF AS CHAR) is) and keeps cs's default collation
				// (implicit derivation): CONVERT(X'E282' USING latin1)
				// beats a literal in comparisons and COLLATION() reports
				// it, whatever the connection's collation.
				result = &CastExpr{Expr: expr, DataType: TokenText, TypeName: "CHAR", Length: -1, Scale: -1, Charset: strings.ToLower(cs), Using: true}
			}
		case !strings.EqualFold(cs, "binary"):
			// CONVERT(x USING cs) is text of cs's default collation, a
			// binary x's bytes checked as CAST AS CHAR checks them:
			// CONVERT(varbinary_col USING utf8mb4) = 'OK' compares under
			// utf8mb4_0900_ai_ci.
			result = &CastExpr{Expr: expr, DataType: TokenText, TypeName: "CHAR", Length: -1, Scale: -1, Charset: strings.ToLower(cs), Using: true}
		default:
			// CONVERT(x USING binary) is x's bytes, a binary string, as
			// CAST(x AS BINARY) is (COLLATION() reports binary).
			result = &CastExpr{Expr: expr, DataType: TokenIdentifier, TypeName: "BINARY", Length: -1, Scale: -1}
		}
	default:
		return nil, fmt.Errorf("expected , or USING in CONVERT, got %s", p.current().Literal)
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return result, nil
}

// parseIdentifierOrFunction parses an identifier or function call
func (p *Parser) parseIdentifierOrFunction() (Expression, error) {
	tok := p.current()
	p.advance()
	if lit, ok := p.typedLiteral(tok); ok {
		return lit, nil
	}

	// INTERVAL <value> <unit> (e.g. INTERVAL 5 DAY) — a temporal literal used in
	// DATE_ADD/DATE_SUB and `date +/- INTERVAL ...` arithmetic. Skip when it is
	// `interval.col` or `interval(...)`; a shape that isn't a real interval
	// backtracks so a column literally named "interval" still parses.
	if strings.EqualFold(tok.Literal, "INTERVAL") && p.current().Type != TokenDot {
		if iv, ok, _ := p.tryParseIntervalTail(); ok {
			return iv, nil
		}
	}

	// Check for qualified identifier (table.column) or qualified star (table.*)
	if p.match(TokenDot) {
		if p.current().Type == TokenStar {
			p.advance()
			return &StarExpr{Table: tok.Literal}, nil
		}
		// Any word may follow the dot, keywords included (t.AUTO_INCREMENT,
		// t.KEY), as in MySQL.
		col := p.current()
		if col.Type != TokenIdentifier && !isWordToken(col) {
			return nil, fmt.Errorf("expected IDENTIFIER, got %s", col.Literal)
		}
		p.advance()
		if p.current().Type == TokenLParen {
			return p.parseFunctionCall(col.Literal) // db.f(...): a stored function of the database
		}
		return p.jsonPathAfter(&QualifiedIdentifier{Table: tok.Literal, Column: col.Literal})
	}

	// Check for function call
	if p.current().Type == TokenLParen {
		if strings.EqualFold(tok.Literal, "CONVERT") {
			return p.parseConvert()
		}
		return p.parseFunctionCall(tok.Literal)
	}

	// Check for JSON operators
	if p.current().Type == TokenArrow || p.current().Type == TokenArrow2 {
		return p.jsonPathAfter(&Identifier{Name: tok.Literal})
	}

	return p.userVariableExpr(tok.Literal)
}

// jsonPathAfter parses the -> or ->> path after a column reference, a
// qualified one too (t.doc->'$.k', as MySQL allows), or returns col when
// no JSON operator follows.
func (p *Parser) jsonPathAfter(col Expression) (Expression, error) {
	if p.current().Type != TokenArrow && p.current().Type != TokenArrow2 {
		return col, nil
	}
	asText := p.current().Type == TokenArrow2
	p.advance()
	path, err := p.expect(TokenString)
	if err != nil {
		return nil, err
	}
	return &JSONPathExpr{Column: col, Path: path.Literal, AsText: asText}, nil
}

// extractFieldToFunc maps an EXTRACT() field name to the equivalent scalar
// date function name.
func extractFieldToFunc(field string) string {
	switch field {
	case "DOW", "DAYOFWEEK":
		return "DAYOFWEEK"
	case "DOY", "DAYOFYEAR":
		return "DAYOFYEAR"
	default:
		// YEAR, MONTH, DAY, HOUR, MINUTE, SECOND map by name; unknown fields
		// fall through and error at evaluation.
		return field
	}
}

// extractCompositeParts lists the fields of MySQL's composite EXTRACT
// units, each taking two digits: EXTRACT(YEAR_MONTH FROM '2024-07-04') is
// 202407, EXTRACT(DAY_MINUTE FROM ...) DDHHMM.
var extractCompositeParts = map[string][]string{
	"YEAR_MONTH":    {"YEAR", "MONTH"},
	"DAY_HOUR":      {"DAY", "HOUR"},
	"DAY_MINUTE":    {"DAY", "HOUR", "MINUTE"},
	"DAY_SECOND":    {"DAY", "HOUR", "MINUTE", "SECOND"},
	"HOUR_MINUTE":   {"HOUR", "MINUTE"},
	"HOUR_SECOND":   {"HOUR", "MINUTE", "SECOND"},
	"MINUTE_SECOND": {"MINUTE", "SECOND"},
}

// ExtractTimeFunction is the function EXTRACT of a unit with time parts
// is parsed to: EXTRACT_TIME('DAY_SECOND', source). The catalog combines
// the parts (two digits each, six for MICROSECOND) and gives the result a
// negative TIME's sign.
const ExtractTimeFunction = "EXTRACT_TIME"

// extractTimeUnits are the EXTRACT units evaluated by ExtractTimeFunction.
var extractTimeUnits = map[string]bool{
	"HOUR": true, "MINUTE": true, "SECOND": true, "MICROSECOND": true,
	"DAY_HOUR": true, "DAY_MINUTE": true, "DAY_SECOND": true, "DAY_MICROSECOND": true,
	"HOUR_MINUTE": true, "HOUR_SECOND": true, "HOUR_MICROSECOND": true,
	"MINUTE_SECOND": true, "MINUTE_MICROSECOND": true, "SECOND_MICROSECOND": true,
}

// ExtractTimeParts lists the parts of an ExtractTimeFunction unit.
func ExtractTimeParts(unit string) []string {
	if !extractTimeUnits[unit] {
		return nil
	}
	if parts := extractCompositeParts[unit]; parts != nil {
		return parts
	}
	if first, last, ok := strings.Cut(unit, "_"); ok {
		// X_MICROSECOND: X and the parts down to SECOND, then MICROSECOND.
		order := []string{"DAY", "HOUR", "MINUTE", "SECOND"}
		var parts []string
		in := false
		for _, p := range order {
			in = in || p == first
			if in {
				parts = append(parts, p)
			}
		}
		return append(parts, last)
	}
	return []string{unit}
}

// extractComposite builds ((f1 * 100) + f2) * 100 + ... over the date
// functions of parts.
func extractComposite(parts []string, source Expression) Expression {
	var e Expression = &FunctionCall{Name: parts[0], Args: []Expression{source}}
	for _, part := range parts[1:] {
		e = &BinaryExpr{
			Left:     &BinaryExpr{Left: e, Operator: TokenStar, Right: &NumberLiteral{Value: 100, Raw: "100"}},
			Operator: TokenPlus,
			Right:    &FunctionCall{Name: part, Args: []Expression{source}},
		}
	}
	return e
}

// parseFunctionCall parses a function call
func (p *Parser) parseFunctionCall(name string) (Expression, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	upperName := toUpperFast(name)

	// CHAR(n, ... USING charset): the character set is accepted; text is
	// UTF-8 whatever it names.
	if upperName == "CHAR" {
		var args []Expression
		charset := ""
		for p.current().Type != TokenRParen {
			arg, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
			if strings.EqualFold(p.current().Literal, "USING") {
				p.advance()
				charset = strings.ToLower(p.current().Literal)
				p.advance() // the character set name
				break
			}
			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		if len(args) == 0 {
			return nil, fmt.Errorf("CHAR requires at least one argument")
		}
		switch charset {
		case "utf8mb4", "utf8", "utf8mb3":
			// The bytes must be valid UTF-8, else NULL (MySQL's 1300
			// warning): CHAR_UTF8(charset, n, ...).
			if charset == "utf8" {
				charset = "utf8mb3"
			}
			return &FunctionCall{Name: "CHAR_UTF8", Args: append([]Expression{&StringLiteral{Value: charset}}, args...)}, nil
		}
		return &FunctionCall{Name: upperName, Args: args}, nil
	}

	// ROW(a, b, ...) is the row constructor, as (a, b, ...).
	if upperName == "ROW" {
		row := &RowExpr{}
		for {
			item, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			row.Items = append(row.Items, item)
			if len(row.Items) > maxParserListItems {
				return nil, fmt.Errorf("row value item count exceeds maximum (%d)", maxParserListItems)
			}
			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		if len(row.Items) == 1 {
			return row.Items[0], nil
		}
		return row, nil
	}

	// EXTRACT(field FROM source) -> the corresponding date-field function.
	if upperName == "EXTRACT" {
		field := strings.ToUpper(p.current().Literal)
		p.advance()
		if p.current().Type != TokenFrom {
			return nil, fmt.Errorf("expected FROM in EXTRACT, got %s", p.current().Literal)
		}
		p.advance()
		source, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		if extractTimeUnits[field] {
			// Time parts read a TIME's sign and full hours
			// (EXTRACT(HOUR FROM TIME '-12:30:00') is -12).
			return &FunctionCall{Name: ExtractTimeFunction, Args: []Expression{&StringLiteral{Value: field}, source}}, nil
		}
		if parts := extractCompositeParts[field]; parts != nil {
			return extractComposite(parts, source), nil
		}
		return &FunctionCall{Name: extractFieldToFunc(field), Args: []Expression{source}, Extract: true}, nil
	}

	// GET_FORMAT({DATE | TIME | DATETIME | TIMESTAMP}, 'EUR'): the type
	// is a keyword, passed on as a string.
	if upperName == "GET_FORMAT" {
		kind := strings.ToUpper(p.current().Literal)
		switch kind {
		case "DATE", "TIME", "DATETIME", "TIMESTAMP":
		default:
			return nil, fmt.Errorf("expected DATE, TIME, DATETIME or TIMESTAMP in GET_FORMAT, got %s", p.current().Literal)
		}
		p.advance()
		if _, err := p.expect(TokenComma); err != nil {
			return nil, err
		}
		standard, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		return &FunctionCall{Name: "GET_FORMAT", Args: []Expression{&StringLiteral{Value: kind}, standard}}, nil
	}

	// POSITION(substr IN str) -> LOCATE(substr, str). Parse substr below the
	// comparison level so the IN keyword is not consumed as an IN-list operator.
	if upperName == "POSITION" {
		substr, err := p.parseBitOr()
		if err != nil {
			return nil, err
		}
		if p.current().Type == TokenIn {
			p.advance()
			str, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
			return &FunctionCall{Name: "LOCATE", Args: []Expression{substr, str}}, nil
		}
		// Otherwise treat as a normal comma-separated argument list.
		args := []Expression{substr}
		for p.match(TokenComma) {
			a, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			args = append(args, a)
			if len(args) > maxParserListItems {
				return nil, fmt.Errorf("function argument count exceeds maximum (%d)", maxParserListItems)
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		return &FunctionCall{Name: "LOCATE", Args: args}, nil
	}

	// TRIM([LEADING | TRAILING | BOTH] [remstr] FROM str) and
	// SUBSTRING(str FROM pos [FOR len]): MySQL's keyword forms.
	if upperName == "TRIM" {
		if call, ok, err := p.parseTrimFrom(); ok || err != nil {
			return call, err
		}
	}
	if upperName == "MID" { // MySQL's synonym
		name, upperName = "SUBSTRING", "SUBSTRING"
	}
	if upperName == "SUBSTRING" || upperName == "SUBSTR" {
		if call, ok, err := p.parseSubstringFrom(name); ok || err != nil {
			return call, err
		}
	}

	// Check for DISTINCT keyword (e.g., COUNT(DISTINCT col))
	distinct := false
	if p.current().Type == TokenDistinct {
		if noDistinctAggregates[upperName] {
			// MySQL's grammar has no DISTINCT for these aggregates.
			return nil, syntaxErrorAt(fmt.Errorf("syntax error near DISTINCT: %s takes no DISTINCT", upperName), p.input, p.current())
		}
		distinct = true
		p.advance()
	} else if p.current().Type == TokenAll {
		if upperName == "GROUP_CONCAT" {
			return nil, syntaxErrorAt(fmt.Errorf("syntax error near ALL: GROUP_CONCAT takes no ALL"), p.input, p.current())
		}
		// ALL is the default aggregate quantifier; consume it so
		// COUNT(ALL col) parses the same as COUNT(col).
		p.advance()
	}

	if upperName == "GROUP_CONCAT" {
		return p.parseGroupConcatCall(name, distinct)
	}

	var args []Expression
	if p.current().Type == TokenRParen && upperName == "COALESCE" {
		// MySQL's grammar needs an argument: COALESCE() is 1064.
		return nil, fmt.Errorf("syntax error near ')': COALESCE needs an argument")
	}
	if p.current().Type != TokenRParen {
		for {
			argPos := p.pos
			arg, kept := p.takeLookahead()
			if !kept {
				var err error
				if arg, err = p.parseExpression(); err != nil {
					return nil, err
				}
			}
			if err := p.windowIntegerArgument(upperName, len(args), argPos); err != nil {
				return nil, err
			}
			if upperName == "JSON_VALUE" && len(args) == 1 {
				// MySQL's grammar takes a text literal as the path.
				if sl, ok := arg.(*StringLiteral); !ok || sl.Hex {
					return nil, syntaxErrorAt(fmt.Errorf("syntax error: json_value takes a string literal path"), p.input, p.tokens[argPos])
				}
			}
			args = append(args, arg)
			if len(args) > maxParserListItems {
				return nil, fmt.Errorf("function argument count exceeds maximum (%d)", maxParserListItems)
			}

			if !p.match(TokenComma) {
				break
			}
		}
	}
	if upperName == "JSON_VALUE" && len(args) == 2 && p.current().Type != TokenRParen {
		withClauses, err := p.parseJSONValueClauses(args)
		if err != nil {
			return nil, err
		}
		args = withClauses
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	filter, err := p.parseFunctionFilter()
	if err != nil {
		return nil, err
	}

	if err := p.windowNullTreatment(name); err != nil {
		return nil, err
	}
	if err := windowArgumentValues(upperName, args); err != nil {
		return nil, err
	}
	// Check for OVER clause (window function)
	if p.current().Type == TokenOver {
		if distinct && upperName != "MIN" && upperName != "MAX" {
			// MySQL runs no DISTINCT window aggregate; the window
			// silently counted every value.
			return nil, notSupportedYet("<window function>(DISTINCT ..)")
		}
		return p.parseWindowExpr(toUpperFast(name), args, filter)
	}

	// TIMESTAMPDIFF(unit, a, b) and TIMESTAMPADD(unit, n, t) take a bare
	// unit keyword (DAY, SQL_TSI_DAY), which parsed as a column reference.
	if fn := toUpperFast(name); (fn == "TIMESTAMPDIFF" || fn == "TIMESTAMPADD") && len(args) > 0 {
		if id, ok := args[0].(*Identifier); ok {
			args[0] = &StringLiteral{Value: strings.TrimPrefix(toUpperFast(id.Name), "SQL_TSI_")}
		}
	}

	if err := checkFunctionArity(toUpperFast(name), name, len(args)); err != nil {
		if p.pos > 0 && p.pos <= len(p.tokens) {
			// MySQL reports it at the call's closing parenthesis.
			return nil, syntaxErrorAt(err, p.input, p.tokens[p.pos-1])
		}
		return nil, err
	}
	if p.variables != nil && len(args) == 0 && !distinct && filter == nil {
		if v, ok := p.variables("@@" + sessionFunctionVariable(toUpperFast(name))); ok {
			return sessionLiteral(toUpperFast(name), v), nil
		}
	}
	if decimalTextFunctions[toUpperFast(name)] {
		// A string function reads an IF or CASE argument as the text of
		// the branch that produced it (Item_func_if::val_str):
		// CONCAT(IF(1, 1.50, 2)) is '1.50', also next to a DOUBLE branch.
		for _, a := range args {
			markBranchText(a)
		}
	}
	return &FunctionCall{Name: toUpperFast(name), Args: args, Distinct: distinct, Filter: filter}, nil
}

// sessionFunctionVariable maps the niladic functions whose value belongs to
// the session (ParseWithVariables) to the session variable holding it.
func sessionFunctionVariable(name string) string {
	switch name {
	case "LAST_INSERT_ID":
		return "last_insert_id"
	case "ROW_COUNT":
		return "row_count"
	case "FOUND_ROWS":
		return "found_rows"
	case "DATABASE", "SCHEMA":
		return "database"
	case "CONNECTION_ID":
		return "connection_id"
	case "CURRENT_USER":
		return "current_user"
	case "USER", "SESSION_USER", "SYSTEM_USER":
		return "session_user"
	}
	return "\x00" // matches no variable
}

// SessionDependent reports whether sql may reference session state that
// ParseWithVariables substitutes: @variables or LAST_INSERT_ID(),
// ROW_COUNT(), FOUND_ROWS(), DATABASE(), SCHEMA(), CONNECTION_ID(),
// CURRENT_USER and USER().
func SessionDependent(sql string) bool {
	if strings.IndexByte(sql, '@') >= 0 {
		return true
	}
	upper := strings.ToUpper(sql)
	return strings.Contains(upper, "LAST_INSERT_ID") || strings.Contains(upper, "ROW_COUNT") ||
		strings.Contains(upper, "FOUND_ROWS") ||
		strings.Contains(upper, "DATABASE") || strings.Contains(upper, "SCHEMA") ||
		strings.Contains(upper, "CONNECTION_ID") || strings.Contains(upper, "USER(") ||
		strings.Contains(upper, "CURRENT_USER")
}

func (p *Parser) parseGroupConcatCall(name string, distinct bool) (Expression, error) {
	var args []Expression
	var orderBy []*OrderByExpr
	if p.current().Type != TokenRParen {
		// MySQL's GROUP_CONCAT(expr [, expr ...] [ORDER BY ...]
		// [SEPARATOR s]) concatenates the expressions of each row; the
		// two-argument form without DISTINCT, ORDER BY or SEPARATOR keeps
		// SQLite's GROUP_CONCAT(x, separator) outside MySQL sessions
		// (ParseOptions.MySQLGroupConcat). SQLite refuses DISTINCT with
		// two arguments.
		for {
			arg, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
			if len(args) > maxParserListItems {
				return nil, fmt.Errorf("function argument count exceeds maximum (%d)", maxParserListItems)
			}
			if !p.match(TokenComma) {
				break
			}
		}
		clauses := false
		if p.current().Type == TokenOrder {
			p.advance()
			if _, err := p.expect(TokenBy); err != nil {
				return nil, err
			}
			parsedOrderBy, err := p.parseGroupConcatOrderByList()
			if err != nil {
				return nil, err
			}
			// ORDER BY n names the n-th argument, as in MySQL
			// (GROUP_CONCAT(c ORDER BY 1) sorts by c; it sorted by the
			// constant 1).
			// A position written past 2147483647 is its low 32 bits
			// (OrdinalPosition): GROUP_CONCAT(k ORDER BY 4294967297) sorts
			// by k.
			for _, ob := range parsedOrderBy {
				n, isNum := ob.Expr.(*NumberLiteral)
				if !isNum {
					continue
				}
				k := 0
				if pos, ok := OrdinalPosition(n); ok {
					k = pos
				} else if n.Raw == "" && n.Value == float64(int(n.Value)) {
					k = int(n.Value)
				}
				if k >= 1 && k <= len(args) {
					ob.Expr = args[k-1]
				}
			}
			orderBy = parsedOrderBy
			clauses = true
		}
		var sep Expression
		if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "SEPARATOR") {
			p.advance()
			var err error
			if sep, err = p.parseExpression(); err != nil {
				return nil, err
			}
			clauses = true
		}
		if len(args) >= 3 || (len(args) == 2 && (clauses || distinct || p.mysqlGroupConcat)) {
			// Several expressions: each row contributes their CONCAT
			// (NULL when one is NULL, so the row is skipped, as in MySQL).
			args = []Expression{&FunctionCall{Name: "CONCAT", Args: args, GroupConcatList: true}}
		}
		if sep != nil {
			args = append(args, sep)
		}
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	filter, err := p.parseFunctionFilter()
	if err != nil {
		return nil, err
	}

	if err := p.windowNullTreatment(name); err != nil {
		return nil, err
	}
	if p.current().Type == TokenOver {
		return nil, notSupportedYet("group_concat as window function")
	}

	if distinct && orderBy == nil && len(args) > 0 {
		// MySQL collects GROUP_CONCAT(DISTINCT x) in a sorted set, so the
		// values come out in ascending order.
		orderBy = []*OrderByExpr{{Expr: args[0]}}
	}

	return &FunctionCall{Name: toUpperFast(name), Args: args, Distinct: distinct, OrderBy: orderBy, Filter: filter}, nil
}

func (p *Parser) parseFunctionFilter() (Expression, error) {
	if p.current().Type != TokenIdentifier || !strings.EqualFold(p.current().Literal, "FILTER") {
		return nil, nil
	}
	p.advance()
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenWhere); err != nil {
		return nil, err
	}
	filter, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return filter, nil
}

func (p *Parser) parseGroupConcatOrderByList() ([]*OrderByExpr, error) {
	var exprs []*OrderByExpr
	for {
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}

		orderExpr := &OrderByExpr{Expr: expr}
		if p.match(TokenDesc) {
			orderExpr.Desc = true
		} else {
			p.match(TokenAsc)
		}
		if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "NULLS") {
			p.advance()
			switch {
			case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "FIRST"):
				p.advance()
				orderExpr.NullsFirst = true
				orderExpr.NullsSpecified = true
			case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "LAST"):
				p.advance()
				orderExpr.NullsFirst = false
				orderExpr.NullsSpecified = true
			default:
				return nil, fmt.Errorf("expected FIRST or LAST after NULLS, got %s", p.current().Literal)
			}
		}
		exprs = append(exprs, orderExpr)
		if len(exprs) > maxParserListItems {
			return nil, fmt.Errorf("ORDER BY expression count exceeds maximum (%d)", maxParserListItems)
		}

		if !p.match(TokenComma) {
			break
		}
	}
	return exprs, nil
}

// wordToken reports a token written as a word (a keyword or a name), not
// punctuation: `SELECT a,, b` read the second comma as a column named ",".
func wordToken(t Token) bool {
	if t.Quoted || t.Type == TokenIdentifier {
		return true
	}
	c := t.Literal[0]
	return c == '_' || c == '@' || c == '$' || c >= 0x80 || (c|0x20 >= 'a' && c|0x20 <= 'z')
}

// ParseExpression parses a single SQL expression string (e.g., "42", "'hello'", "NOW()")
func ParseExpression(expr string) (Expression, error) {
	tokens, err := Tokenize("SELECT " + expr)
	if err != nil {
		return nil, err
	}
	parser := NewParser(tokens)
	parser.advance() // consume SELECT
	parsed, err := parser.parseExpression()
	if err != nil {
		return nil, err
	}
	if err := parser.expectStatementEnd(); err != nil {
		return nil, err
	}
	return parsed, nil
}

// identifierExpr returns the expression for a bare identifier. With a
// variable lookup (ParseWithVariables) a session variable becomes its
// value: an unset user variable is NULL, and a system variable the
// session does not set stays an identifier (the server default).
func (p *Parser) identifierExpr(name string) Expression {
	if p.variables != nil && strings.HasPrefix(name, "@") {
		v, ok := p.variables(name)
		switch {
		case ok:
			lit := valueLiteral(v)
			if strings.HasPrefix(name, "@@") {
				switch l := lit.(type) {
				case *NumberLiteral:
					l.SysVar = name
				case *StringLiteral:
					l.SysVar = name
				}
			} else {
				switch l := lit.(type) {
				case *NumberLiteral:
					l.UserVar = name
				case *StringLiteral:
					l.UserVar = name
				}
			}
			return lit
		case !strings.HasPrefix(name, "@@"):
			return &NullLiteral{}
		}
	}
	return &Identifier{Name: name}
}

// ScaledNumber is a DECIMAL user variable's value as a statement reads it:
// substituted as a literal written with its scale (Text "7.50"), so SELECT
// @v prints 7.50 and @v + 1 is 8.50, as in MySQL.
type ScaledNumber struct {
	Value float64
	Text  string
}

// valueLiteral returns a literal expression for a session variable value.
// ValueLiteral returns the literal expression for a Go value (nil, int64,
// float64, bool, anything else as a string).
func ValueLiteral(v interface{}) Expression { return valueLiteral(v) }

func valueLiteral(v interface{}) Expression {
	switch x := v.(type) {
	case nil:
		return &NullLiteral{}
	case ScaledNumber:
		return &NumberLiteral{Value: x.Value, Raw: x.Text}
	case int64:
		return &NumberLiteral{Value: float64(x), Raw: strconv.FormatInt(x, 10)}
	case uint64:
		// A BIGINT UNSIGNED value (SET @v = 18446744073709551615) reads
		// back as the literal it was, unsigned: it was a string.
		return &NumberLiteral{Value: float64(x), Raw: strconv.FormatUint(x, 10)}
	case float64:
		return &NumberLiteral{Value: x, Raw: strconv.FormatFloat(x, 'g', -1, 64)}
	case bool:
		return &BooleanLiteral{Value: x}
	default:
		return &StringLiteral{Value: fmt.Sprint(x)}
	}
}

// sessionLiteral is the literal of session function fn's value v,
// marked with the function (StringLiteral.Session, ...).
func sessionLiteral(fn string, v interface{}) Expression {
	switch lit := valueLiteral(v).(type) {
	case *StringLiteral:
		lit.Session = fn
		return lit
	case *NumberLiteral:
		lit.Session = fn
		return lit
	case *NullLiteral:
		lit.Session = fn
		return lit
	default:
		return lit
	}
}

func collateExpr(expr Expression, collation string) Expression {
	return &FunctionCall{Name: CollateFunction, Args: []Expression{expr, &StringLiteral{Value: strings.ToLower(collation)}}}
}

// isWordToken reports whether tok is a keyword spelled as a word, which
// MySQL accepts as a name after a qualifier's dot.
func isWordToken(tok Token) bool {
	if tok.Type == TokenEOF || tok.Type == TokenString || tok.Literal == "" {
		return false
	}
	for i, r := range tok.Literal {
		if r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return LookupKeyword(tok.Literal) == tok.Type
}

// parseTrimFrom parses the keyword forms of TRIM after its "(": the
// result is MYSQL_TRIM(str, remstr, mode). ok is false (nothing consumed)
// for TRIM(str) and TRIM(str, chars).
func (p *Parser) parseTrimFrom() (Expression, bool, error) {
	// A backtrack restores the placeholder counter too: the expression
	// parsed ahead numbered its ?s, and they are parsed again.
	start, startPH := p.pos, p.placeholderCount
	mode := ""
	switch {
	case isKeywordIdentifier(p.current(), "LEADING"), isKeywordIdentifier(p.current(), "TRAILING"), isKeywordIdentifier(p.current(), "BOTH"):
		mode = strings.ToUpper(p.current().Literal)
		p.advance()
	}
	var remstr Expression = &StringLiteral{Value: " "}
	if p.current().Type != TokenFrom {
		e, err := p.parseExpression()
		if err != nil {
			return nil, false, err
		}
		if p.current().Type != TokenFrom {
			if mode != "" {
				return nil, false, fmt.Errorf("expected FROM in TRIM, got %s", p.current().Literal)
			}
			p.keepLookahead(start, e)
			p.pos, p.placeholderCount = start, startPH
			return nil, false, nil
		}
		remstr = e
	}
	p.advance() // FROM
	str, err := p.parseExpression()
	if err != nil {
		return nil, false, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, false, err
	}
	if mode == "" {
		mode = "BOTH"
	}
	return &FunctionCall{Name: "MYSQL_TRIM", Args: []Expression{str, remstr, &StringLiteral{Value: mode}}}, true, nil
}

// parseSubstringFrom parses SUBSTRING(str FROM pos [FOR len]) after its
// "("; ok is false (nothing consumed) for the comma form.
func (p *Parser) parseSubstringFrom(name string) (Expression, bool, error) {
	// A backtrack restores the placeholder counter too (parseTrimFrom).
	start, startPH := p.pos, p.placeholderCount
	str, err := p.parseExpression()
	if err != nil || p.current().Type != TokenFrom {
		if err == nil {
			p.keepLookahead(start, str)
		}
		p.pos, p.placeholderCount = start, startPH
		return nil, false, nil
	}
	p.advance() // FROM
	pos, err := p.parseExpression()
	if err != nil {
		return nil, false, err
	}
	args := []Expression{str, pos}
	if p.current().Type == TokenFor {
		p.advance()
		n, err := p.parseExpression()
		if err != nil {
			return nil, false, err
		}
		args = append(args, n)
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, false, err
	}
	return &FunctionCall{Name: "SUBSTRING", Args: args}, true, nil
}

// operandKeyword reports whether a structural keyword may stand as a
// column name where an operand is expected: MySQL does not reserve END,
// OFFSET, VIEW, BEGIN, COMMIT, ROLLBACK, SAVEPOINT or ESCAPE, and schemas
// name columns so (SELECT start, end FROM ranges).
func operandKeyword(tok Token) bool {
	switch tok.Type {
	case TokenEnd, TokenOffset, TokenView, TokenBegin, TokenCommit, TokenRollback, TokenSavepoint, TokenEscape:
		return true
	}
	// Any other keyword MySQL does not reserve names a column here
	// (SELECT id, full FROM t: FULL only matters before JOIN).
	return !tok.Quoted && tok.Literal != "" && !mysqlReservedWords[strings.ToUpper(tok.Literal)]
}

// typedLiteral parses the string after DATE, TIME or TIMESTAMP as a typed
// literal (DATE '2024-01-01', TIME '10:00:00', TIMESTAMP '2024-01-01
// 10:00:00'; standard SQL and MySQL), tok being the keyword just consumed.
func (p *Parser) typedLiteral(tok Token) (Expression, bool) {
	kind := strings.ToUpper(tok.Literal)
	if (kind != "DATE" && kind != "TIME" && kind != "TIMESTAMP") || tok.Quoted || p.current().Type != TokenString {
		return nil, false
	}
	lit := p.current().Literal
	p.advance()
	if kind == "TIMESTAMP" {
		kind = "DATETIME"
	}
	// The literal's fractional digits are its precision (MySQL keeps
	// TIMESTAMP '... 10:00:00.5' as 10:00:00.5).
	fsp := -1
	if kind != "DATE" {
		if i := strings.LastIndexByte(lit, '.'); i >= 0 {
			n := 0
			for _, r := range lit[i+1:] {
				if r < '0' || r > '9' {
					break
				}
				n++
			}
			if n > 6 {
				n = 6
			}
			fsp = n
		}
	}
	return &CastExpr{Expr: &StringLiteral{Value: lit}, TypeName: kind, Length: fsp, Scale: -1}, true
}

// castTypeNames are the type names CAST and CONVERT take: MySQL's, plus
// the SQL type names the engine also converts to (INTEGER, TEXT, ...).
var castTypeNames = map[string]bool{
	"SIGNED": true, "UNSIGNED": true, "BINARY": true, "CHAR": true, "NCHAR": true,
	"VARCHAR": true, "NVARCHAR": true, "CHARACTER": true, "DATE": true, "DATETIME": true,
	"TIME": true, "TIMESTAMP": true, "YEAR": true, "DECIMAL": true, "NUMERIC": true,
	"DEC": true, "FIXED": true, "DOUBLE": true, "FLOAT": true, "REAL": true, "JSON": true,
	"INT": true, "INTEGER": true, "BIGINT": true, "SMALLINT": true, "TINYINT": true,
	"MEDIUMINT": true, "TEXT": true, "TINYTEXT": true, "MEDIUMTEXT": true, "LONGTEXT": true,
	"BOOLEAN": true, "BOOL": true, "BLOB": true, "VARBINARY": true, "GEOMETRY": true,
	"POINT": true, "LINESTRING": true, "POLYGON": true, "MULTIPOINT": true,
	"MULTILINESTRING": true, "MULTIPOLYGON": true, "GEOMETRYCOLLECTION": true,
}

// noDistinctAggregates are the aggregates MySQL's grammar gives no
// DISTINCT (STD(DISTINCT x) is 1064); ALL they take.
var noDistinctAggregates = map[string]bool{
	"BIT_AND": true, "BIT_OR": true, "BIT_XOR": true,
	"STD": true, "STDDEV": true, "STDDEV_POP": true, "STDDEV_SAMP": true,
	"VARIANCE": true, "VAR_POP": true, "VAR_SAMP": true,
	"JSON_ARRAYAGG": true, "JSON_OBJECTAGG": true,
}
