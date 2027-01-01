package query

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// errIncorrectAllDistinct is MySQL's 1221 for SELECT DISTINCT ALL.
var errIncorrectAllDistinct = errors.New("Incorrect usage of ALL and DISTINCT") //nolint:staticcheck // MySQL's message (1221)

// parseSelect parses a SELECT statement
func (p *Parser) parseSelect() (*SelectStmt, error) {
	p.selectDepth++
	defer func() { p.selectDepth-- }()
	if p.selectDepth > maxSelectNesting {
		return nil, errSelectNesting
	}
	stmt := &SelectStmt{}
	p.advance() // consume SELECT

	// DISTINCT?
	stmt.CalcFoundRows = p.skipSelectModifiers()
	all := false
	if p.match(TokenDistinct) {
		stmt.Distinct = true
	} else if isKeywordIdentifier(p.current(), "DISTINCTROW") && !p.current().Quoted {
		p.advance() // MySQL's synonym of DISTINCT
		stmt.Distinct = true
	} else {
		// ALL is the default SELECT mode; consume it when present.
		all = p.match(TokenAll)
	}
	if p.skipSelectModifiers() {
		stmt.CalcFoundRows = true
	}
	// DISTINCT and ALL together (in either order, modifiers between) are
	// MySQL's 1221.
	if (stmt.Distinct && p.current().Type == TokenAll) || (all && (p.current().Type == TokenDistinct || isKeywordIdentifier(p.current(), "DISTINCTROW") && !p.current().Quoted)) {
		return nil, errIncorrectAllDistinct
	}

	// Column list
	columns, texts, err := p.parseSelectListWithText()
	if err != nil {
		return nil, err
	}
	stmt.Columns = columns
	stmt.ColumnText = texts
	nameCastItems(columns, texts)

	// SELECT ... INTO v[, v] (before FROM or at the end, as in MySQL).
	if p.current().Type == TokenInto {
		p.advance()
		if err := p.parseSelectInto(stmt); err != nil {
			return nil, err
		}
	}

	// FROM
	if p.match(TokenFrom) {
		// MySQL's FROM DUAL names no table: SELECT 1 FROM DUAL is SELECT 1
		// (and INSERT ... SELECT ... FROM DUAL WHERE NOT EXISTS (...) is a
		// common conditional insert).
		if isKeywordIdentifier(p.current(), "DUAL") && !isDualContinuation(p.peek()) {
			p.advance()
		} else if err := p.parseFromAndJoins(stmt); err != nil {
			return nil, err
		}
	}

	// AS OF (temporal queries)
	if p.match(TokenAs) {
		if p.match(TokenOf) {
			temporal, err := p.parseTemporalExpr()
			if err != nil {
				return nil, err
			}
			stmt.AsOf = temporal
		}
	}

	// WHERE
	if p.match(TokenWhere) {
		where, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = where
	}

	// GROUP BY
	if p.match(TokenGroup) {
		if _, err := p.expect(TokenBy); err != nil {
			return nil, err
		}
		groupBy, err := p.parseExpressionList()
		if err != nil {
			return nil, err
		}
		stmt.GroupBy = groupBy
		if p.current().Type == TokenWith && strings.EqualFold(p.peek().Literal, "ROLLUP") {
			p.advance()
			p.advance()
			stmt.Rollup = true
		}
	}

	// HAVING (can appear with or without GROUP BY)
	if p.match(TokenHaving) {
		having, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Having = having
	}

	if err := p.parseOrderLimitOffset(stmt); err != nil {
		return nil, err
	}

	// INTO may also come before the locking clause (SELECT ... INTO @v
	// FOR UPDATE), as in MySQL.
	if p.current().Type == TokenInto && stmt.Into == nil && stmt.Outfile == nil && p.lockingClauseAfterInto() {
		p.advance()
		if err := p.parseSelectInto(stmt); err != nil {
			return nil, err
		}
	}

	if p.current().Type == TokenFor {
		locking, err := p.parseSelectLockingClause()
		if err != nil {
			return nil, err
		}
		stmt.Locking = locking
		if err := lockingTargetError(stmt); err != nil {
			return nil, err
		}
	} else if strings.EqualFold(p.current().Literal, "LOCK") && p.peek().Type == TokenIn {
		// MySQL LOCK IN SHARE MODE, the old spelling of FOR SHARE.
		p.advance()
		p.advance()
		if !strings.EqualFold(p.current().Literal, "SHARE") {
			return nil, fmt.Errorf("expected SHARE MODE after LOCK IN")
		}
		p.advance()
		if !strings.EqualFold(p.current().Literal, "MODE") {
			return nil, fmt.Errorf("expected MODE after LOCK IN SHARE")
		}
		p.advance()
		stmt.Locking = &SelectLockingClause{Mode: "SHARE"}
	}
	if p.current().Type == TokenInto && stmt.Into == nil && stmt.Outfile == nil {
		p.advance()
		if err := p.parseSelectInto(stmt); err != nil {
			return nil, err
		}
	}

	if err := groupFunctionUseError(stmt); err != nil {
		return nil, err
	}
	if err := tooManyTablesError(stmt); err != nil {
		return nil, err
	}
	return stmt, nil
}

// parseSelectInto parses what follows a SELECT's INTO: OUTFILE 'file'
// [CHARACTER SET cs] [FIELDS ...] [LINES ...], DUMPFILE 'file', or
// variables.
// lockingClauseAfterInto reports whether the INTO at the current token is
// followed, after its targets, by FOR UPDATE/SHARE or LOCK IN SHARE MODE.
func (p *Parser) lockingClauseAfterInto() bool {
	for i := p.pos + 1; i < len(p.tokens); i++ {
		switch t := p.tokens[i]; t.Type {
		case TokenFor:
			return true
		case TokenEOF, TokenSemicolon, TokenRParen:
			return false
		default:
			if strings.EqualFold(t.Literal, "LOCK") {
				return true
			}
		}
	}
	return false
}

func (p *Parser) parseSelectInto(stmt *SelectStmt) error {
	if isKeywordIdentifier(p.current(), "OUTFILE") || isKeywordIdentifier(p.current(), "DUMPFILE") {
		out := &OutfileClause{Dump: isKeywordIdentifier(p.current(), "DUMPFILE"), FileFormat: DefaultFileFormat()}
		p.advance()
		file := p.current()
		if file.Type != TokenString {
			return fmt.Errorf("expected a file name after INTO OUTFILE")
		}
		out.File = file.Literal
		p.advance()
		if !out.Dump {
			if isKeywordIdentifier(p.current(), "CHARACTER") {
				p.advance()
				p.advance() // SET
				p.advance() // the character set: files are written as UTF-8
			} else if isKeywordIdentifier(p.current(), "CHARSET") {
				p.advance()
				p.advance()
			}
			if err := p.parseFileFormat(&out.FileFormat); err != nil {
				return err
			}
		}
		stmt.Outfile = out
		return nil
	}
	into, err := p.parseIntoTargets()
	if err != nil {
		return err
	}
	stmt.Into = into
	return nil
}

// skipSelectModifiers consumes MySQL SELECT modifiers that do not change
// the result (SQL_NO_CACHE, HIGH_PRIORITY, STRAIGHT_JOIN, ...) and reports
// whether SQL_CALC_FOUND_ROWS was among them.
func (p *Parser) skipSelectModifiers() (calcFoundRows bool) {
	for p.current().Type == TokenIdentifier && p.peek().Type != TokenComma && p.peek().Type != TokenFrom {
		switch toUpperFast(p.current().Literal) {
		case "SQL_CALC_FOUND_ROWS":
			calcFoundRows = true
			p.advance()
		case "SQL_NO_CACHE", "SQL_CACHE", "HIGH_PRIORITY", "STRAIGHT_JOIN", "SQL_SMALL_RESULT",
			"SQL_BIG_RESULT", "SQL_BUFFER_RESULT":
			p.advance()
		default:
			return calcFoundRows
		}
	}
	return calcFoundRows
}

// skipIndexHints consumes MySQL index hints after a table reference:
// {USE | FORCE | IGNORE} {INDEX | KEY} [FOR {JOIN | ORDER BY | GROUP BY}]
// (names), recorded in ref.IndexHints. The planner chooses indexes
// itself.
func (p *Parser) skipIndexHints(ref *TableRef) error {
	for {
		cur := p.current()
		isHint := cur.Type == TokenUse || cur.Type == TokenIgnore || isKeywordIdentifier(cur, "FORCE")
		if !isHint || (p.peek().Type != TokenIndex && p.peek().Type != TokenKey) {
			return nil
		}
		hint := IndexHintClause{Kind: strings.ToUpper(cur.Literal)}
		p.advance()
		p.advance()
		if p.match(TokenFor) {
			switch {
			case p.match(TokenJoin):
				hint.For = "JOIN"
			case p.current().Type == TokenOrder || p.current().Type == TokenGroup:
				hint.For = strings.ToUpper(p.current().Literal) + " BY"
				p.advance()
				if _, err := p.expect(TokenBy); err != nil {
					return err
				}
			default:
				return fmt.Errorf("expected JOIN, ORDER BY or GROUP BY in index hint")
			}
		}
		if _, err := p.expect(TokenLParen); err != nil {
			return err
		}
		for p.current().Type != TokenRParen {
			if p.current().Type == TokenEOF {
				return fmt.Errorf("unterminated index hint")
			}
			if p.current().Type != TokenComma {
				hint.Names = append(hint.Names, p.current().Literal)
			}
			p.advance()
		}
		p.advance()
		ref.IndexHints = append(ref.IndexHints, hint)
	}
}

func (p *Parser) parseSelectLockingClause() (*SelectLockingClause, error) {
	p.advance() // consume FOR

	locking := &SelectLockingClause{}
	switch {
	case p.match(TokenUpdate):
		locking.Mode = "UPDATE"
	case isKeywordIdentifier(p.current(), "SHARE"):
		p.advance()
		locking.Mode = "SHARE"
	default:
		return nil, fmt.Errorf("expected UPDATE or SHARE after FOR, got %s", p.current().Literal)
	}

	if p.match(TokenOf) {
		targets, err := p.parseSelectLockingTargets()
		if err != nil {
			return nil, err
		}
		locking.Targets = targets
	}

	switch {
	case isKeywordIdentifier(p.current(), "NOWAIT"):
		p.advance()
		locking.WaitPolicy = "NOWAIT"
	case isKeywordIdentifier(p.current(), "SKIP"):
		p.advance()
		if !isKeywordIdentifier(p.current(), "LOCKED") {
			return nil, fmt.Errorf("expected LOCKED after SKIP, got %s", p.current().Literal)
		}
		p.advance()
		locking.WaitPolicy = "SKIP LOCKED"
	case isKeywordIdentifier(p.current(), "WAIT"):
		p.advance()
		wait, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		locking.WaitPolicy = "WAIT"
		locking.WaitValue = wait
	}

	return locking, nil
}

// lockingTargetError refuses a FOR UPDATE/SHARE OF name that is no
// table of the query block (its alias when it has one; MySQL's 3568) or
// that is named twice (3569). Blocks with parenthesized joins are not
// checked.
func lockingTargetError(stmt *SelectStmt) error {
	if stmt.Locking == nil || len(stmt.Locking.Targets) == 0 {
		return nil
	}
	names := map[string]bool{}
	refs := []*TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, r := range refs {
		if r == nil || r.JoinGroup != nil {
			return nil
		}
		name := r.Alias
		if name == "" {
			name = r.Name
		}
		names[name] = true
	}
	seen := map[string]bool{}
	for _, target := range stmt.Locking.Targets {
		name := target
		if i := strings.LastIndexByte(name, '.'); i >= 0 {
			name = name[i+1:]
		}
		if !names[name] {
			return fmt.Errorf("Unresolved table name `%s` in locking clause.", name) //nolint:staticcheck // MySQL's message (3568)
		}
		if seen[name] {
			return fmt.Errorf("Table `%s` appears in multiple locking clauses.", name) //nolint:staticcheck // MySQL's message (3569)
		}
		seen[name] = true
	}
	return nil
}

func (p *Parser) parseSelectLockingTargets() ([]string, error) {
	var targets []string
	for {
		if isSelectLockingClauseBoundary(p.current()) {
			return nil, fmt.Errorf("expected lock target after OF or comma")
		}

		target, err := p.parseSelectLockingTarget()
		if err != nil {
			return nil, err
		}
		targets = append(targets, target)
		if !p.match(TokenComma) {
			break
		}
	}
	return targets, nil
}

func (p *Parser) parseSelectLockingTarget() (string, error) {
	tok := p.current()
	if tok.Type == TokenEOF || tok.Type == TokenSemicolon || tok.Type == TokenComma {
		return "", fmt.Errorf("expected lock target, got %s", tok.Literal)
	}
	name := tok.Literal
	p.advance()
	for p.match(TokenDot) {
		next := p.current()
		if next.Type == TokenEOF || next.Type == TokenSemicolon || next.Type == TokenComma {
			return "", fmt.Errorf("expected identifier after . in lock target")
		}
		name += "." + next.Literal
		p.advance()
	}
	return name, nil
}

func isSelectLockingClauseBoundary(tok Token) bool {
	if tok.Type == TokenEOF || tok.Type == TokenSemicolon ||
		tok.Type == TokenUnion || tok.Type == TokenIntersect || tok.Type == TokenExcept {
		return true
	}
	return isKeywordIdentifier(tok, "NOWAIT") ||
		isKeywordIdentifier(tok, "SKIP") ||
		isKeywordIdentifier(tok, "WAIT")
}

// parseSelectListWithText parses the select list and the result column
// name of each unaliased expression (see SelectStmt.ColumnText).
func (p *Parser) parseSelectListWithText() ([]Expression, []string, error) {
	var columns []Expression
	var texts []string
	recorded := false
	for {
		start := p.pos
		expr, err := p.parseSelectItem()
		if err != nil {
			return nil, nil, err
		}
		markScaledResult(expr)
		columns = append(columns, expr)
		text := p.selectItemText(expr, start, p.pos)
		recorded = recorded || text != ""
		texts = append(texts, text)
		if len(columns) > maxParserListItems {
			return nil, nil, fmt.Errorf("SELECT column count exceeds maximum (%d)", maxParserListItems)
		}
		if !p.match(TokenComma) {
			break
		}
	}
	if !recorded {
		texts = nil
	}
	return columns, texts, nil
}

// selectItemText is the column name MySQL gives the unaliased select item
// expr parsed from tokens [from, to): its text as written (a string
// literal's value), or "" when the item is aliased, a column reference or a
// star, or its tokens do not map to the input.
// introducedHex reports the token at i written as an introduced hex or
// bit literal (_binary X'41', _utf8mb4 0x41).
func (p *Parser) introducedHex(i int) bool {
	if p.input == "" || i >= len(p.tokens) {
		return false
	}
	t := p.tokens[i]
	if t.Introducer == "" || t.End <= t.Pos || t.End > len(p.input) {
		return false
	}
	rest := strings.TrimLeft(p.input[t.Pos+len(t.Introducer):t.End], " \t\r\n")
	if len(rest) < 2 {
		return false
	}
	c0, c1 := rest[0]|0x20, rest[1]|0x20
	return (c0 == 'x' || c0 == 'b') && rest[1] == '\'' || rest[0] == '0' && (c1 == 'x' || c1 == 'b')
}

func (p *Parser) selectItemText(expr Expression, from, to int) string {
	switch e := expr.(type) {
	case *Identifier:
		// A system variable with a quoted name is named as written
		// (@@GLOBAL.`innodb_page_size`); the token holds the bare name.
		if strings.HasPrefix(e.Name, "@@") && to == from+1 && p.input != "" {
			if t := p.tokens[from]; t.End > t.Pos && t.End <= len(p.input) && p.input[t.Pos:t.End] != e.Name {
				return p.input[t.Pos:t.End]
			}
		}
		return ""
	case *AliasExpr, *QualifiedIdentifier, *StarExpr:
		return ""
	case *StringLiteral:
		if to == from+1 && !e.Hex && !p.introducedHex(from) { // X'41' and _binary X'41' are named as written
			return e.Value
		}
		if !e.Hex && to > from+1 && to <= len(p.tokens) && p.adjacentStrings(from, to) {
			return p.tokens[from].Literal // 'a' 'b' is named a, as MySQL names it
		}
	}
	if p.input == "" || to <= from || to > len(p.tokens) {
		return ""
	}
	prev := -1
	for i := from; i < to; i++ {
		t := p.tokens[i]
		if t.End == 0 || t.Pos < prev || t.End > len(p.input) {
			return ""
		}
		prev = t.End
	}
	text := strings.TrimSpace(itemTextWithoutExecMarkers(p.input, p.tokens[from:to]))
	if len(text) > 256 { // MySQL's limit on a column name
		cut := 256
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut--
		}
		text = text[:cut]
	}
	return text
}

// itemTextWithoutExecMarkers is the input text of tokens (in order, from
// one input) as MySQL names a select item: executable comment markers
// between them dropped (1 /*!80000+1*/ is "1 +1"), and an executable
// comment for a newer version dropped whole, as MySQL's lexer leaves them
// out of the text it names items from; other comments stay.
func itemTextWithoutExecMarkers(input string, tokens []Token) string {
	first, last := tokens[0], tokens[len(tokens)-1]
	whole := input[first.Pos:last.End]
	if !strings.Contains(whole, "/*!") && !strings.Contains(whole, "*/") {
		return whole
	}
	var b strings.Builder
	b.Grow(len(whole))
	for i, t := range tokens {
		if i > 0 {
			b.WriteString(withoutExecMarkers(input[tokens[i-1].End:t.Pos]))
		}
		b.WriteString(input[t.Pos:t.End])
	}
	return b.String()
}

// withoutExecMarkers drops executable comment markers from gap, the text
// between two tokens: whitespace and comments only.
func withoutExecMarkers(gap string) string {
	if !strings.Contains(gap, "/*!") && !strings.Contains(gap, "*/") {
		return gap
	}
	var b strings.Builder
	for i := 0; i < len(gap); {
		switch {
		case strings.HasPrefix(gap[i:], "/*!"):
			i += 3
			if version, ok := versionCommentNumber(gap[i:]); ok {
				i += 5
				if version > MySQLVersionID {
					end := strings.Index(gap[i:], "*/")
					if end < 0 {
						return b.String()
					}
					i += end + 2
				}
			}
		case strings.HasPrefix(gap[i:], "/*"):
			end := strings.Index(gap[i+2:], "*/")
			if end < 0 {
				b.WriteString(gap[i:])
				return b.String()
			}
			b.WriteString(gap[i : i+2+end+2])
			i += 2 + end + 2
		case strings.HasPrefix(gap[i:], "*/"):
			i += 2 // the end of an executable comment
		case gap[i] == '#' || IsDashComment(gap, i):
			end := strings.IndexByte(gap[i:], '\n')
			if end < 0 {
				b.WriteString(gap[i:])
				return b.String()
			}
			b.WriteString(gap[i : i+end+1])
			i += end + 1
		default:
			b.WriteByte(gap[i])
			i++
		}
	}
	return b.String()
}

// parseSelectItem parses a single SELECT item
func (p *Parser) parseSelectItem() (Expression, error) {
	start := p.current()
	startPos := p.pos
	expr, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	// A substituted session variable keeps its name as the column name.
	if p.variables != nil && p.pos == startPos+1 && strings.HasPrefix(start.Literal, "@") {
		if _, isIdent := expr.(*Identifier); !isIdent && p.current().Type != TokenAs &&
			p.current().Type != TokenIdentifier {
			name := start.Literal
			if start.End > start.Pos && start.End <= len(p.input) {
				name = p.input[start.Pos:start.End] // as written: @@`autocommit`
			}
			expr = &AliasExpr{Expr: expr, Alias: name}
		}
	}

	// AS alias?
	// MySQL also takes a string as the alias (AS 'name', Rails writes it).
	if p.match(TokenAs) {
		if p.current().Type == TokenString {
			alias := p.current()
			p.advance()
			return &AliasExpr{Expr: expr, Alias: alias.Literal}, nil
		}
		alias, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		expr = &AliasExpr{Expr: expr, Alias: alias.Literal}
	} else if _, literal := expr.(*StringLiteral); p.current().Type == TokenString && !literal {
		// SELECT 3 'three' (after a string literal, MySQL joins the two).
		alias := p.current()
		p.advance()
		expr = &AliasExpr{Expr: expr, Alias: alias.Literal}
	} else if (p.current().Type == TokenIdentifier || nonReservedKeyword(p.current())) && !isStructuralKeyword(p.current().Type) {
		// Implicit alias (no AS keyword): SELECT expr alias.
		// Identifiers have their own token type, so SQL keywords that legitimately
		// follow a select item (FROM, comma, etc.) are never matched here. A
		// keyword MySQL does not reserve is an alias too: Mautic's segment
		// counts are `SELECT count(id) count, max(id) maxId ...`.
		alias := p.current()
		p.advance()
		expr = &AliasExpr{Expr: expr, Alias: alias.Literal}
	}

	return expr, nil
}

// keywordTableAlias reports whether the current token is a keyword MySQL
// does not reserve that names a table without AS (`FROM leads count`,
// `(SELECT ...) date`), as MySQL takes it; keywords that may follow a
// table reference here (RETURNING, the clause keywords) are not.
func (p *Parser) keywordTableAlias() bool {
	tok := p.current()
	return nonReservedKeyword(tok) && !isStructuralKeyword(tok.Type) && tok.Type != TokenReturning
}

// parseDerivedWith parses `WITH ... SELECT` as a derived table's body,
// `FROM (WITH c AS (...) SELECT ...) x`: CTEs run only as top-level
// statements, so non-recursive ones are inlined as derived tables
// (inlineCTEs). WITH RECURSIVE is returned as the statement, which the
// derived table runs through the CTE executor (TableRef.SubqueryStmt).
func (p *Parser) parseDerivedWith() (*SelectStmt, *SelectStmtWithCTE, error) {
	st, err := p.parseWith()
	if err != nil {
		return nil, nil, err
	}
	with, ok := st.(*SelectStmtWithCTE)
	if !ok || with.Select == nil {
		return nil, nil, fmt.Errorf("expected SELECT after WITH in a derived table")
	}
	if with.IsRecursive {
		return nil, with, nil
	}
	if err := inlineCTEs(with.Select, with.CTEs); err != nil {
		return nil, nil, err
	}
	return with.Select, nil, nil
}

// parseTableRef parses a table reference (table name or derived table subquery)
// MySQLSystemTables are the mysql schema tables the catalog serves.
var MySQLSystemTables = map[string]bool{"user": true, "db": true, "tables_priv": true, "columns_priv": true, "procs_priv": true}

func (p *Parser) parseTableRef() (*TableRef, error) {
	// LATERAL (SELECT ...) [AS] alias
	if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "LATERAL") && p.peek().Type == TokenLParen {
		p.advance()
		ref, err := p.parseTableRef()
		if err != nil {
			return nil, err
		}
		if ref.Subquery == nil {
			return nil, fmt.Errorf("LATERAL requires a derived table (SELECT ...)")
		}
		ref.Lateral = true
		return ref, nil
	}
	// Check for derived table: (SELECT ...) [AS] alias
	if p.current().Type == TokenLParen {
		p.advance() // consume '('
		if p.current().Type == TokenSelect || (p.isParenthesizedQuery() && !p.joinGroupOfDerived()) || p.current().Type == TokenWith ||
			p.current().Type == TokenValues || p.current().Type == TokenTable {
			// Parse the subquery; FROM ((SELECT ...) UNION (SELECT ...)) t
			// starts with a parenthesized query.
			var subSelect *SelectStmt
			var recursive *SelectStmtWithCTE
			var err error
			switch {
			case p.current().Type == TokenValues:
				subSelect, err = p.parseValuesStatement()
			case p.current().Type == TokenTable:
				subSelect, err = p.parseTableStatement()
			case p.current().Type == TokenSelect:
				subSelect, err = p.parseSelect()
			case p.current().Type == TokenWith:
				subSelect, recursive, err = p.parseDerivedWith()
			default:
				subSelect, err = p.parseParenthesizedQuery()
			}
			if err != nil {
				return nil, fmt.Errorf("error parsing derived table subquery: %w", err)
			}
			// Check for UNION/INTERSECT/EXCEPT inside derived table
			var ref *TableRef
			if recursive != nil {
				ref = &TableRef{SubqueryStmt: recursive}
			} else if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
				unionStmt, err := p.parseSetOp(subSelect)
				if err != nil {
					return nil, fmt.Errorf("error parsing UNION in derived table: %w", err)
				}
				ref = &TableRef{SubqueryStmt: unionStmt}
			} else {
				ref = &TableRef{Subquery: subSelect}
			}
			// Expect closing paren
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, fmt.Errorf("expected ')' after derived table subquery")
			}
			// Parse alias. If the query omits one, generate an internal name so
			// execution paths that materialize derived tables can still address it.
			if p.match(TokenAs) {
				alias, err := p.expect(TokenIdentifier)
				if err != nil {
					return nil, fmt.Errorf("derived table requires an alias")
				}
				ref.Alias = alias.Literal
				ref.Name = alias.Literal
			} else if p.current().Type == TokenIdentifier || p.keywordTableAlias() {
				ref.Alias = p.current().Literal
				ref.Name = p.current().Literal
				p.advance()
			} else {
				ref.Alias = p.nextDerivedTableAlias()
				ref.Name = ref.Alias
			}
			// A derived column list, (SELECT ...) AS t (a, b), names the
			// derived table's columns (MySQL 8.0, standard SQL).
			if p.current().Type == TokenLParen && ref.Alias != "" {
				names, err := p.parseColumnNameList()
				if err != nil {
					return nil, err
				}
				var q Statement = ref.Subquery
				if ref.SubqueryStmt != nil {
					q = ref.SubqueryStmt
				}
				if err := renameQueryColumns(q, names); err != nil {
					return nil, err
				}
			}
			return ref, nil
		}
		// A parenthesized join, JOIN (a JOIN b ON ...) ON ..., as ORMs
		// write nested includes (Sequelize belongsToMany).
		if p.current().Type != TokenWith {
			p.depth++
			if p.depth > maxParserDepth {
				return nil, fmt.Errorf("FROM clause nesting exceeds maximum depth (%d)", maxParserDepth)
			}
			group := &SelectStmt{Columns: []Expression{&StarExpr{}}}
			err := p.parseFromAndJoins(group)
			p.depth--
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, fmt.Errorf("expected ) after a parenthesized join")
			}
			name := p.nextDerivedTableAlias()
			if len(group.Joins) == 0 {
				// (t) or (t AS a): just the table.
				return group.From, nil
			}
			return &TableRef{Name: name, Alias: name, JoinGroup: group}, nil
		}
		return nil, fmt.Errorf("expected SELECT after '(' in FROM clause")
	}

	tok, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(tok.Literal, "JSON_TABLE") && p.current().Type == TokenLParen {
		jt, err := p.parseJSONTable()
		if err != nil {
			return nil, err
		}
		ref := &TableRef{Name: p.nextDerivedTableAlias(), JSONTable: jt}
		p.match(TokenAs)
		if p.current().Type != TokenIdentifier {
			return nil, fmt.Errorf("every JSON_TABLE must have an alias")
		}
		ref.Alias = p.current().Literal
		p.advance()
		return ref, nil
	}

	ref := &TableRef{Name: tok.Literal}
	// schema.table: the engine has one database, so a schema qualifier is
	// dropped, except information_schema whose tables are served by name.
	if p.current().Type == TokenDot && p.peek().Literal != "" && p.peek().Type != TokenEOF {
		p.advance()
		table := p.current()
		p.advance()
		if strings.EqualFold(tok.Literal, "information_schema") {
			ref.Name = "information_schema." + strings.ToLower(table.Literal)
			ref.Alias = strings.ToLower(table.Literal)
		} else if strings.EqualFold(tok.Literal, "mysql") && MySQLSystemTables[strings.ToLower(table.Literal)] {
			// mysql.user and the privilege tables list the server's
			// accounts and grants (installers check whether their user
			// exists there); see catalog_mysql_user.go.
			ref.Name = "mysql." + strings.ToLower(table.Literal)
			ref.Alias = strings.ToLower(table.Literal)
		} else {
			ref.Name = table.Literal
		}
	}
	if ref.Partitions, err = p.parsePartitionSelection(); err != nil {
		return nil, err
	}

	if err := p.skipIndexHints(ref); err != nil {
		return nil, err
	}
	// Alias?
	// An implicit alias is never an unquoted reserved word: FROM a
	// STRAIGHT_JOIN b took STRAIGHT_JOIN as a's alias (MediaWiki).
	if (p.current().Type == TokenIdentifier || p.keywordTableAlias()) && !isTableIndexHintStart(p.current()) &&
		(p.current().Quoted || !mysqlReservedWords[strings.ToUpper(p.current().Literal)]) &&
		!(isKeywordIdentifier(p.current(), "FORCE") && (p.peek().Type == TokenIndex || p.peek().Type == TokenKey)) {
		ref.Alias = p.current().Literal
		p.advance()
	} else if p.current().Type == TokenAs {
		// Check if this is AS OF (temporal) or AS alias
		// Look ahead: if next token is OF, this is AS OF, not alias
		if p.peek().Type == TokenOf {
			// This is AS OF, don't consume AS here - it will be handled by parseSelect
			return ref, nil
		}
		// This is AS alias
		p.advance() // consume AS
		alias, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		ref.Alias = alias.Literal
	}

	if err := p.parseTableIndexHint(ref); err != nil {
		return nil, err
	}
	if err := p.skipIndexHints(ref); err != nil {
		return nil, err
	}

	return ref, nil
}

// showLimitNumber reads a non-negative integer of SHOW ... LIMIT.
func (p *Parser) showLimitNumber() (int, error) {
	tok := p.current()
	n, err := strconv.Atoi(tok.Literal)
	if tok.Type != TokenNumber || err != nil || n < 0 {
		return 0, fmt.Errorf("expected a number in LIMIT, got %s", tok.Literal)
	}
	p.advance()
	return n, nil
}

// parsePartitionSelection parses MySQL's partition selection after a
// table name, PARTITION (p1, p2), returning nil when there is none.
func (p *Parser) parsePartitionSelection() ([]string, error) {
	if p.current().Type != TokenPartition || p.peek().Type != TokenLParen {
		return nil, nil
	}
	p.advance()
	p.advance()
	names, err := p.parseIdentifierList()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return names, nil
}

// isDualContinuation reports whether tok after FROM DUAL makes DUAL an
// ordinary table reference (a join, alias or list).
func isDualContinuation(tok Token) bool {
	switch tok.Type {
	case TokenComma, TokenDot, TokenJoin, TokenInner, TokenLeft, TokenRight, TokenCross, TokenAs, TokenIdentifier:
		return true
	}
	return false
}

// parseSubquerySelect parses the SELECT of an expression subquery (scalar,
// IN, EXISTS, ANY/ALL). A set operation (UNION, INTERSECT, EXCEPT) becomes
// SELECT * FROM (<set operation>), since subqueries are SelectStmts.
func (p *Parser) parseSubquerySelect() (*SelectStmt, error) {
	if p.current().Type == TokenWith {
		// (WITH c AS (...) SELECT ...): its CTEs inlined, or a recursive
		// WITH run as a derived table, SELECT * FROM (WITH RECURSIVE ...).
		sel, with, err := p.parseDerivedWith()
		if err != nil || with == nil {
			return sel, err
		}
		alias := p.nextDerivedTableAlias()
		return &SelectStmt{
			Columns: []Expression{&StarExpr{}},
			From:    &TableRef{Name: alias, Alias: alias, SubqueryStmt: with},
		}, nil
	}
	sel, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	return p.wrapSetOpSource(sel)
}

// wrapSetOpSource returns sel, or when a set operation follows it (an
// INSERT source `SELECT ... UNION SELECT ...`), the set operation as
// SELECT * FROM (set operation).
func (p *Parser) wrapSetOpSource(sel *SelectStmt) (*SelectStmt, error) {
	switch p.current().Type {
	case TokenUnion, TokenIntersect, TokenExcept:
	default:
		return sel, nil
	}
	setOp, err := p.parseSetOp(sel)
	if err != nil {
		return nil, err
	}
	alias := p.nextDerivedTableAlias()
	return &SelectStmt{
		Columns: []Expression{&StarExpr{}},
		From:    &TableRef{Name: alias, Alias: alias, SubqueryStmt: setOp},
	}, nil
}

func (p *Parser) nextDerivedTableAlias() string {
	p.derivedAliasCount++
	return fmt.Sprintf("__derived_%d", p.derivedAliasCount)
}

func isTableIndexHintStart(tok Token) bool {
	return isKeywordIdentifier(tok, "INDEXED") || tok.Type == TokenNot
}

func (p *Parser) parseTableIndexHint(ref *TableRef) error {
	switch {
	case isKeywordIdentifier(p.current(), "INDEXED"):
		p.advance()
		if _, err := p.expect(TokenBy); err != nil {
			return err
		}
		idx := p.current()
		if idx.Type == TokenEOF || idx.Type == TokenSemicolon || idx.Type == TokenComma {
			return fmt.Errorf("expected index name after INDEXED BY")
		}
		ref.IndexHint = idx.Literal
		p.advance()
	case p.current().Type == TokenNot:
		p.advance()
		if !isKeywordIdentifier(p.current(), "INDEXED") {
			return fmt.Errorf("expected INDEXED after NOT in table reference, got %s", p.current().Literal)
		}
		p.advance()
		ref.NotIndexed = true
		ref.IndexHint = ""
	}
	return nil
}

// parseJoin parses a JOIN clause
func (p *Parser) parseJoin() (*JoinClause, error) {
	join := &JoinClause{}
	p.parseJoinType(join)

	table, err := p.parseTableRef()
	if err != nil {
		return nil, err
	}
	join.Table = table

	if err := p.parseJoinCondition(join); err != nil {
		return nil, err
	}
	return join, nil
}

func (p *Parser) parseJoinType(join *JoinClause) {
	if isKeywordIdentifier(p.current(), "STRAIGHT_JOIN") {
		// MySQL's join-order hint: an inner join.
		join.Type = TokenInner
		p.advance()
		return
	}
	switch p.current().Type {
	case TokenInner:
		join.Type = TokenInner
		p.advance()
		_, _ = p.strictExpect(TokenJoin)
	case TokenLeft:
		join.Type = TokenLeft
		p.advance()
		_ = p.match(TokenOuter)
		_, _ = p.strictExpect(TokenJoin)
	case TokenRight:
		join.Type = TokenRight
		p.advance()
		_ = p.match(TokenOuter)
		_, _ = p.strictExpect(TokenJoin)
	case TokenFull:
		join.Type = TokenFull
		p.advance()
		_ = p.match(TokenOuter)
		_, _ = p.strictExpect(TokenJoin)
	case TokenOuter:
		p.advance()
		join.Type = TokenFull
		_, _ = p.strictExpect(TokenJoin)
	case TokenCross:
		join.Type = TokenCross
		p.advance()
		_, _ = p.strictExpect(TokenJoin)
	case TokenNatural:
		join.Natural = true
		p.advance()
		// strictExpect only after sub-type parse so strict mode rejects
		// "NATURAL INNER b" where b is not the JOIN token.
		p.parseNaturalJoinType(join)
		_, _ = p.strictExpect(TokenJoin)
	case TokenJoin:
		join.Type = TokenJoin
		p.advance()
	}
}

func (p *Parser) parseNaturalJoinType(join *JoinClause) {
	switch p.current().Type {
	case TokenInner:
		join.Type = TokenInner
		p.advance()
	case TokenLeft:
		join.Type = TokenLeft
		p.advance()
		_ = p.match(TokenOuter)
	case TokenRight:
		join.Type = TokenRight
		p.advance()
		_ = p.match(TokenOuter)
	case TokenFull:
		join.Type = TokenFull
		p.advance()
		_ = p.match(TokenOuter)
	default:
		join.Type = TokenInner
	}
}

func (p *Parser) parseJoinCondition(join *JoinClause) error {
	if join.Type == TokenCross && p.current().Type == TokenUsing {
		join.Type = TokenInner // MySQL's CROSS JOIN is an inner join: USING is allowed
	}
	switch {
	case join.Type == TokenCross:
		if p.current().Type == TokenOn {
			p.advance()
			cond, err := p.parseExpression()
			if err != nil {
				return err
			}
			join.Condition = cond
		}
	case p.current().Type == TokenUsing:
		p.advance()
		if _, err := p.expect(TokenLParen); err != nil {
			return err
		}
		columns, err := p.parseIdentifierList()
		if err != nil {
			return fmt.Errorf("USING clause: %w", err)
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return err
		}
		join.Using = columns
	case join.Natural:
		// NATURAL: condition from common columns; optionally accept ON / USING.
		if p.current().Type == TokenOn {
			p.advance()
			cond, err := p.parseExpression()
			if err != nil {
				return err
			}
			join.Condition = cond
		}
	default:
		if (join.Type == TokenInner || join.Type == TokenJoin) && p.current().Type != TokenOn {
			// MySQL: [INNER] JOIN without a condition is a cross join.
			join.Type = TokenCross
			return nil
		}
		if _, err := p.expect(TokenOn); err != nil {
			return err
		}
		cond, err := p.parseExpression()
		if err != nil {
			return err
		}
		join.Condition = cond
	}
	return nil
}

// parseFromAndJoins parses FROM table references, comma-separated cross joins,
// and explicit JOIN clauses into stmt.From and stmt.Joins.
func (p *Parser) parseFromAndJoins(stmt *SelectStmt) error {
	if p.current().Type == TokenLParen && p.peek().Type != TokenSelect && p.peek().Type != TokenWith &&
		!p.derivedQueryAhead() {
		// A parenthesized join, FROM ((a JOIN b ON ...) LEFT JOIN c ON ...),
		// as MySQL writes view definitions: the groups nest to the left,
		// so they flatten into the join list in order.
		p.depth++
		if p.depth > maxParserDepth {
			return fmt.Errorf("FROM clause nesting exceeds maximum depth (%d)", maxParserDepth)
		}
		p.advance()
		err := p.parseFromAndJoins(stmt)
		p.depth--
		if err != nil {
			return err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return fmt.Errorf("expected ) after a parenthesized join")
		}
	} else {
		table, err := p.parseTableRef()
		if err != nil {
			return err
		}
		stmt.From = table
	}

	// Comma joins and JOINs in any order: FROM a JOIN b ON ..., c is
	// (a JOIN b) CROSS JOIN c.
	for {
		switch {
		case p.match(TokenComma):
			crossTable, err := p.parseTableRef()
			if err != nil {
				return err
			}
			stmt.Joins = append(stmt.Joins, &JoinClause{
				Type:  TokenCross,
				Table: crossTable,
				Comma: true,
			})
		case p.isJoin():
			join, err := p.parseJoin()
			if err != nil {
				return err
			}
			stmt.Joins = append(stmt.Joins, join)
		default:
			if err := uniqueTableNames(stmt); err != nil {
				return err
			}
			groupCommaOperands(stmt)
			return nil
		}
	}
}

// uniqueTableNames refuses a FROM clause naming two tables or views alike
// (alias, else name; case-sensitive, as MySQL on Linux): FROM t, t or t JOIN t was a cartesian product whose
// t.col references read one side only, where MySQL fails with 1066.
func uniqueTableNames(stmt *SelectStmt) error {
	if len(stmt.Joins) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(stmt.Joins)+1)
	derived := map[string]bool{}
	check := func(ref *TableRef) error {
		if ref != nil && (ref.Subquery != nil || ref.SubqueryStmt != nil) && ref.JoinGroup == nil && ref.Alias != "" {
			// MySQL accepts a derived table named like a table, not two
			// derived tables of one name.
			if derived[ref.Alias] {
				return fmt.Errorf("Not unique table/alias: '%s'", ref.Alias) //nolint:staticcheck // MySQL's message (1066)
			}
			derived[ref.Alias] = true
			return nil
		}
		if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil || ref.JSONTable != nil {
			return nil // MySQL accepts a derived table named like a table
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		if name == "" {
			return nil
		}
		if seen[name] {
			return fmt.Errorf("Not unique table/alias: '%s'", name) //nolint:staticcheck // MySQL's message (1066)
		}
		seen[name] = true
		return nil
	}
	if err := check(stmt.From); err != nil {
		return err
	}
	for _, j := range stmt.Joins {
		if j != nil {
			if err := check(j.Table); err != nil {
				return err
			}
		}
	}
	return nil
}

// groupCommaOperands applies MySQL's precedence of the comma operator,
// lower than JOIN's: FROM a, b RIGHT JOIN c ON ... is a CROSS JOIN
// (b RIGHT JOIN c), so the rows of c that b does not match are paired with
// every row of a. The joins after a comma were applied to the whole cross
// product, and those rows got NULLs for a's columns. A comma operand whose
// joins include a RIGHT or FULL join becomes a join group; for INNER and
// LEFT joins the order gives the same rows.
func groupCommaOperands(stmt *SelectStmt) {
	for i := 0; i < len(stmt.Joins); i++ {
		comma := stmt.Joins[i]
		if !comma.Comma {
			continue
		}
		end := i + 1
		for end < len(stmt.Joins) && !stmt.Joins[end].Comma {
			end++
		}
		outer := false
		for _, j := range stmt.Joins[i+1 : end] {
			if (j.Type == TokenRight || j.Type == TokenFull) && !j.Natural && len(j.Using) == 0 {
				outer = true
			}
		}
		if !outer {
			continue
		}
		group := &SelectStmt{
			Columns: []Expression{&StarExpr{}},
			From:    comma.Table,
			Joins:   append([]*JoinClause(nil), stmt.Joins[i+1:end]...),
		}
		comma.Table = &TableRef{Name: "__comma_group_" + strconv.Itoa(i), Alias: "__comma_group_" + strconv.Itoa(i), JoinGroup: group}
		stmt.Joins = append(stmt.Joins[:i+1], stmt.Joins[end:]...)
	}
}

// parseWindowExpr parses the OVER (...) clause for window functions
func (p *Parser) parseWindowExpr(funcName string, args []Expression, filter Expression) (Expression, error) {
	p.advance() // consume OVER

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	windowExpr := &WindowExpr{
		Function: funcName,
		Args:     args,
		Filter:   filter,
	}

	// Parse PARTITION BY clause (optional)
	if p.current().Type == TokenPartition {
		p.advance() // consume PARTITION
		if _, err := p.expect(TokenBy); err != nil {
			return nil, err
		}
		for {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, fmt.Errorf("failed to parse PARTITION BY expression: %w", err)
			}
			windowExpr.PartitionBy = append(windowExpr.PartitionBy, expr)
			if len(windowExpr.PartitionBy) > maxParserListItems {
				return nil, fmt.Errorf("PARTITION BY expression count exceeds maximum (%d)", maxParserListItems)
			}
			if !p.match(TokenComma) {
				break
			}
		}
	}

	// Parse ORDER BY clause (optional)
	if p.current().Type == TokenOrder {
		p.advance() // consume ORDER
		if _, err := p.expect(TokenBy); err != nil {
			return nil, err
		}
		for {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, fmt.Errorf("failed to parse window ORDER BY expression: %w", err)
			}
			orderBy := &OrderByExpr{Expr: expr, Desc: false}
			if p.current().Type == TokenDesc {
				orderBy.Desc = true
				p.advance()
			} else if p.current().Type == TokenAsc {
				p.advance()
			}
			// Optional NULLS FIRST / NULLS LAST (NULLS/FIRST/LAST are non-keyword
			// identifiers in this lexer), mirroring the general ORDER BY tail.
			if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "NULLS") {
				p.advance() // consume NULLS
				switch {
				case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "FIRST"):
					p.advance()
					orderBy.NullsFirst = true
					orderBy.NullsSpecified = true
				case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "LAST"):
					p.advance()
					orderBy.NullsFirst = false
					orderBy.NullsSpecified = true
				default:
					return nil, fmt.Errorf("expected FIRST or LAST after NULLS, got %s", p.current().Literal)
				}
			}
			windowExpr.OrderBy = append(windowExpr.OrderBy, orderBy)
			if len(windowExpr.OrderBy) > maxParserListItems {
				return nil, fmt.Errorf("window ORDER BY expression count exceeds maximum (%d)", maxParserListItems)
			}
			if !p.match(TokenComma) {
				break
			}
		}
	}

	if !p.current().Quoted && strings.EqualFold(p.current().Literal, "GROUPS") {
		return nil, notSupportedYet("GROUPS") // MySQL parses GROUPS frames, runs none
	}
	// Parse optional window frame clause (ROWS/RANGE ...)
	if p.current().Type == TokenRows || p.current().Type == TokenRange {
		frame, err := p.parseWindowFrame()
		if err != nil {
			return nil, err
		}
		windowExpr.Frame = frame
		if err := frameBoundsError(frame); err != nil {
			return nil, err
		}
		if frame.Mode == "ROWS" && (frameFractional(frame.Start) || frameFractional(frame.End)) {
			return nil, fmt.Errorf("Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type") //nolint:staticcheck // MySQL's message (3586)
		}
		if frame.Mode == "RANGE" && len(windowExpr.OrderBy) != 1 && (frameHasOffset(frame.Start) || frameHasOffset(frame.End)) {
			return nil, fmt.Errorf("RANGE frame with <n> PRECEDING/FOLLOWING requires exactly one ORDER BY expression")
		}
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	return windowExpr, nil
}

// frameBoundsError is MySQL's check of a frame's bounds: 3584 for a
// start at UNBOUNDED FOLLOWING, 3585 for an end at UNBOUNDED PRECEDING
// and 3586 for an end before the start's side (CURRENT ROW AND 1
// PRECEDING); two offsets on one side may cross (an empty frame).
func frameBoundsError(f *WindowFrame) error {
	if f.Start == nil || f.End == nil {
		return nil
	}
	if f.Start.Type == "UNBOUNDED_FOLLOWING" {
		return fmt.Errorf("Window '<unnamed window>': frame start cannot be UNBOUNDED FOLLOWING.") //nolint:staticcheck // MySQL's message (3584)
	}
	if f.End.Type == "UNBOUNDED_PRECEDING" {
		return fmt.Errorf("Window '<unnamed window>': frame end cannot be UNBOUNDED PRECEDING.") //nolint:staticcheck // MySQL's message (3585)
	}
	side := map[string]int{"UNBOUNDED_PRECEDING": 0, "PRECEDING": 1, "CURRENT_ROW": 2, "FOLLOWING": 3, "UNBOUNDED_FOLLOWING": 4}
	s, e := side[f.Start.Type], side[f.End.Type]
	if e < s {
		return fmt.Errorf("Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type") //nolint:staticcheck // MySQL's message (3586)
	}
	return nil
}

func frameFractional(b *WindowFrameBound) bool {
	return b != nil && b.Fraction != 0
}

func frameHasOffset(b *WindowFrameBound) bool {
	return b != nil && (b.Type == "PRECEDING" || b.Type == "FOLLOWING")
}

// parseWindowFrame parses ROWS|RANGE [BETWEEN] <bound> [AND <bound>].
func (p *Parser) parseWindowFrame() (*WindowFrame, error) {
	frame := &WindowFrame{}
	if p.current().Type == TokenRange {
		frame.Mode = "RANGE"
	} else {
		frame.Mode = "ROWS"
	}
	p.advance() // consume ROWS/RANGE

	if p.match(TokenBetween) {
		start, err := p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		frame.Start = start
		if _, err := p.expect(TokenAnd); err != nil {
			return nil, err
		}
		end, err := p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		frame.End = end
	} else {
		// Single bound form: "ROWS <bound>" means start..CURRENT ROW; a
		// FOLLOWING start is a syntax error in MySQL's grammar.
		boundPos := p.pos
		start, err := p.parseWindowFrameBound()
		if err != nil {
			return nil, err
		}
		if start.Type == "FOLLOWING" || start.Type == "UNBOUNDED_FOLLOWING" {
			at := p.pos - 1
			if at < boundPos {
				at = boundPos
			}
			return nil, syntaxErrorAt(fmt.Errorf("syntax error: a frame of one bound cannot start FOLLOWING"), p.input, p.tokens[at])
		}
		frame.Start = start
		frame.End = &WindowFrameBound{Type: "CURRENT_ROW"}
	}
	return frame, nil
}

// parseWindowFrameBound parses one frame bound: UNBOUNDED PRECEDING|FOLLOWING,
// CURRENT ROW, or <n> PRECEDING|FOLLOWING.
func (p *Parser) parseWindowFrameBound() (*WindowFrameBound, error) {
	switch {
	case p.match(TokenUnbounded):
		if p.match(TokenPreceding) {
			return &WindowFrameBound{Type: "UNBOUNDED_PRECEDING"}, nil
		}
		if p.match(TokenFollowing) {
			return &WindowFrameBound{Type: "UNBOUNDED_FOLLOWING"}, nil
		}
		return nil, fmt.Errorf("expected PRECEDING or FOLLOWING after UNBOUNDED")
	case p.match(TokenCurrent):
		if _, err := p.expect(TokenRow); err != nil {
			return nil, err
		}
		return &WindowFrameBound{Type: "CURRENT_ROW"}, nil
	case p.current().Type == TokenNumber:
		// A RANGE offset may be any number (RANGE 1.5 PRECEDING); ROWS
		// offsets must be integers (checked in parseWindowFrame).
		var fraction float64
		offset, err := strconv.Atoi(p.current().Literal)
		if err != nil {
			f, ferr := strconv.ParseFloat(p.current().Literal, 64)
			if ferr != nil || f < 0 || math.IsInf(f, 0) {
				return nil, fmt.Errorf("invalid frame offset: %s", p.current().Literal)
			}
			if f == math.Trunc(f) && f < 1<<53 {
				offset = int(f)
			} else {
				fraction = f
			}
		}
		p.advance()
		if p.match(TokenPreceding) {
			return &WindowFrameBound{Type: "PRECEDING", Offset: offset, Fraction: fraction}, nil
		}
		if p.match(TokenFollowing) {
			return &WindowFrameBound{Type: "FOLLOWING", Offset: offset, Fraction: fraction}, nil
		}
		return nil, fmt.Errorf("expected PRECEDING or FOLLOWING after frame offset")
	case p.current().Type == TokenQuestion:
		// ? PRECEDING|FOLLOWING: the offset is a prepared statement's argument.
		ph := &PlaceholderExpr{Index: p.placeholderCount}
		p.placeholderCount++
		p.advance()
		if p.match(TokenPreceding) {
			return &WindowFrameBound{Type: "PRECEDING", Param: ph}, nil
		}
		if p.match(TokenFollowing) {
			return &WindowFrameBound{Type: "FOLLOWING", Param: ph}, nil
		}
		return nil, fmt.Errorf("expected PRECEDING or FOLLOWING after frame offset")
	case strings.EqualFold(p.current().Literal, "INTERVAL") && p.current().Type != TokenString:
		// RANGE BETWEEN INTERVAL n unit PRECEDING ... over a temporal key.
		p.advance()
		if p.current().Type == TokenMinus && p.peek().Type == TokenNumber {
			return nil, fmt.Errorf("Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type") //nolint:staticcheck // MySQL's message (3586)
		}
		lit := p.current()
		if lit.Type != TokenNumber && lit.Type != TokenString {
			return nil, fmt.Errorf("expected a number after INTERVAL in a window frame")
		}
		p.advance()
		unit := strings.ToUpper(p.current().Literal)
		var offset int
		if IsCompoundIntervalUnit(unit) {
			// INTERVAL '1 1' DAY_HOUR: a compound amount is a number of
			// months (YEAR_MONTH) or of microseconds.
			months, micros, ok := compoundInterval(lit.Literal, unit)
			if !ok || months < 0 || micros < 0 {
				return nil, fmt.Errorf("invalid frame interval: %s", lit.Literal)
			}
			if unit == "YEAR_MONTH" {
				offset, unit = int(months), "MONTH"
			} else {
				offset, unit = int(micros), "MICROSECOND"
			}
		} else {
			switch unit {
			case "MICROSECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR":
			default:
				return nil, fmt.Errorf("unsupported window frame interval unit %s", p.current().Literal)
			}
			text := strings.TrimSpace(lit.Literal)
			if lit.Type == TokenString {
				// A string amount is its leading integer: '1.5' HOUR is
				// one hour, as INTERVAL reads it.
				end := 0
				for end < len(text) && text[end] >= '0' && text[end] <= '9' {
					end++
				}
				text = text[:end]
			}
			n, err := strconv.Atoi(text)
			if err != nil {
				f, ferr := strconv.ParseFloat(text, 64)
				if ferr != nil || f < 0 || math.IsInf(f, 0) || f > 1<<53 {
					return nil, fmt.Errorf("invalid frame interval: %s", lit.Literal)
				}
				switch {
				case unit == "SECOND" && !strings.ContainsAny(text, "eE"):
					// A fractional SECOND keeps its fraction (1.5
					// SECOND is 1,500,000 microseconds).
					n, unit = int(math.Round(f*1e6)), "MICROSECOND"
				case strings.ContainsAny(text, "eE"):
					n = int(math.RoundToEven(f)) // a DOUBLE amount
				default:
					n = int(math.Round(f)) // 1.5 HOUR is two hours
				}
			}
			if n < 0 {
				return nil, fmt.Errorf("invalid frame interval: %s", lit.Literal)
			}
			offset = n
		}
		p.advance()
		if p.match(TokenPreceding) {
			return &WindowFrameBound{Type: "PRECEDING", Offset: offset, Unit: unit}, nil
		}
		if p.match(TokenFollowing) {
			return &WindowFrameBound{Type: "FOLLOWING", Offset: offset, Unit: unit}, nil
		}
		return nil, fmt.Errorf("expected PRECEDING or FOLLOWING after frame interval")
	}
	return nil, fmt.Errorf("invalid window frame bound at %s", p.current().Literal)
}

// parseInsert parses an INSERT statement
func (p *Parser) parseInsert() (*InsertStmt, error) {
	stmt := &InsertStmt{}
	p.advance() // consume INSERT

	if p.consumeMySQLInsertModifiers() {
		stmt.Delayed = "INSERT"
	}

	// Check for SQLite-style INSERT OR conflict actions.
	if p.current().Type == TokenOr {
		p.advance() // consume OR
		if p.current().Type == TokenReplace {
			stmt.ConflictAction = ConflictReplace
			p.advance() // consume REPLACE
		} else if p.current().Type == TokenIgnore {
			stmt.ConflictAction = ConflictIgnore
			p.advance() // consume IGNORE
		} else if p.current().Type == TokenRollback {
			stmt.ConflictAction = ConflictRollback
			p.advance() // consume ROLLBACK
		} else if p.current().Type == TokenIdentifier && (strings.EqualFold(p.current().Literal, "ABORT") || strings.EqualFold(p.current().Literal, "FAIL")) {
			stmt.ConflictAction = ConflictAbort
			p.advance() // consume ABORT/FAIL
		} else {
			return nil, fmt.Errorf("expected REPLACE, IGNORE, ROLLBACK, ABORT, or FAIL after INSERT OR")
		}
	}
	if p.current().Type == TokenIgnore {
		stmt.ConflictAction = ConflictIgnore
		p.advance() // consume MySQL INSERT IGNORE
	}
	if p.consumeMySQLInsertModifiers() {
		stmt.Delayed = "INSERT"
	}

	// INTO is optional in MySQL (INSERT t1 VALUES (1)).
	return p.parseInsertTargetAndSource(stmt, false)
}

// parseReplace parses MySQL's standalone REPLACE statement as INSERT with
// replace-on-conflict semantics.
func (p *Parser) parseReplace() (*InsertStmt, error) {
	stmt := &InsertStmt{ConflictAction: ConflictReplace}
	p.advance() // consume REPLACE
	if p.consumeMySQLReplaceModifiers() {
		stmt.Delayed = "REPLACE"
	}
	return p.parseInsertTargetAndSource(stmt, false)
}

// consumeMySQLInsertModifiers skips LOW_PRIORITY, HIGH_PRIORITY and
// DELAYED, reporting DELAYED.
func (p *Parser) consumeMySQLInsertModifiers() (delayed bool) {
	for isMySQLInsertModifier(p.current()) {
		delayed = delayed || toUpperFast(p.current().Literal) == "DELAYED"
		p.advance()
	}
	return delayed
}

// parseInsertColumnList parses an INSERT's column list, whose names may
// be qualified by the table (t.c, db.t.c) as MySQL allows; another
// qualifier is MySQL's 1054.
func (p *Parser) parseInsertColumnList(table string) ([]string, error) {
	var ids []string
	for {
		tok := p.current()
		if !(tok.Type == TokenIdentifier || (tok.Literal != "" && tok.Type != TokenEOF && tok.Type != TokenRParen && tok.Type != TokenComma)) {
			return nil, fmt.Errorf("expected IDENTIFIER, got %s", tok.Literal)
		}
		parts := []string{tok.Literal}
		p.advance()
		for len(parts) < 3 && p.current().Type == TokenDot && p.peek().Literal != "" && p.peek().Type != TokenEOF {
			p.advance()
			parts = append(parts, p.current().Literal)
			p.advance()
		}
		if len(parts) > 1 {
			name := table
			if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
				name = name[dot+1:]
			}
			if parts[len(parts)-2] != name {
				return nil, fmt.Errorf("Unknown column '%s' in 'field list'", strings.Join(parts, ".")) //nolint:staticcheck // MySQL's message (1054)
			}
		}
		ids = append(ids, parts[len(parts)-1])
		if !p.match(TokenComma) {
			return ids, nil
		}
	}
}

func (p *Parser) consumeMySQLReplaceModifiers() (delayed bool) {
	for isMySQLReplaceModifier(p.current()) {
		delayed = delayed || toUpperFast(p.current().Literal) == "DELAYED"
		p.advance()
	}
	return delayed
}

func isMySQLInsertModifier(tok Token) bool {
	switch toUpperFast(tok.Literal) {
	case "LOW_PRIORITY", "HIGH_PRIORITY", "DELAYED":
		return true
	default:
		return false
	}
}

func isMySQLReplaceModifier(tok Token) bool {
	switch toUpperFast(tok.Literal) {
	case "LOW_PRIORITY", "DELAYED":
		return true
	default:
		return false
	}
}

// consumeMySQLUpdateModifiers skips LOW_PRIORITY and IGNORE, reporting
// IGNORE.
func (p *Parser) consumeMySQLUpdateModifiers() (ignore bool) {
	for isMySQLUpdateModifier(p.current()) || p.current().Type == TokenIgnore {
		ignore = ignore || p.current().Type == TokenIgnore
		p.advance()
	}
	return ignore
}

func isMySQLUpdateModifier(tok Token) bool {
	return toUpperFast(tok.Literal) == "LOW_PRIORITY"
}

// consumeMySQLDeleteModifiers skips LOW_PRIORITY, QUICK and IGNORE,
// reporting IGNORE.
func (p *Parser) consumeMySQLDeleteModifiers() (ignore bool) {
	for isMySQLDeleteModifier(p.current()) || p.current().Type == TokenIgnore {
		ignore = ignore || p.current().Type == TokenIgnore
		p.advance()
	}
	return ignore
}

func isMySQLDeleteModifier(tok Token) bool {
	switch toUpperFast(tok.Literal) {
	case "LOW_PRIORITY", "QUICK":
		return true
	default:
		return false
	}
}

func (p *Parser) parseInsertTargetAndSource(stmt *InsertStmt, requireInto bool) (*InsertStmt, error) {
	if stmt == nil {
		stmt = &InsertStmt{}
	}
	if requireInto {
		if _, err := p.expect(TokenInto); err != nil {
			return nil, err
		}
	} else {
		p.match(TokenInto)
	}

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal
	if stmt.Partitions, err = p.parsePartitionSelection(); err != nil {
		return nil, err
	}

	// Optional column list (not a parenthesized source query:
	// INSERT INTO t (SELECT ...)).
	if p.current().Type == TokenLParen && !p.isParenthesizedQuery() {
		// Peek ahead to see if this is a column list or a subquery
		// Column list: (col1, col2, ...)
		// Subquery after column list: (col1, col2) SELECT ...
		p.advance()
		if p.current().Type != TokenRParen { // () lists no columns (MySQL)
			columns, err := p.parseInsertColumnList(stmt.Table)
			if err != nil {
				return nil, err
			}
			stmt.Columns = columns
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	}

	// INSERT INTO ... WITH cte AS (...) SELECT ... (MySQL 8)
	if p.current().Type == TokenWith {
		with, err := p.parseWithCTE()
		if err != nil {
			return nil, err
		}
		stmt.WithSelect = with
		if err := p.parseInsertTail(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// INSERT INTO ... TABLE t / VALUES ROW(...) (MySQL 8.0's table value
	// constructors as the source query).
	if p.current().Type == TokenTable || (p.current().Type == TokenValues && p.peek().Type == TokenRow) {
		var src *SelectStmt
		var err error
		if p.current().Type == TokenTable {
			src, err = p.parseTableStatement()
		} else {
			src, err = p.parseValuesStatement()
		}
		if err != nil {
			return nil, err
		}
		stmt.Select = src
		if err := p.parseInsertTail(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// INSERT INTO ... (SELECT ...): a parenthesized source query
	// (PrestaShop writes INSERT INTO t (a, b) (SELECT ...)).
	if p.isParenthesizedQuery() {
		selectStmt, err := p.parseParenthesizedQuery()
		if err != nil {
			return nil, err
		}
		if selectStmt, err = p.wrapSetOpSource(selectStmt); err != nil {
			return nil, err
		}
		stmt.Select = selectStmt
		if err := p.parseInsertTail(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// INSERT INTO ... SELECT ...
	if p.current().Type == TokenSelect {
		selectStmt, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		if selectStmt, err = p.wrapSetOpSource(selectStmt); err != nil {
			return nil, err
		}
		stmt.Select = selectStmt
		if err := p.parseInsertTail(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// SQL standard / PostgreSQL: INSERT INTO table DEFAULT VALUES.
	if p.current().Type == TokenDefault && p.peek().Type == TokenValues {
		p.advance() // consume DEFAULT
		p.advance() // consume VALUES
		stmt.Values = append(stmt.Values, []Expression{})
		if err := p.parseInsertTail(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// MySQL: INSERT INTO table SET col = expr [, col = expr] ...
	if p.current().Type == TokenSet {
		p.advance()
		clauses, err := p.parseSetClauses()
		if err != nil {
			return nil, err
		}
		values := make([]Expression, len(clauses))
		for i, clause := range clauses {
			stmt.Columns = append(stmt.Columns, clause.Column)
			values[i] = clause.Value
		}
		stmt.Values = append(stmt.Values, values)
		if err := p.parseInsertRowAliasAndTail(stmt); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// VALUES, or MySQL's synonym VALUE: INSERT INTO t VALUE (1, 'x').
	if strings.EqualFold(p.current().Literal, "VALUE") && p.current().Type != TokenString &&
		!p.current().Quoted && p.peek().Type == TokenLParen {
		p.advance()
	} else if _, err := p.expect(TokenValues); err != nil {
		return nil, err
	}

	// Value lists. Placeholder ordinals are assigned at creation in
	// appearance order (parsePrimary), so indices stay contiguous across rows
	// regardless of how many literal values share each row — the structural
	// form of the slot-offset fix (VALUES (1,?),(2,?) once produced indices
	// {0,2}, silently appending the leftover arg as an extra column value).
	for {
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}

		values := []Expression{} // VALUES (): every column takes its default
		if p.current().Type != TokenRParen {
			var err error
			if values, err = p.parseExpressionList(); err != nil {
				return nil, err
			}
		}
		// Every row must match the column list (or, without one, the
		// first row), reported with its number as MySQL does before
		// inserting anything (1136).
		width := len(stmt.Columns)
		if width == 0 && len(stmt.Values) > 0 {
			width = len(stmt.Values[0])
		}
		if (width > 0 || len(stmt.Values) > 0) && len(values) != width {
			return nil, fmt.Errorf("Column count doesn't match value count at row %d", len(stmt.Values)+1) //nolint:staticcheck // MySQL's message (1136)
		}

		stmt.Values = append(stmt.Values, values)
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}

		if !p.match(TokenComma) {
			break
		}
	}

	// MySQL 8.0.19+: VALUES (...) AS alias, naming the new row for
	// ON DUPLICATE KEY UPDATE.
	if err := p.parseInsertRowAliasAndTail(stmt); err != nil {
		return nil, err
	}
	return stmt, nil
}

// parseInsertRowAliasAndTail parses MySQL 8.0.19's row alias after VALUES
// or SET, `AS alias [(col, ...)]`, then the INSERT's tail; the alias names
// the proposed row (and its columns, by position) in ON DUPLICATE KEY
// UPDATE.
func (p *Parser) parseInsertRowAliasAndTail(stmt *InsertStmt) error {
	rowAlias := ""
	var rowColumns []string
	if p.current().Type == TokenAs {
		p.advance()
		tok, err := p.expect(TokenIdentifier)
		if err != nil {
			return err
		}
		rowAlias = tok.Literal
		if p.match(TokenLParen) {
			for {
				col := p.current()
				if col.Literal == "" || col.Type == TokenEOF || col.Type == TokenRParen {
					return fmt.Errorf("expected a column alias")
				}
				p.advance()
				rowColumns = append(rowColumns, col.Literal)
				if !p.match(TokenComma) {
					break
				}
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return err
			}
		}
	}
	if err := p.parseInsertTail(stmt); err != nil {
		return err
	}
	// Without ON DUPLICATE KEY UPDATE nothing can name the row alias, and
	// MySQL accepts it unused.
	if rowAlias != "" && stmt.OnConflict != nil {
		stmt.OnConflict.RowAlias = rowAlias
		stmt.OnConflict.RowColumns = rowColumns
	}
	return nil
}

// parseInsertTail parses the optional ON CONFLICT and RETURNING clauses that may
// follow either INSERT ... VALUES or INSERT ... SELECT.
func (p *Parser) parseInsertTail(stmt *InsertStmt) error {
	// ON CONFLICT comes before RETURNING per SQL syntax.
	if p.current().Type == TokenOn && p.peek().Type == TokenConflict {
		oc, err := p.parseOnConflict()
		if err != nil {
			return err
		}
		stmt.OnConflict = oc
		// DO NOTHING reuses the existing ConflictIgnore skip path.
		if oc.DoUpdate == nil {
			stmt.ConflictAction = ConflictIgnore
		}
	}

	if p.current().Type == TokenOn && p.peek().Type == TokenDuplicate {
		oc, err := p.parseOnDuplicateKeyUpdate()
		if err != nil {
			return err
		}
		stmt.OnConflict = oc
	}

	if p.current().Type == TokenReturning {
		p.advance() // consume RETURNING
		returning, err := p.parseReturningClause()
		if err != nil {
			return err
		}
		stmt.Returning = returning
	}
	return nil
}

// parseOnDuplicateKeyUpdate parses MySQL's `ON DUPLICATE KEY UPDATE ...` and
// maps it onto the existing ON CONFLICT DO UPDATE representation.
func (p *Parser) parseOnDuplicateKeyUpdate() (*OnConflictClause, error) {
	p.advance() // consume ON
	p.advance() // consume DUPLICATE
	if _, err := p.expect(TokenKey); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenUpdate); err != nil {
		return nil, err
	}
	clauses, err := p.parseSetClauses()
	if err != nil {
		return nil, err
	}
	return &OnConflictClause{DoUpdate: clauses, DuplicateKey: true}, nil
}

// parseOnConflict parses `ON CONFLICT [(col, ...)] DO NOTHING | DO UPDATE SET ...`.
func (p *Parser) parseOnConflict() (*OnConflictClause, error) {
	p.advance() // consume ON
	p.advance() // consume CONFLICT

	oc := &OnConflictClause{}

	// Optional conflict target column list.
	if p.match(TokenLParen) {
		for {
			col := p.current()
			if col.Type != TokenIdentifier && col.Literal == "" {
				return nil, fmt.Errorf("expected column name in ON CONFLICT target")
			}
			oc.Columns = append(oc.Columns, col.Literal)
			p.advance()
			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	}

	if _, err := p.expect(TokenDo); err != nil {
		return nil, err
	}

	if p.match(TokenNothing) {
		return oc, nil // DO NOTHING
	}

	if _, err := p.expect(TokenUpdate); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenSet); err != nil {
		return nil, err
	}
	clauses, err := p.parseSetClauses()
	if err != nil {
		return nil, err
	}
	oc.DoUpdate = clauses
	if p.match(TokenWhere) {
		if oc.Where, err = p.parseExpression(); err != nil {
			return nil, err
		}
	}
	return oc, nil
}

// parseReturningClause parses a RETURNING clause (expression list)
func (p *Parser) parseReturningClause() ([]Expression, error) {
	var expressions []Expression

	for {
		if p.match(TokenStar) {
			expressions = append(expressions, &ColumnRef{Column: "*"})
		} else {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			expressions = append(expressions, expr)
		}

		if !p.match(TokenComma) {
			break
		}
	}

	return expressions, nil
}

// parseUpdate parses an UPDATE statement
func (p *Parser) parseUpdate() (*UpdateStmt, error) {
	stmt := &UpdateStmt{}
	p.advance() // consume UPDATE
	stmt.Ignore = p.consumeMySQLUpdateModifiers()

	tableRef, err := p.parseTableRef()
	if err != nil {
		return nil, err
	}
	derivedFirst := tableRef.Name == "" || tableRef.Subquery != nil || tableRef.SubqueryStmt != nil
	stmt.Table = tableRef.Name
	stmt.Alias = tableRef.Alias
	stmt.Partitions = tableRef.Partitions

	if p.isJoin() {
		if err := p.parseUpdateJoins(stmt); err != nil {
			return nil, err
		}
	}
	if p.current().Type == TokenComma {
		if err := p.parseUpdateCommaJoins(stmt); err != nil {
			return nil, err
		}
	}
	var joinConds Expression
	if derivedFirst {
		if joinConds, err = promoteUpdateTarget(stmt, tableRef); err != nil {
			return nil, err
		}
	}

	if _, err := p.expect(TokenSet); err != nil {
		return nil, err
	}

	setClauses, err := p.parseSetClauses()
	if err != nil {
		return nil, err
	}
	stmt.Set = setClauses
	if err := checkUpdateSetTargets(stmt); err != nil {
		return nil, err
	}

	if p.match(TokenFrom) {
		if err := p.parseUpdateFromJoin(stmt); err != nil {
			return nil, err
		}
	}

	if p.match(TokenWhere) {
		where, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = where
	}
	if joinConds != nil {
		if stmt.Where == nil {
			stmt.Where = joinConds
		} else {
			stmt.Where = &BinaryExpr{Left: joinConds, Operator: TokenAnd, Right: stmt.Where}
		}
	}
	if stmt.From == nil && len(stmt.Joins) == 0 {
		var err error
		if stmt.OrderBy, stmt.Limit, err = p.parseDMLOrderLimit(); err != nil {
			return nil, err
		}
	} else {
		// A multi-table UPDATE takes neither (MySQL's 1221; it was a
		// syntax error at the clause).
		switch p.current().Type {
		case TokenOrder:
			return nil, errors.New("Incorrect usage of UPDATE and ORDER BY") //nolint:staticcheck // MySQL's message (1221)
		case TokenLimit:
			return nil, errors.New("Incorrect usage of UPDATE and LIMIT") //nolint:staticcheck // MySQL's message (1221)
		}
	}

	if p.current().Type == TokenReturning {
		p.advance()
		returning, err := p.parseReturningClause()
		if err != nil {
			return nil, err
		}
		stmt.Returning = returning
	}

	return stmt, nil
}

func (p *Parser) parseSetClauses() ([]*SetClause, error) {
	var clauses []*SetClause

	for {
		if p.current().Type == TokenLParen {
			tupleClauses, err := p.parseTupleSetClause()
			if err != nil {
				return nil, err
			}
			clauses = append(clauses, tupleClauses...)
			if !p.match(TokenComma) {
				break
			}
			continue
		}

		col := p.current()
		colName := col.Literal
		qualifier := ""
		if col.Type == TokenIdentifier || (col.Literal != "" && col.Type != TokenEOF && col.Type != TokenEq &&
			wordToken(col) && col.Type != TokenWhere) { // SET WHERE ...: no column
			p.advance()
		} else {
			return nil, fmt.Errorf("expected column name, got %s", col.Literal)
		}
		if p.match(TokenDot) {
			qualifiedCol := p.current()
			if qualifiedCol.Literal == "" || qualifiedCol.Type == TokenEOF {
				return nil, fmt.Errorf("expected column name after '.'")
			}
			qualifier = colName
			colName = qualifiedCol.Literal
			p.advance()
		}

		if _, err := p.expect(TokenEq); err != nil {
			return nil, err
		}

		val, err := p.parseExpression()
		if err != nil {
			return nil, err
		}

		clauses = append(clauses, &SetClause{Column: colName, Value: val, Table: qualifier})

		if !p.match(TokenComma) {
			break
		}
	}

	return clauses, nil
}

func (p *Parser) parseTupleSetClause() ([]*SetClause, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	var columns []string
	for {
		colName, err := p.parseSetTargetColumn()
		if err != nil {
			return nil, err
		}
		columns = append(columns, colName)
		if !p.match(TokenComma) {
			break
		}
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenEq); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	values, err := p.parseExpressionList()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	if len(columns) != len(values) {
		return nil, fmt.Errorf("SET column list has %d columns but value list has %d expressions", len(columns), len(values))
	}
	clauses := make([]*SetClause, len(columns))
	for i, col := range columns {
		clauses[i] = &SetClause{Column: col, Value: values[i]}
	}
	return clauses, nil
}

func (p *Parser) parseSetTargetColumn() (string, error) {
	col := p.current()
	if col.Type != TokenIdentifier && !(col.Literal != "" && col.Type != TokenEOF && col.Type != TokenEq && col.Type != TokenComma && col.Type != TokenRParen) {
		return "", fmt.Errorf("expected column name, got %s", col.Literal)
	}
	colName := col.Literal
	p.advance()
	if p.match(TokenDot) {
		qualifiedCol := p.current()
		if qualifiedCol.Literal == "" || qualifiedCol.Type == TokenEOF || qualifiedCol.Type == TokenRParen || qualifiedCol.Type == TokenComma {
			return "", fmt.Errorf("expected column name after '.'")
		}
		colName = qualifiedCol.Literal
		p.advance()
	}
	return colName, nil
}

// checkUpdateSetTargets refuses SET of a derived table's column in a
// multi-table UPDATE (MySQL's 1288); it failed later as an unknown table.
func checkUpdateSetTargets(stmt *UpdateStmt) error {
	for _, set := range stmt.Set {
		if set.Table == "" {
			continue
		}
		for _, j := range stmt.Joins {
			if ref := j.Table; ref != nil && (ref.Subquery != nil || ref.SubqueryStmt != nil) && strings.EqualFold(ref.Alias, set.Table) {
				return fmt.Errorf("The target table %s of the UPDATE is not updatable", ref.Alias) //nolint:staticcheck // MySQL's message (1288)
			}
		}
	}
	return nil
}

// promoteUpdateTarget handles a multi-table UPDATE whose first table is
// a derived table (`UPDATE (SELECT ...) AS x, t SET t.c = x.a ...`, or
// `... x [LEFT] JOIN t ON ...`): the first base table becomes the
// statement's table, cross joined with the derived table and the tables
// before it, whose ON conditions are returned to be ANDed into the WHERE;
// the joins after it stay as they are. That reorders only inner and comma
// joins, plus a LEFT JOIN of the target itself: an UPDATE changes only
// target rows the join matched, as an inner join finds them.
func promoteUpdateTarget(stmt *UpdateStmt, derived *TableRef) (Expression, error) {
	target := -1
	for i, j := range stmt.Joins {
		if j.Table != nil && j.Table.Name != "" && j.Table.Subquery == nil && j.Table.SubqueryStmt == nil && j.Table.JoinGroup == nil {
			target = i
			break
		}
	}
	if target < 0 {
		return nil, fmt.Errorf("The target table %s of the UPDATE is not updatable", derived.Alias) //nolint:staticcheck // MySQL's message (1288)
	}
	var cond Expression
	for i, j := range stmt.Joins[:target+1] {
		switch j.Type {
		case TokenJoin, TokenInner, TokenCross:
		case TokenLeft:
			if i != target {
				return nil, fmt.Errorf("expected UPDATE target table")
			}
		default:
			return nil, fmt.Errorf("expected UPDATE target table")
		}
		if j.Natural || len(j.Using) > 0 {
			return nil, fmt.Errorf("expected UPDATE target table")
		}
		if j.Condition != nil {
			if cond == nil {
				cond = j.Condition
			} else {
				cond = &BinaryExpr{Left: cond, Operator: TokenAnd, Right: j.Condition}
			}
		}
	}
	t := stmt.Joins[target].Table
	joins := []*JoinClause{{Type: TokenCross, Table: derived, Comma: true}}
	for _, j := range stmt.Joins[:target] {
		joins = append(joins, &JoinClause{Type: TokenCross, Table: j.Table, Comma: true})
	}
	joins = append(joins, stmt.Joins[target+1:]...)
	stmt.Table, stmt.Alias, stmt.Joins = t.Name, t.Alias, joins
	return cond, nil
}

func (p *Parser) parseUpdateJoins(stmt *UpdateStmt) error {
	for p.isJoin() {
		join, err := p.parseJoin()
		if err != nil {
			return err
		}
		stmt.Joins = append(stmt.Joins, join)
	}
	return nil
}

func (p *Parser) parseUpdateCommaJoins(stmt *UpdateStmt) error {
	for p.match(TokenComma) {
		table, err := p.parseTableRef()
		if err != nil {
			return err
		}
		stmt.Joins = append(stmt.Joins, &JoinClause{
			Type:  TokenJoin,
			Table: table,
		})
	}
	return nil
}

func (p *Parser) parseUpdateFromJoin(stmt *UpdateStmt) error {
	table, err := p.parseTableRef()
	if err != nil {
		return err
	}
	stmt.From = table

	// Comma joins and JOINs in any order: FROM a JOIN b ON ..., c is
	// (a JOIN b) CROSS JOIN c.
	for {
		switch {
		case p.match(TokenComma):
			crossTable, err := p.parseTableRef()
			if err != nil {
				return err
			}
			stmt.Joins = append(stmt.Joins, &JoinClause{
				Type:  TokenCross,
				Table: crossTable,
			})
		case p.isJoin():
			join, err := p.parseJoin()
			if err != nil {
				return err
			}
			stmt.Joins = append(stmt.Joins, join)
		default:
			return nil
		}
	}
}

// parseDelete parses a DELETE statement
// parseTruncate parses `TRUNCATE [TABLE] name`, modeled as an unconditional
// DELETE so it reuses the delete execution path.
func (p *Parser) parseTruncate() (Statement, error) {
	p.advance() // consume TRUNCATE
	p.match(TokenTable)
	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(table.Literal, "information_schema") && p.current().Type == TokenDot {
		// performance_schema.<summary table> (stripSchemaQualifiers keeps
		// the qualifier, as information_schema), which TRUNCATE resets.
		p.advance()
		name, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		return &DeleteStmt{Table: "information_schema." + strings.ToLower(name.Literal), Truncate: true}, nil
	}
	return &DeleteStmt{Table: table.Literal, Truncate: true}, nil
}

func (p *Parser) parseDelete() (*DeleteStmt, error) {
	stmt := &DeleteStmt{}
	p.advance() // consume DELETE
	stmt.Ignore = p.consumeMySQLDeleteModifiers()

	if p.current().Type != TokenFrom {
		return p.parseMySQLTargetedDelete(stmt, TokenFrom)
	}
	p.advance() // consume FROM
	if p.deleteTargetsBeforeUsing() {
		// DELETE FROM a, b USING <tables>: DELETE a, b FROM <tables>.
		return p.parseMySQLTargetedDelete(stmt, TokenUsing)
	}

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal
	if stmt.Partitions, err = p.parsePartitionSelection(); err != nil {
		return nil, err
	}

	// Optional table alias
	if p.current().Type == TokenIdentifier || p.current().Type == TokenAs {
		if p.match(TokenAs) {
			alias, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			stmt.Alias = alias.Literal
		} else {
			stmt.Alias = p.current().Literal
			p.advance()
		}
	}

	// USING - for DELETE with JOIN
	var joinWhere Expression
	if p.match(TokenUsing) {
		for {
			usingTable, err := p.parseTableRef()
			if err != nil {
				return nil, err
			}
			stmt.Using = append(stmt.Using, usingTable)

			if !p.match(TokenComma) {
				break
			}
		}

		// JOINs after USING
		for p.isJoin() {
			join, err := p.parseJoin()
			if err != nil {
				return nil, err
			}
			// The JOIN keeps its type and condition: folding the ON
			// condition into WHERE made a LEFT JOIN an inner one.
			stmt.Using = append(stmt.Using, join.Table)
			stmt.Joins = append(stmt.Joins, join)
		}
		resolveDeleteUsingTarget(stmt)
	}

	// WHERE
	if p.match(TokenWhere) {
		where, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = combineDeleteWhere(joinWhere, where)
	} else {
		stmt.Where = joinWhere
	}
	if len(stmt.Using) == 0 {
		var err error
		if stmt.OrderBy, stmt.Limit, err = p.parseDMLOrderLimit(); err != nil {
			return nil, err
		}
	}

	// Parse optional RETURNING clause
	if p.current().Type == TokenReturning {
		p.advance() // consume RETURNING
		returning, err := p.parseReturningClause()
		if err != nil {
			return nil, err
		}
		stmt.Returning = returning
	}

	return stmt, nil
}

// deleteTargetsBeforeUsing reports whether DELETE FROM is followed by
// MySQL's multi-table target list `a[.*], b[.*] USING`: several targets,
// or one written as a.*. `DELETE FROM t [alias] USING ...` keeps the
// single-table path.
func (p *Parser) deleteTargetsBeforeUsing() bool {
	multi := false
	for i := p.pos; i < len(p.tokens); {
		if p.tokens[i].Type != TokenIdentifier && !nonReservedKeyword(p.tokens[i]) {
			return false
		}
		i++
		if i+1 < len(p.tokens) && p.tokens[i].Type == TokenDot && p.tokens[i+1].Type == TokenStar {
			multi = true
			i += 2
		}
		if i >= len(p.tokens) {
			return false
		}
		switch p.tokens[i].Type {
		case TokenComma:
			multi = true
			i++
		case TokenUsing:
			return multi
		default:
			return false
		}
	}
	return false
}

// parseMySQLTargetedDelete parses DELETE's target list followed by from
// (FROM, or USING after DELETE FROM) and the tables to join.
func (p *Parser) parseMySQLTargetedDelete(stmt *DeleteStmt, from TokenType) (*DeleteStmt, error) {
	target := p.current()
	if target.Type != TokenIdentifier || target.Literal == "" {
		return nil, fmt.Errorf("expected DELETE target table, got %s", target.Literal)
	}
	targetName := target.Literal
	p.advance()
	if p.match(TokenDot) {
		if _, err := p.expect(TokenStar); err != nil {
			return nil, err
		}
	}
	// DELETE a, b FROM a JOIN b ...: more tables to delete from.
	for p.match(TokenComma) {
		extra := p.current()
		if extra.Type != TokenIdentifier || extra.Literal == "" {
			return nil, fmt.Errorf("expected DELETE target table, got %s", extra.Literal)
		}
		p.advance()
		if p.match(TokenDot) {
			if _, err := p.expect(TokenStar); err != nil {
				return nil, err
			}
		}
		stmt.ExtraTargets = append(stmt.ExtraTargets, extra.Literal)
	}

	if _, err := p.expect(from); err != nil {
		return nil, err
	}

	fromTable, err := p.parseTableRef()
	if err != nil {
		return nil, err
	}
	stmt.Table = fromTable.Name
	stmt.Alias = fromTable.Alias
	stmt.Partitions = fromTable.Partitions
	// The targets may name any table of the FROM list (DELETE b FROM a, b
	// WHERE ...); a first FROM table that is not one is kept (KeepFrom).
	targets := append([]string{targetName}, stmt.ExtraTargets...)
	stmt.ExtraTargets = nil
	defer func() {
		if stmt == nil {
			return
		}
		matchesFrom := func(name string) bool {
			if fromTable.Alias != "" {
				return strings.EqualFold(fromTable.Alias, name)
			}
			return strings.EqualFold(fromTable.Name, name)
		}
		main := -1
		for i, t := range targets {
			if matchesFrom(t) {
				main = i
				break
			}
		}
		for i, t := range targets {
			if i != main {
				stmt.ExtraTargets = append(stmt.ExtraTargets, t)
			}
		}
		stmt.KeepFrom = main < 0
	}()
	// checkTargets is MySQL's 1109: every target must name a table of the
	// FROM list (by its alias when it has one).
	checkTargets := func() error {
		for _, t := range targets {
			found := strings.EqualFold(fromTable.Alias, t) || (fromTable.Alias == "" && strings.EqualFold(fromTable.Name, t))
			for _, ref := range stmt.Using {
				if ref != nil && (strings.EqualFold(ref.Alias, t) || (ref.Alias == "" && strings.EqualFold(ref.Name, t))) {
					if ref.Subquery != nil || ref.SubqueryStmt != nil {
						return fmt.Errorf("The target table %s of the DELETE is not updatable", ref.Alias) //nolint:staticcheck // MySQL's message (1288)
					}
					found = true
				}
			}
			if !found {
				return fmt.Errorf("Unknown table '%s' in MULTI DELETE", t) //nolint:staticcheck // MySQL's message (1109)
			}
		}
		return nil
	}

	var joinWhere Expression
	for p.match(TokenComma) {
		usingTable, err := p.parseTableRef()
		if err != nil {
			return nil, err
		}
		stmt.Using = append(stmt.Using, usingTable)
	}
	for p.isJoin() {
		join, err := p.parseJoin()
		if err != nil {
			return nil, err
		}
		stmt.Using = append(stmt.Using, join.Table)
		stmt.Joins = append(stmt.Joins, join)
	}
	if err := checkTargets(); err != nil {
		return nil, err
	}

	if p.match(TokenWhere) {
		where, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Where = combineDeleteWhere(joinWhere, where)
	} else {
		stmt.Where = joinWhere
	}

	if p.current().Type == TokenReturning {
		p.advance()
		returning, err := p.parseReturningClause()
		if err != nil {
			return nil, err
		}
		stmt.Returning = returning
	}

	return stmt, nil
}

func combineDeleteWhere(left, right Expression) Expression {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	return &BinaryExpr{Left: left, Operator: TokenAnd, Right: right}
}

// parseWithCTE parses a WITH clause (Common Table Expressions)
// errCTEWithoutSelect reports CTE definitions not followed by SELECT;
// parseWith continues with a data-changing statement.
var errCTEWithoutSelect = fmt.Errorf("expected SELECT after CTE definitions")

// parseWith parses WITH ... SELECT and WITH ... INSERT|REPLACE|UPDATE|DELETE.
// For INSERT the CTEs travel with its SELECT (InsertStmt.WithSelect); for
// UPDATE and DELETE they are inlined as derived tables (inlineCTEs), which
// a recursive CTE cannot be.
func (p *Parser) parseWith() (Statement, error) {
	with, err := p.parseWithCTE()
	if !errors.Is(err, errCTEWithoutSelect) {
		return with, err
	}
	switch p.current().Type {
	case TokenInsert, TokenReplace:
		stmt, err := p.parseStatement()
		if err != nil {
			return nil, err
		}
		ins, ok := stmt.(*InsertStmt)
		if !ok || ins.Select == nil {
			return nil, fmt.Errorf("WITH ... INSERT needs INSERT ... SELECT")
		}
		with.Select, ins.Select = ins.Select, nil
		ins.WithSelect = with
		return ins, nil
	case TokenUpdate, TokenDelete:
		stmt, err := p.parseStatement()
		if err != nil {
			return nil, err
		}
		if with.IsRecursive {
			// Materialized by the engine (DB.materializeWith): a
			// recursive CTE cannot be inlined as a derived table.
			switch s := stmt.(type) {
			case *UpdateStmt:
				s.With = with
			case *DeleteStmt:
				s.With = with
			default:
				return nil, fmt.Errorf("WITH RECURSIVE is not supported with %T", stmt)
			}
			return stmt, nil
		}
		if err := inlineCTEs(stmt, with.CTEs); err != nil {
			return nil, err
		}
		return stmt, nil
	}
	return nil, err
}

func (p *Parser) parseWithCTE() (*SelectStmtWithCTE, error) {
	stmt := &SelectStmtWithCTE{}
	p.advance() // consume WITH

	if p.match(TokenRecursive) {
		stmt.IsRecursive = true
	}

	// Parse CTE definitions
	for {
		cte := &CTEDef{}

		name, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		cte.Name = name.Literal

		// Optional column list
		if p.current().Type == TokenLParen {
			p.advance()
			columns, err := p.parseIdentifierList()
			if err != nil {
				return nil, err
			}
			cte.Columns = columns
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
		}

		if _, err := p.expect(TokenAs); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}

		// A body may start with a parenthesized query: WITH w AS ((SELECT
		// ... LIMIT 3) UNION SELECT ...).
		var query *SelectStmt
		if p.current().Type == TokenLParen && p.isParenthesizedQuery() {
			query, err = p.parseParenthesizedQuery()
		} else {
			query, err = p.parseSelect()
		}
		if err != nil {
			return nil, fmt.Errorf("failed to parse CTE query: %w", err)
		}
		// Check for set operations (UNION ALL) inside CTE definition - needed for recursive CTEs
		var cteQuery Statement = query
		if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
			cteQuery, err = p.parseSetOp(query)
			if err != nil {
				return nil, fmt.Errorf("failed to parse CTE set operation: %w", err)
			}
		}
		cte.Query = cteQuery

		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		for _, prev := range stmt.CTEs {
			if prev.Name == cte.Name {
				return nil, fmt.Errorf("Not unique table/alias: '%s'", cte.Name) //nolint:staticcheck // MySQL's message (1066)
			}
		}
		if n, ok := queryColumnCount(cteQuery); ok && len(cte.Columns) > 0 && n != len(cte.Columns) && !(stmt.IsRecursive && readsTableNamed(cteQuery, cte.Name)) {
			return nil, errColumnListCount // WITH c(a, b) AS (SELECT 1): MySQL's 1353
		}

		stmt.CTEs = append(stmt.CTEs, cte)

		if !p.match(TokenComma) {
			break
		}
	}

	// Parse the main SELECT, or a parenthesized query: WITH c AS (...)
	// (SELECT ... ORDER BY ... LIMIT 3) LIMIT 2.
	var selectStmt *SelectStmt
	switch {
	case p.current().Type == TokenSelect:
		var err error
		if selectStmt, err = p.parseSelect(); err != nil {
			return nil, err
		}
	case p.current().Type == TokenLParen && p.isParenthesizedQuery():
		var err error
		if selectStmt, err = p.parseParenthesizedQuery(); err != nil {
			return nil, err
		}
	default:
		return stmt, errCTEWithoutSelect
	}
	switch p.current().Type {
	case TokenUnion, TokenIntersect, TokenExcept:
		// WITH c AS (...) SELECT ... UNION SELECT ...: the set operation is
		// the main query, as SELECT * FROM (<set operation>), whose
		// branches read the CTEs.
		setOp, err := p.parseSetOp(selectStmt)
		if err != nil {
			return nil, err
		}
		alias := p.nextDerivedTableAlias()
		selectStmt = &SelectStmt{
			Columns: []Expression{&StarExpr{}},
			From:    &TableRef{Name: alias, Alias: alias, SubqueryStmt: setOp},
		}
		if u, ok := setOp.(*UnionStmt); ok {
			// The set operation's ORDER BY / LIMIT belong to the whole.
			selectStmt.OrderBy, selectStmt.Limit, selectStmt.Offset = u.OrderBy, u.Limit, u.Offset
			u.OrderBy, u.Limit, u.Offset = nil, nil, nil
		}
	}
	stmt.Select = selectStmt

	return stmt, nil
}

// parseShow parses SHOW TABLES, SHOW CREATE TABLE, SHOW DATABASES, SHOW COLUMNS FROM
func (p *Parser) parseShow() (Statement, error) {
	p.advance() // consume SHOW
	if isKeywordIdentifier(p.current(), "EXTENDED") {
		// SHOW EXTENDED [FULL] COLUMNS|FIELDS|TABLES / INDEX|INDEXES|KEYS
		// (EXTENDED TABLES adds MySQL's hidden temporary tables, none here).
		next := toUpperFast(p.peek().Literal)
		if next == "FULL" || next == "COLUMNS" || next == "FIELDS" || next == "TABLES" || next == "INDEX" || next == "INDEXES" || next == "KEYS" {
			p.advance()
			stmt, err := p.parseShowRest()
			if err != nil {
				return nil, err
			}
			switch s := stmt.(type) {
			case *ShowColumnsStmt:
				s.Extended = true
			case *ShowIndexStmt:
				s.Extended = true
			case *ShowTablesStmt:
			default:
				return nil, syntaxErrorAt(fmt.Errorf("unexpected SHOW EXTENDED form"), p.input, p.current())
			}
			return stmt, nil
		}
	}
	return p.parseShowRest()
}

// parseShowRest parses SHOW after the SHOW keyword (and EXTENDED).
func (p *Parser) parseShowRest() (Statement, error) {
	full := false
	if p.current().Type == TokenFull || isKeywordIdentifier(p.current(), "FULL") {
		full = true
		p.advance()
	}

	switch p.current().Type {
	case TokenCount:
		// SHOW COUNT(*) WARNINGS | ERRORS
		p.advance()
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenStar); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		kind := toUpperFast(p.current().Literal)
		if kind != "WARNINGS" && kind != "ERRORS" {
			return nil, fmt.Errorf("expected WARNINGS or ERRORS after SHOW COUNT(*)")
		}
		p.advance()
		return &ShowInfoStmt{Kind: "COUNT " + kind}, nil
	case TokenTables:
		p.advance()
		stmt := &ShowTablesStmt{Full: full}
		// SHOW TABLES FROM db / IN db: one database, the name is ignored.
		if p.current().Type == TokenFrom || p.current().Type == TokenIn {
			p.advance()
			p.advance()
		}
		var err error
		stmt.Like, stmt.Where, err = p.parseShowFilter()
		return stmt, err

	case TokenDatabases:
		p.advance()
		stmt := &ShowDatabasesStmt{}
		var err error
		stmt.Like, stmt.Where, err = p.parseShowFilter()
		return stmt, err

	case TokenCreate:
		p.advance() // consume CREATE
		kind := ""
		switch {
		case p.current().Type == TokenTable:
		case p.current().Type == TokenView:
			kind = "VIEW"
		case p.current().Type == TokenTrigger:
			kind = "TRIGGER"
		case p.current().Type == TokenProcedure:
			kind = "PROCEDURE"
		case isKeywordIdentifier(p.current(), "FUNCTION"):
			kind = "FUNCTION"
		case isKeywordIdentifier(p.current(), "EVENT"):
			kind = "EVENT"
		case isKeywordIdentifier(p.current(), "DATABASE") || isKeywordIdentifier(p.current(), "SCHEMA"):
			kind = "DATABASE"
		default:
			return nil, fmt.Errorf("expected TABLE, VIEW, DATABASE, TRIGGER or PROCEDURE after SHOW CREATE")
		}
		p.advance()
		ifNotExists := false
		if kind == "DATABASE" && p.current().Type == TokenIf {
			ifNotExists = p.parseIfNotExists()
		}
		tok := p.current()
		if tok.Type != TokenEOF && tok.Type != TokenSemicolon {
			p.advance()
			name := tok.Literal
			if p.current().Type == TokenDot && kind != "DATABASE" { // db.name: one database
				p.advance()
				name = p.current().Literal
				p.advance()
			}
			return &ShowCreateTableStmt{Table: name, Kind: kind, IfNotExists: ifNotExists}, nil
		}
		return nil, fmt.Errorf("expected a name after SHOW CREATE")

	case TokenColumns:
		p.advance() // consume COLUMNS
		if err := p.expectShowFromOrIn("SHOW COLUMNS"); err != nil {
			return nil, err
		}
		table, err := p.expectShowTableName("SHOW COLUMNS")
		if err != nil {
			return nil, err
		}
		stmt := &ShowColumnsStmt{Table: table, Full: full}
		stmt.Like, stmt.Where, err = p.parseShowFilter()
		return stmt, err

	case TokenIndex:
		p.advance() // consume INDEX
		if err := p.expectShowFromOrIn("SHOW INDEX"); err != nil {
			return nil, err
		}
		table, err := p.expectShowTableName("SHOW INDEX")
		if err != nil {
			return nil, err
		}
		return p.showIndexFilter(table)

	case TokenTable:
		// SHOW TABLE STATUS [FROM db] [LIKE | WHERE]
		p.advance()
		if !isKeywordIdentifier(p.current(), "STATUS") {
			return nil, fmt.Errorf("expected STATUS after SHOW TABLE")
		}
		p.advance()
		if p.current().Type == TokenFrom || p.current().Type == TokenIn {
			p.advance()
			p.advance()
		}
		stmt := &ShowInfoStmt{Kind: "TABLE STATUS"}
		var err error
		stmt.Like, stmt.Where, err = p.parseShowFilter()
		return stmt, err

	case TokenIdentifier:
		varName := p.current().Literal
		p.advance()
		upperVar := toUpperFast(varName)
		if upperVar == "INDEXES" || upperVar == "KEYS" {
			if err := p.expectShowFromOrIn("SHOW " + varName); err != nil {
				return nil, err
			}
			table, err := p.expectShowTableName("SHOW " + varName)
			if err != nil {
				return nil, err
			}
			return p.showIndexFilter(table)
		}
		if upperVar == "SCHEMAS" {
			// SHOW SCHEMAS is SHOW DATABASES, filters included.
			stmt := &ShowDatabasesStmt{}
			var err error
			stmt.Like, stmt.Where, err = p.parseShowFilter()
			return stmt, err
		}
		if upperVar == "FIELDS" {
			if err := p.expectShowFromOrIn("SHOW FIELDS"); err != nil {
				return nil, err
			}
			table, err := p.expectShowTableName("SHOW FIELDS")
			if err != nil {
				return nil, err
			}
			stmt := &ShowColumnsStmt{Table: table, Full: full}
			stmt.Like, stmt.Where, err = p.parseShowFilter()
			return stmt, err
		}
		global := false
		if upperVar == "SESSION" || upperVar == "GLOBAL" {
			// SHOW SESSION|GLOBAL VARIABLES|STATUS
			if p.current().Type != TokenIdentifier {
				return nil, fmt.Errorf("unsupported SHOW %s", varName)
			}
			global = upperVar == "GLOBAL"
			upperVar = toUpperFast(p.current().Literal)
			p.advance()
		}
		switch upperVar {
		case "VARIABLES", "STATUS", "WARNINGS", "ERRORS", "ENGINES", "COLLATION", "PROCESSLIST":
		case "TRIGGERS", "EVENTS":
			// SHOW TRIGGERS [FROM db]: one database.
			if p.current().Type == TokenFrom || p.current().Type == TokenIn {
				p.advance()
				p.advance()
			}
		case "FUNCTION":
			if isKeywordIdentifier(p.current(), "CODE") {
				return nil, p.showRoutineCode()
			}
			if !isKeywordIdentifier(p.current(), "STATUS") {
				return nil, fmt.Errorf("expected STATUS after SHOW %s", varName)
			}
			p.advance()
			upperVar = "FUNCTION STATUS"
		case "OPEN":
			// SHOW OPEN TABLES [FROM db] [LIKE | WHERE]
			if p.current().Type != TokenTables {
				return nil, fmt.Errorf("expected TABLES after SHOW OPEN")
			}
			p.advance()
			if p.current().Type == TokenFrom || p.current().Type == TokenIn {
				p.advance()
				p.advance()
			}
			upperVar = "OPEN TABLES"
		case "PRIVILEGES", "PLUGINS", "PROFILES", "PROFILE", "REPLICAS":
		case "STORAGE":
			// SHOW STORAGE ENGINES is SHOW ENGINES.
			if !isKeywordIdentifier(p.current(), "ENGINES") {
				return nil, fmt.Errorf("expected ENGINES after SHOW STORAGE")
			}
			p.advance()
			upperVar = "ENGINES"
		case "ENGINE":
			// SHOW ENGINE name STATUS|MUTEX (monitoring tools)
			p.advance() // the engine name
			if !isKeywordIdentifier(p.current(), "STATUS") && !isKeywordIdentifier(p.current(), "MUTEX") {
				return nil, fmt.Errorf("expected STATUS or MUTEX after SHOW ENGINE")
			}
			upperVar = "ENGINE " + toUpperFast(p.current().Literal)
			p.advance()
		case "MASTER", "REPLICA", "SLAVE":
			if !isKeywordIdentifier(p.current(), "STATUS") {
				return nil, fmt.Errorf("expected STATUS after SHOW %s", varName)
			}
			p.advance()
			upperVar += " STATUS"
		case "BINARY":
			// SHOW BINARY LOGS | SHOW BINARY LOG STATUS
			switch {
			case isKeywordIdentifier(p.current(), "LOGS"):
				p.advance()
				upperVar = "BINARY LOGS"
			case isKeywordIdentifier(p.current(), "LOG"):
				p.advance()
				if !isKeywordIdentifier(p.current(), "STATUS") {
					return nil, fmt.Errorf("expected STATUS after SHOW BINARY LOG")
				}
				p.advance()
				upperVar = "MASTER STATUS"
			default:
				return nil, fmt.Errorf("expected LOGS or LOG STATUS after SHOW BINARY")
			}
		case "BINLOG", "RELAYLOG":
			// SHOW BINLOG|RELAYLOG EVENTS [IN 'log'] [FROM pos] [LIMIT ...]:
			// there is no binary log (phpMyAdmin's binary log page).
			if !isKeywordIdentifier(p.current(), "EVENTS") {
				return nil, fmt.Errorf("expected EVENTS after SHOW %s", varName)
			}
			p.advance()
			upperVar = "BINLOG EVENTS"
		case "GRANTS":
			// SHOW GRANTS [FOR user[@host]] is answered by the MySQL server
			// from its accounts (protocol.handleShowGrants); the engine,
			// without accounts, reports full privileges.
			for p.current().Type != TokenSemicolon && p.current().Type != TokenEOF {
				p.advance()
			}
			return &ShowInfoStmt{Kind: "GRANTS"}, nil
		case "CHARACTER", "CHARSET":
			if upperVar == "CHARACTER" {
				if p.current().Type != TokenSet {
					return nil, fmt.Errorf("expected SET after SHOW CHARACTER")
				}
				p.advance()
			}
			upperVar = "CHARACTER SET"
		default:
			return nil, fmt.Errorf("unsupported SHOW %s", varName)
		}
		stmt := &ShowInfoStmt{Kind: upperVar, Global: global}
		if (upperVar == "WARNINGS" || upperVar == "ERRORS") && p.current().Type == TokenLimit {
			// SHOW WARNINGS LIMIT [offset,] n
			p.advance()
			first, err := p.showLimitNumber()
			if err != nil {
				return nil, err
			}
			stmt.Limit, stmt.Limited = first, true
			if p.match(TokenComma) {
				n, err := p.showLimitNumber()
				if err != nil {
					return nil, err
				}
				stmt.Offset, stmt.Limit = first, n
			}
			return stmt, nil
		}
		switch upperVar {
		case "PROCESSLIST", "PRIVILEGES", "PLUGINS", "PROFILES", "BINARY LOGS", "ENGINE STATUS", "ENGINE MUTEX":
			// MySQL's grammar has nothing after these (no LIKE or WHERE).
			if t := p.current(); t.Type != TokenSemicolon && t.Type != TokenEOF {
				return nil, syntaxErrorAt(fmt.Errorf("unexpected token: %s", t.Literal), p.input, t)
			}
			return stmt, nil
		}
		switch upperVar {
		case "WARNINGS", "ERRORS", "PROCESSLIST", "MASTER STATUS", "REPLICA STATUS", "SLAVE STATUS", "BINARY LOGS", "PRIVILEGES", "PLUGINS", "BINLOG EVENTS",
			"PROFILES", "PROFILE", "ENGINE STATUS", "ENGINE MUTEX":
			// The rest is not read.
			for p.current().Type != TokenSemicolon && p.current().Type != TokenEOF {
				p.advance()
			}
			return stmt, nil
		}
		var err error
		stmt.Like, stmt.Where, err = p.parseShowFilter()
		return stmt, err

	case TokenProcedure:
		// SHOW PROCEDURE STATUS [LIKE | WHERE]
		p.advance()
		if isKeywordIdentifier(p.current(), "CODE") {
			return nil, p.showRoutineCode()
		}
		if !isKeywordIdentifier(p.current(), "STATUS") {
			return nil, fmt.Errorf("expected STATUS after SHOW PROCEDURE")
		}
		p.advance()
		stmt := &ShowInfoStmt{Kind: "PROCEDURE STATUS"}
		var err error
		stmt.Like, stmt.Where, err = p.parseShowFilter()
		return stmt, err

	default:
		return nil, fmt.Errorf("expected TABLES, CREATE, DATABASES, or COLUMNS after SHOW, got %s", p.current().Literal)
	}
}

// parseShowFilter parses the optional LIKE 'pattern' or WHERE condition of
// a SHOW statement.
func (p *Parser) parseShowFilter() (like, where Expression, err error) {
	switch {
	case p.match(TokenLike):
		like, err = p.parseExpression()
	case p.match(TokenWhere):
		where, err = p.parseExpression()
	}
	return like, where, err
}

func (p *Parser) expectShowFromOrIn(context string) error {
	if p.current().Type != TokenFrom && p.current().Type != TokenIn {
		return fmt.Errorf("expected FROM or IN after %s", context)
	}
	p.advance()
	return nil
}

// The table may be written db.t, or followed by FROM|IN db (MySQL's
// SHOW COLUMNS FROM t FROM db, which Connector/J's
// getBestRowIdentifier sends); the engine has one database, so the
// database name is dropped.
func (p *Parser) expectShowTableName(context string) (string, error) {
	tok := p.current()
	if tok.Type == TokenEOF || tok.Type == TokenSemicolon {
		return "", fmt.Errorf("expected table name after %s", context)
	}
	p.advance()
	name := tok.Literal
	if p.current().Type == TokenDot && p.peek().Type != TokenEOF {
		p.advance()
		name = p.current().Literal
		p.advance()
	}
	if (p.current().Type == TokenFrom || p.current().Type == TokenIn) && p.peek().Type != TokenEOF && p.peek().Type != TokenSemicolon {
		p.advance()
		p.advance() // the database
	}
	return name, nil
}

// parseDescribe parses DESCRIBE <table>
func (p *Parser) parseDescribe() (Statement, error) {
	p.advance() // consume DESCRIBE

	tok := p.current()
	if tok.Type == TokenEOF {
		return nil, fmt.Errorf("expected table name after DESCRIBE")
	}
	switch tok.Type {
	case TokenSelect, TokenInsert, TokenUpdate, TokenDelete, TokenReplace, TokenWith:
		// DESCRIBE SELECT ... is EXPLAIN, as in MySQL.
		inner, err := p.parseStatement()
		if err != nil {
			return nil, fmt.Errorf("error parsing EXPLAIN statement: %w", err)
		}
		return &ExplainStmt{Statement: inner}, nil
	}
	p.advance()
	stmt := &DescribeStmt{Table: tok.Literal}
	if p.current().Type == TokenDot { // DESCRIBE db.t
		p.advance()
		stmt.Table = p.current().Literal
		p.advance()
	}
	// DESCRIBE t col, DESCRIBE t 'pattern'
	if c := p.current(); c.Type == TokenString || c.Type == TokenIdentifier || (c.Type != TokenEOF && c.Type != TokenSemicolon && isWordToken(c)) {
		stmt.Column = c.Literal
		p.advance()
	}
	return stmt, nil
}

// parseExplain parses EXPLAIN <query>
func (p *Parser) parseExplain() (Statement, error) {
	p.advance() // consume EXPLAIN
	// EXPLAIN [ANALYZE] [FORMAT = TRADITIONAL|JSON|TREE]: one plan format.
	format := ""
	analyze := false
	if (p.current().Type == TokenAnalyze || isKeywordIdentifier(p.current(), "ANALYZE")) && (p.peek().Type == TokenSelect || isKeywordIdentifier(p.peek(), "FORMAT")) {
		p.advance()
		analyze = true
		format = "TREE" // MySQL's EXPLAIN ANALYZE prints the tree
	}
	if isKeywordIdentifier(p.current(), "FORMAT") && p.peek().Type == TokenEq {
		p.advance()
		p.advance()
		format = strings.ToUpper(strings.Trim(p.current().Literal, "'\""))
		p.advance() // the format name
	}

	// EXPLAIN t [col] is DESCRIBE t [col], as in MySQL.
	if p.current().Type == TokenIdentifier {
		p.pos--
		return p.parseDescribe()
	}
	// Parse the inner statement (SELECT, INSERT, UPDATE, DELETE)
	innerStmt, err := p.parseStatement()
	if err != nil {
		return nil, fmt.Errorf("error parsing EXPLAIN statement: %w", err)
	}

	return &ExplainStmt{Statement: innerStmt, Format: format, Analyze: analyze}, nil
}

// checkTransactionCharacteristics checks SET [scope] TRANSACTION's
// characteristics (tokens from start to the current one) against MySQL's
// grammar: ISOLATION LEVEL level, READ WRITE or READ ONLY, comma
// separated, at most one isolation level and one access mode (1064 at
// the first token that breaks it).
func (p *Parser) checkTransactionCharacteristics(start int) error {
	toks := p.tokens[start:p.pos]
	word := func(i int) string {
		if i >= len(toks) || toks[i].Quoted || toks[i].Type == TokenString {
			return ""
		}
		return strings.ToUpper(toks[i].Literal)
	}
	i := 0
	switch word(0) {
	case "GLOBAL", "SESSION", "LOCAL", "PERSIST", "PERSIST_ONLY":
		i++
	}
	if word(i) != "TRANSACTION" {
		return nil
	}
	i++
	fail := func(at int) error {
		tok := Token{Type: TokenEOF}
		if at < len(toks) {
			tok = toks[at]
		}
		return syntaxErrorAt(errors.New("invalid SET TRANSACTION characteristics"), p.input, tok)
	}
	isolation, access := false, false
	for {
		switch word(i) {
		case "ISOLATION":
			if isolation || word(i+1) != "LEVEL" {
				return fail(i)
			}
			isolation = true
			switch word(i + 2) {
			case "SERIALIZABLE":
				i += 3
			case "READ":
				if w := word(i + 3); w != "COMMITTED" && w != "UNCOMMITTED" {
					return fail(i + 3)
				}
				i += 4
			case "REPEATABLE":
				if word(i+3) != "READ" {
					return fail(i + 3)
				}
				i += 4
			default:
				return fail(i + 2)
			}
		case "READ":
			if access {
				return fail(i)
			}
			if w := word(i + 1); w != "ONLY" && w != "WRITE" {
				return fail(i + 1)
			}
			access = true
			i += 2
		default:
			return fail(i)
		}
		if i >= len(toks) {
			return nil
		}
		if toks[i].Type != TokenComma {
			return fail(i)
		}
		i++
	}
}

// parseSetVar parses SET <variable> = <value> (for MySQL compatibility)
func (p *Parser) parseSetVar() (Statement, error) {
	p.advance() // consume SET
	// SET @v := expr is SET @v = expr.
	for i := p.pos; i < len(p.tokens) && p.tokens[i].Type != TokenSemicolon; i++ {
		if p.tokens[i].Type == TokenAssign {
			p.tokens[i].Type = TokenEq
			p.tokens[i].Literal = "="
		}
	}
	start := p.pos
	assignments := p.parseSetAssignments()
	p.pos = start

	varParts := []string{}
	for p.current().Type != TokenEq && p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		varParts = append(varParts, setTokenText(p.current()))
		p.advance()
	}

	varName := strings.Join(varParts, " ")

	if p.current().Type != TokenEq {
		if err := p.checkTransactionCharacteristics(start); err != nil {
			return nil, err
		}
		return &SetVarStmt{Variable: varName, Value: ""}, nil
	}

	p.advance() // consume =

	valueParts := []string{}
	for p.current().Type != TokenSemicolon && p.current().Type != TokenEOF {
		valueParts = append(valueParts, setTokenText(p.current()))
		p.advance()
	}

	return &SetVarStmt{Variable: varName, Value: strings.Join(valueParts, " "), Assignments: assignments}, nil
}

// setTokenText returns a token as SQL text; string literals keep their
// quotes so the value text can be parsed again ('a b' stays a string).
func setTokenText(tok Token) string {
	if tok.Type == TokenString {
		return "'" + strings.ReplaceAll(tok.Literal, "'", "''") + "'"
	}
	return tok.Literal
}

// joinSetName joins a SET target's tokens with spaces, but a qualified
// name's period without them (NEW.note, as MySQL's 1193 writes it).
func joinSetName(parts []string) string {
	return strings.ReplaceAll(strings.Join(parts, " "), " . ", ".")
}

// parseSetAssignments parses `name = expression [, ...]` up to the end of
// the statement, or returns nil when the SET has another form.
func (p *Parser) parseSetAssignments() []*SetAssignment {
	var out []*SetAssignment
	for {
		var name []string
		for p.current().Type != TokenEq && p.current().Type != TokenComma &&
			p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
			name = append(name, p.current().Literal)
			p.advance()
		}
		if len(name) == 0 || p.current().Type != TokenEq {
			return nil
		}
		p.advance()
		value, err := p.parseExpression()
		if err != nil {
			return nil
		}
		out = append(out, &SetAssignment{Name: joinSetName(name), Value: value})
		if !p.match(TokenComma) {
			break
		}
	}
	if p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		return nil
	}
	return out
}

// parseUnion parses UNION [ALL] SELECT ... chains (backward compat wrapper).
//
//nolint:unused // retained for parser compatibility tests.
func (p *Parser) parseUnion(left Statement) (Statement, error) {
	return p.parseSetOp(left)
}

// parseSetOp parses UNION/INTERSECT/EXCEPT [ALL] SELECT ... chains with
// standard precedence: INTERSECT binds tighter than UNION/EXCEPT, which are
// left-associative between themselves. A trailing ORDER BY/LIMIT/OFFSET on
// the final operand is relocated to the enclosing set-operation node.
// rejectMidChainOrderBy enforces the standard rule that ORDER BY is only
// legal after the final SELECT of a set-operation chain: an operand followed
// by another set operation must not carry its own ORDER BY (the parser
// previously accepted it and the executor silently dropped it — only the
// chain-level ORDER BY is applied). LIMIT and OFFSET are refused the
// same way, as MySQL's grammar refuses them (SELECT a FROM t LIMIT 1
// UNION SELECT 3 is 1064; the branch's limit was applied): a branch
// needing them is parenthesized.
func rejectMidChainOrderBy(operand Statement) error {
	switch s := operand.(type) {
	case *SelectStmt:
		if len(s.OrderBy) > 0 {
			return fmt.Errorf("ORDER BY must appear after the final SELECT in a set operation")
		}
		if s.Limit != nil || s.Offset != nil {
			return fmt.Errorf("LIMIT must appear after the final SELECT in a set operation")
		}
	case *UnionStmt:
		if len(s.OrderBy) > 0 {
			return fmt.Errorf("ORDER BY must appear after the final SELECT in a set operation")
		}
		if s.Limit != nil || s.Offset != nil {
			return fmt.Errorf("LIMIT must appear after the final SELECT in a set operation")
		}
	}
	return nil
}

func (p *Parser) parseSetOp(left Statement) (Statement, error) {
	for {
		switch {
		case p.current().Type == TokenUnion || p.current().Type == TokenExcept:
			if err := rejectMidChainOrderBy(left); err != nil {
				return nil, err
			}
			op := SetOpUnion
			opName := "UNION"
			if p.current().Type == TokenExcept {
				op = SetOpExcept
				opName = "EXCEPT"
			}
			p.advance() // consume UNION/EXCEPT

			all := false
			if p.current().Type == TokenAll {
				all = true
				p.advance() // consume ALL
			} else if p.current().Type == TokenDistinct {
				p.advance() // UNION DISTINCT is UNION
			}

			var rsel *SelectStmt
			var err error
			switch {
			case p.isParenthesizedQuery():
				rsel, err = p.parseParenthesizedQuery()
			case p.current().Type == TokenSelect:
				rsel, err = p.parseSelect()
			case p.current().Type == TokenTable: // ... UNION TABLE t
				rsel, err = p.parseTableStatement()
			case p.current().Type == TokenValues: // ... UNION VALUES ROW(...)
				rsel, err = p.parseValuesStatement()
			default:
				return nil, fmt.Errorf("expected SELECT after %s", opName)
			}
			if err != nil {
				return nil, err
			}
			var right Statement = rsel
			// INTERSECT binds tighter than UNION/EXCEPT: fold any following
			// INTERSECT chain into this operand before combining with left.
			for p.current().Type == TokenIntersect {
				if err := rejectMidChainOrderBy(right); err != nil {
					return nil, err
				}
				if right, err = p.foldIntersect(right); err != nil {
					return nil, err
				}
			}

			left = p.foldSetOp(left, right, op, all)

		case p.current().Type == TokenIntersect:
			if err := rejectMidChainOrderBy(left); err != nil {
				return nil, err
			}
			var err error
			if left, err = p.foldIntersect(left); err != nil {
				return nil, err
			}

		default:
			return p.orderSetOpByExpressions(left), nil
		}
	}
}

// orderSetOpByExpressions wraps a set operation whose ORDER BY has an
// expression (not a result column name or position) as SELECT * FROM (set
// operation) AS __derived_n ORDER BY ... LIMIT ..., whose outer query
// evaluates expressions and correlated subqueries over each result row.
// MySQL allows them (Flarum orders its discussion union by is_sticky AND
// NOT EXISTS (SELECT ... WHERE d.discussion_id = id) DESC); the set
// operation paths sort by named columns only.
func (p *Parser) orderSetOpByExpressions(st Statement) Statement {
	u, ok := st.(*UnionStmt)
	if !ok {
		return st
	}
	needs := false
	for _, ob := range u.OrderBy {
		switch ob.Expr.(type) {
		case *Identifier, *NumberLiteral:
		default:
			needs = true
		}
	}
	if !needs {
		return st
	}
	orderBy, limit, offset := u.OrderBy, u.Limit, u.Offset
	u.OrderBy, u.Limit, u.Offset = nil, nil, nil
	alias := p.nextDerivedTableAlias()
	return &SelectStmt{
		Columns: []Expression{&StarExpr{}},
		From:    &TableRef{Name: alias, Alias: alias, SubqueryStmt: u},
		OrderBy: orderBy,
		Limit:   limit,
		Offset:  offset,
	}
}

// foldIntersect consumes `INTERSECT [ALL] SELECT ...` and combines it with
// left at INTERSECT precedence.
func (p *Parser) foldIntersect(left Statement) (Statement, error) {
	p.advance() // consume INTERSECT

	all := false
	if p.current().Type == TokenAll {
		all = true
		p.advance() // consume ALL
	} else if p.current().Type == TokenDistinct {
		p.advance() // INTERSECT DISTINCT is INTERSECT
	}

	var right *SelectStmt
	var err error
	switch {
	case p.isParenthesizedQuery():
		right, err = p.parseParenthesizedQuery()
	case p.current().Type == TokenSelect:
		right, err = p.parseSelect()
	case p.current().Type == TokenTable:
		right, err = p.parseTableStatement()
	case p.current().Type == TokenValues:
		right, err = p.parseValuesStatement()
	default:
		return nil, fmt.Errorf("expected SELECT after INTERSECT")
	}
	if err != nil {
		return nil, err
	}

	return p.foldSetOp(left, right, SetOpIntersect, all), nil
}

// foldSetOp builds the UnionStmt node for one set operation and relocates the
// right operand's trailing ORDER BY/LIMIT/OFFSET to the new node (they belong
// to the whole chain; hoisting through nested nodes keeps them on the
// outermost operation, matching the pre-precedence behavior).
func (p *Parser) foldSetOp(left Statement, right Statement, op SetOpType, all bool) Statement {
	stmt := &UnionStmt{
		Left:  left,
		Right: right,
		All:   all,
		Op:    op,
	}
	markSetOpBranchItems(left)
	markSetOpBranchItems(right)
	switch r := right.(type) {
	case *SelectStmt:
		if r.OrderBy != nil {
			stmt.OrderBy = r.OrderBy
			r.OrderBy = nil
		}
		if r.Limit != nil {
			stmt.Limit = r.Limit
			r.Limit = nil
		}
		if r.Offset != nil {
			stmt.Offset = r.Offset
			r.Offset = nil
		}
	case *UnionStmt:
		if r.OrderBy != nil {
			stmt.OrderBy = r.OrderBy
			r.OrderBy = nil
		}
		if r.Limit != nil {
			stmt.Limit = r.Limit
			r.Limit = nil
		}
		if r.Offset != nil {
			stmt.Offset = r.Offset
			r.Offset = nil
		}
	}
	return stmt
}

// parseDMLOrderLimit parses MySQL's optional ORDER BY ... LIMIT n tail of a
// single-table UPDATE or DELETE.
func (p *Parser) parseDMLOrderLimit() ([]*OrderByExpr, Expression, error) {
	var orderBy []*OrderByExpr
	if p.current().Type == TokenOrder {
		p.advance()
		if _, err := p.expect(TokenBy); err != nil {
			return nil, nil, err
		}
		list, err := p.parseOrderByList()
		if err != nil {
			return nil, nil, err
		}
		orderBy = list
	}
	var limit Expression
	if p.match(TokenLimit) {
		expr, err := p.rowCount()
		if err != nil {
			return nil, nil, err
		}
		limit = expr
	}
	return orderBy, limit, nil
}

// maxRowCount is the row count a LIMIT or OFFSET literal past it stands
// for: no result has more rows, and sums of two stay in range.
const maxRowCount = 1 << 62

// capRowCountLiteral caps an integer literal LIMIT/OFFSET larger than
// maxRowCount. MySQL documents LIMIT 18446744073709551615 (2^64-1) as
// "all rows from the offset", and Laravel and Doctrine send it for an
// offset without a limit; it failed with "LIMIT must be a non-negative
// integer".
// negativeRowCount reports a LIMIT/OFFSET written as a negative number,
// which MySQL's grammar refuses (1064): LIMIT -1 was accepted and failed
// at run time with another error.
func negativeRowCount(e Expression) bool {
	switch x := e.(type) {
	case *NumberLiteral:
		return x.Value < 0 || strings.HasPrefix(x.Raw, "-")
	case *UnaryExpr:
		_, num := x.Expr.(*NumberLiteral)
		return num && x.Operator == TokenMinus
	}
	return false
}

// rowCount parses a LIMIT or OFFSET value.
func (p *Parser) rowCount() (Expression, error) {
	start := p.current() // a refused count is reported where it starts
	e, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	if negativeRowCount(e) {
		return nil, syntaxErrorAt(fmt.Errorf("syntax error: LIMIT and OFFSET take a non-negative number"), p.input, start)
	}
	if _, isText := e.(*StringLiteral); isText {
		// MySQL's grammar takes integers, placeholders and routine
		// variables only: LIMIT 'a' is 1064 (it failed when run, 1105).
		return nil, syntaxErrorAt(fmt.Errorf("syntax error: LIMIT and OFFSET take a number"), p.input, start)
	}
	return capRowCountLiteral(e), nil
}

func capRowCountLiteral(e Expression) Expression {
	n, ok := e.(*NumberLiteral)
	if !ok || n.Raw == "" || strings.ContainsAny(n.Raw, ".eExX-") || n.Value < maxRowCount {
		return e
	}
	return &NumberLiteral{Value: maxRowCount, Raw: strconv.FormatInt(maxRowCount, 10)}
}

// parseOrderLimitOffset parses ORDER BY, LIMIT (MySQL's `LIMIT offset,
// count` too) and OFFSET into stmt.
func (p *Parser) parseOrderLimitOffset(stmt *SelectStmt) error {
	// ORDER BY
	if p.match(TokenOrder) {
		if _, err := p.expect(TokenBy); err != nil {
			return err
		}
		orderBy, err := p.parseOrderByList()
		if err != nil {
			return err
		}
		stmt.OrderBy = orderBy
	}

	// LIMIT
	if p.match(TokenLimit) {
		if !p.match(TokenAll) {
			limit, err := p.rowCount()
			if err != nil {
				return err
			}
			stmt.Limit = limit
			// MySQL LIMIT offset, count.
			if p.match(TokenComma) {
				count, err := p.rowCount()
				if err != nil {
					return err
				}
				stmt.Offset, stmt.Limit = limit, count
			}
		}
	}

	// OFFSET
	if p.match(TokenOffset) {
		offset, err := p.rowCount()
		if err != nil {
			return err
		}
		stmt.Offset = offset
	}
	return nil
}

// derivedQueryAhead reports whether `(` opens a derived table whose query
// starts with a parenthesized query: FROM ((SELECT ...) UNION (SELECT ...)) t.
func (p *Parser) derivedQueryAhead() bool {
	if p.current().Type != TokenLParen {
		return false
	}
	p.pos++
	ok := p.isParenthesizedQuery() || p.current().Type == TokenValues || p.current().Type == TokenTable
	p.pos--
	return ok
}

// joinGroupOfDerived reports whether the `(` the parser is at opens a
// derived table that starts a parenthesized join rather than a
// parenthesized query: in FROM ((SELECT ...) AS a JOIN t ON ...) the
// derived table's closing `)` is followed by its alias or a join, where a
// query would be followed by `)` or a set operation.
func (p *Parser) joinGroupOfDerived() bool {
	depth := 0
	for i := p.pos; i < len(p.tokens); i++ {
		switch p.tokens[i].Type {
		case TokenLParen:
			depth++
		case TokenRParen:
			depth--
			if depth == 0 {
				if i+1 >= len(p.tokens) {
					return false
				}
				switch next := p.tokens[i+1]; next.Type {
				case TokenAs, TokenIdentifier, TokenComma, TokenJoin, TokenInner, TokenLeft, TokenRight,
					TokenCross, TokenFull, TokenNatural:
					return true
				default:
					return strings.EqualFold(next.Literal, "STRAIGHT_JOIN")
				}
			}
		case TokenEOF:
			return false
		}
	}
	return false
}

// isParenthesizedQuery reports whether the parser is at `(` opening a
// query: one or more `(` followed by SELECT or WITH.
func (p *Parser) isParenthesizedQuery() bool {
	i := p.pos
	for i < len(p.tokens) && p.tokens[i].Type == TokenLParen {
		i++
	}
	return i > p.pos && i < len(p.tokens) && (p.tokens[i].Type == TokenSelect || p.tokens[i].Type == TokenWith)
}

// parseParenthesizedQuery parses `( query )`, where query is a SELECT, a
// set operation or another parenthesized query, as SELECT * FROM (query)
// AS __derived_n: the inner ORDER BY and LIMIT stay with it, as MySQL
// scopes them in `(SELECT ... LIMIT 2) UNION (SELECT ... LIMIT 1)`, which
// ORMs build for unions of sliced querysets (it was a parse error). An
// ORDER BY / LIMIT after the closing parenthesis is parsed into the
// wrapper, so a set operation takes it as its own (foldSetOp).
func (p *Parser) parseParenthesizedQuery() (*SelectStmt, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	var inner Statement
	switch {
	case p.isParenthesizedQuery():
		sel, err := p.parseParenthesizedQuery()
		if err != nil {
			return nil, err
		}
		inner = sel
	case p.current().Type == TokenSelect:
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		inner = sel
	case p.current().Type == TokenWith:
		st, err := p.parseWith()
		if err != nil {
			return nil, err
		}
		inner = st
		// A derived table cannot run CTEs (they execute only as top-level
		// statements): non-recursive ones are inlined as derived tables.
		if with, ok := st.(*SelectStmtWithCTE); ok && !with.IsRecursive && with.Select != nil {
			if err := inlineCTEs(with.Select, with.CTEs); err != nil {
				return nil, err
			}
			inner = with.Select
		}
	default:
		return nil, fmt.Errorf("expected SELECT after (")
	}
	switch p.current().Type {
	case TokenUnion, TokenIntersect, TokenExcept:
		st, err := p.parseSetOp(inner)
		if err != nil {
			return nil, err
		}
		inner = st
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	alias := p.nextDerivedTableAlias()
	wrapper := &SelectStmt{Columns: []Expression{&StarExpr{}}}
	if sel, ok := inner.(*SelectStmt); ok {
		wrapper.From = &TableRef{Name: alias, Alias: alias, Subquery: sel}
	} else {
		wrapper.From = &TableRef{Name: alias, Alias: alias, SubqueryStmt: inner}
	}
	if err := p.parseOrderLimitOffset(wrapper); err != nil {
		return nil, err
	}
	// (SELECT ...) INTO @v: placeInto refuses it where MySQL does (3954).
	if p.current().Type == TokenInto {
		p.advance()
		if err := p.parseSelectInto(wrapper); err != nil {
			return nil, err
		}
	}
	return wrapper, nil
}

// showIndexFilter finishes SHOW INDEX|INDEXES|KEYS FROM t with its
// optional WHERE condition on the result columns (Key_name, ...), which
// MySQL accepts and schema tools use.
func (p *Parser) showIndexFilter(table string) (Statement, error) {
	stmt := &ShowIndexStmt{Table: table}
	if p.current().Type == TokenWhere {
		_, where, err := p.parseShowFilter()
		if err != nil {
			return nil, err
		}
		stmt.Where = where
	}
	return stmt, nil
}

// parseColumnNameList parses (name, ...).
func (p *Parser) parseColumnNameList() ([]string, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	var names []string
	for {
		tok := p.current()
		if tok.Literal == "" || tok.Type == TokenEOF || tok.Type == TokenRParen || tok.Type == TokenComma {
			return nil, fmt.Errorf("expected a column name")
		}
		p.advance()
		names = append(names, tok.Literal)
		if !p.match(TokenComma) {
			break
		}
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return names, nil
}

// readsTableNamed reports whether q reads a table named name.
func readsTableNamed(q Statement, name string) bool {
	for _, t := range TablesReadBy(q) {
		if strings.EqualFold(t, name) {
			return true
		}
	}
	return false
}

// queryColumnCount is the number of columns q's select list names (its
// first branch's for a set operation); ok is false with a *.
func queryColumnCount(q Statement) (int, bool) {
	switch s := q.(type) {
	case *SelectStmtWithCTE:
		return queryColumnCount(s.Select)
	case *UnionStmt:
		return queryColumnCount(s.Left)
	case *SelectStmt:
		for _, c := range s.Columns {
			if _, star := c.(*StarExpr); star {
				return 0, false
			}
		}
		return len(s.Columns), true
	}
	return 0, false
}

// errColumnListCount is MySQL's 1353.
var errColumnListCount = fmt.Errorf("In definition of view, derived table or common table expression, SELECT list and column names list have different column counts") //nolint:staticcheck // MySQL's message

// renameQueryColumns gives the result columns of q the names of a derived
// column list, as aliases on its select list (the first branch of a set
// operation, which names the result; the inner query of a parenthesized
// one). A select list with * is refused: its columns are not known here.
func renameQueryColumns(q Statement, names []string) error {
	switch s := q.(type) {
	case *SelectStmtWithCTE:
		return renameQueryColumns(s.Select, names)
	case *UnionStmt:
		return renameQueryColumns(s.Left, names)
	case *SelectStmt:
		if len(s.Columns) == 1 && s.From != nil && strings.HasPrefix(s.From.Alias, "__derived_") {
			if _, star := s.Columns[0].(*StarExpr); star {
				// SELECT * FROM (query) AS __derived_n: a parenthesized query.
				if s.From.SubqueryStmt != nil {
					return renameQueryColumns(s.From.SubqueryStmt, names)
				}
				if s.From.Subquery != nil {
					return renameQueryColumns(s.From.Subquery, names)
				}
			}
		}
		for _, c := range s.Columns {
			if _, star := c.(*StarExpr); star {
				return fmt.Errorf("a derived column list needs a select list without *")
			}
		}
		if len(s.Columns) != len(names) {
			return errColumnListCount
		}
		for i, c := range s.Columns {
			if a, ok := c.(*AliasExpr); ok {
				c = a.Expr
			}
			s.Columns[i] = &AliasExpr{Expr: c, Alias: names[i]}
		}
		return nil
	}
	return fmt.Errorf("a derived column list is not supported for this query")
}

// MySQL 8.0's table value constructors. `VALUES ROW(1, 'x'), ROW(2, 'y')`
// is a query whose columns are named column_0, column_1, ...; `TABLE t`
// is SELECT * FROM t. Both may take ORDER BY and LIMIT and stand as a
// derived table, (VALUES ROW(1, 2)) AS t (a, b). They are parsed into
// SELECT * FROM (<rows as SELECTs joined by UNION ALL>) AS __derived_n
// and SELECT * FROM t.

// parseValuesStatement parses VALUES ROW(...) [, ROW(...)] ... [ORDER BY]
// [LIMIT].
func (p *Parser) parseValuesStatement() (*SelectStmt, error) {
	if _, err := p.expect(TokenValues); err != nil {
		return nil, err
	}
	var body Statement
	width, rows := -1, 0
	for {
		// Every row is ROW(...): MySQL's table value constructor takes no
		// bare (...) lists.
		if _, err := p.expect(TokenRow); err != nil {
			return nil, syntaxErrorAt(err, p.input, p.current())
		}
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}
		if p.current().Type == TokenRParen {
			return nil, fmt.Errorf("Each row of a VALUES clause must have at least one column, unless when used as source in an INSERT statement.") //nolint:staticcheck // MySQL's message (3942)
		}
		values, err := p.parseExpressionList()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		rows++
		if width >= 0 && len(values) != width {
			return nil, fmt.Errorf("Column count doesn't match value count at row %d", rows) //nolint:staticcheck // MySQL's message (1136)
		}
		width = len(values)
		row := &SelectStmt{Columns: values}
		if body == nil {
			cols := make([]Expression, len(values))
			for i, v := range values {
				cols[i] = &AliasExpr{Expr: v, Alias: fmt.Sprintf("column_%d", i)}
			}
			row.Columns = cols
			body = row
		} else {
			body = &UnionStmt{Left: body, Right: row, All: true, Op: SetOpUnion}
		}
		if !p.match(TokenComma) {
			break
		}
	}
	ref := &TableRef{}
	switch b := body.(type) {
	case *SelectStmt:
		ref.Subquery = b
	default:
		ref.SubqueryStmt = b
	}
	ref.Alias = p.nextDerivedTableAlias()
	ref.Name = ref.Alias
	wrapper := &SelectStmt{Columns: []Expression{&StarExpr{}}, From: ref}
	if err := p.parseOrderLimitOffset(wrapper); err != nil {
		return nil, err
	}
	return wrapper, nil
}

// parseTableStatement parses TABLE t [ORDER BY] [LIMIT].
func (p *Parser) parseTableStatement() (*SelectStmt, error) {
	if _, err := p.expect(TokenTable); err != nil {
		return nil, err
	}
	name := p.current()
	if name.Literal == "" || name.Type == TokenEOF {
		return nil, fmt.Errorf("expected a table name after TABLE")
	}
	p.advance()
	stmt := &SelectStmt{Columns: []Expression{&StarExpr{}}, From: &TableRef{Name: name.Literal}}
	if p.match(TokenDot) { // schema.table: the engine has one database
		tbl := p.current()
		p.advance()
		stmt.From.Name = tbl.Literal
	}
	if err := p.parseOrderLimitOffset(stmt); err != nil {
		return nil, err
	}
	return stmt, nil
}

// resolveDeleteUsingTarget handles DELETE FROM t USING table_references,
// where t names a table or alias of the references (MySQL's multi-table
// syntax; Mattermost writes DELETE FROM tm USING ThreadMemberships AS tm
// JOIN ...): the target becomes that table under its alias and leaves the
// USING list, which keeps the other tables. It used to be looked up as a
// table named tm.
func resolveDeleteUsingTarget(stmt *DeleteStmt) {
	if stmt.Alias != "" {
		return
	}
	joined := map[*TableRef]bool{}
	for _, j := range stmt.Joins {
		if j != nil {
			joined[j.Table] = true
		}
	}
	for i, ref := range stmt.Using {
		if ref == nil || joined[ref] || ref.Subquery != nil || ref.SubqueryStmt != nil {
			continue
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		if !strings.EqualFold(name, stmt.Table) {
			continue
		}
		stmt.Table, stmt.Alias = ref.Name, ref.Alias
		stmt.Using = append(stmt.Using[:i:i], stmt.Using[i+1:]...)
		return
	}
}

// showRoutineCode parses SHOW PROCEDURE|FUNCTION CODE name (the current
// token is CODE), which MySQL release builds refuse with 1289.
func (p *Parser) showRoutineCode() error {
	p.advance() // CODE
	if _, err := p.expect(TokenIdentifier); err != nil {
		return err
	}
	if p.match(TokenDot) {
		if _, err := p.expect(TokenIdentifier); err != nil {
			return err
		}
	}
	if t := p.current(); t.Type != TokenEOF && t.Type != TokenSemicolon {
		return syntaxErrorAt(fmt.Errorf("unexpected %s", t.Literal), p.input, t)
	}
	return errors.New("The 'SHOW PROCEDURE|FUNCTION CODE' feature is disabled; you need MySQL built with '--with-debug' to have it working") //nolint:staticcheck // MySQL's message (1289)
}

// nameCastItems gives a CAST that is a whole select item its item name
// (CastExpr.ItemName: the alias, else the text), which MySQL's warnings
// for it name.
func nameCastItems(columns []Expression, texts []string) {
	for i, col := range columns {
		switch x := col.(type) {
		case *CastExpr:
			if i < len(texts) {
				x.ItemName = texts[i]
			}
		case *AliasExpr:
			if c, ok := x.Expr.(*CastExpr); ok {
				c.ItemName = x.Alias
			}
		}
	}
}

// adjacentStrings reports tokens [from, to) that are all string tokens:
// adjacent literals MySQL concatenates.
func (p *Parser) adjacentStrings(from, to int) bool {
	for i := from; i < to; i++ {
		if p.tokens[i].Type != TokenString {
			return false
		}
	}
	return true
}
