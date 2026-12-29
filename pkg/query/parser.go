package query

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/util"
)

// Parser parses SQL tokens into an AST
type Parser struct {
	tokens           []Token
	pos              int
	placeholderCount int // Counter for auto-assigning placeholder indices
	// selectDepth is the nesting of the query blocks being parsed
	// (parseSelect), held to MySQL's limit (maxSelectNesting).
	selectDepth int
	// lookahead keeps an expression a keyword-form look-ahead (TRIM ...
	// FROM, SUBSTRING ... FROM) parsed before backtracking, by its start
	// position, for the plain argument list to reuse: parsed again, each
	// nested call doubled the work (SUBSTRING(SUBSTRING(...), 1, 2) 18
	// deep took 0.4 s).
	lookahead              map[int]lookaheadParse
	derivedAliasCount      int // Counter for generated aliases on anonymous derived tables
	depth                  int
	strict                 bool // When true, expect() errors instead of silently advancing on known-token mismatches
	stopAtMatchAgainstMode bool
	variables              func(name string) (interface{}, bool) // ParseWithVariables
	userVars               UserVariables                         // ParseOptions.UserVariables
	input                  string                                // the SQL text, for result column names
	noBackslashEscapes     bool                                  // ParseOptions.NoBackslashEscapes
	mysqlGroupConcat       bool                                  // ParseOptions.MySQLGroupConcat
	highNotPrecedence      bool                                  // ParseOptions.HighNotPrecedence
	// conditions maps the names of DECLARE ... CONDITION to the handler
	// conditions they stand for ("ERRNO:1136", "SQLSTATE:42S98").
	conditions map[string]string
	// indexColumnOptions are the key part options of the last index
	// column list parsed (parseIndexColumnList), nil when it had none.
	indexColumnOptions []string
	// indexComment is the COMMENT of the index options skipIndexOptions
	// read last (reset by the callers that keep it), indexInvisible its
	// INVISIBLE and indexParser its WITH PARSER name.
	indexComment   string
	indexInvisible bool
	indexParser    string
	// windowErr is the statement's named window error (namedWindowError),
	// which Parse returns.
	windowErr error
}

// NewParser creates a new parser for the given tokens
func NewParser(tokens []Token) *Parser {
	return &Parser{
		tokens:    stripSchemaQualifiers(expandNamedWindows(tokens)),
		pos:       0,
		userVars:  newUserVariablesFor(tokens),
		windowErr: windowErrorOf(tokens),
	}
}

// windowErrorOf is namedWindowError for statements that name a window.
func windowErrorOf(tokens []Token) error {
	for i, t := range tokens {
		if (t.Type == TokenWindow || t.Type == TokenOver) && i+1 < len(tokens) {
			return namedWindowError(tokens)
		}
	}
	return nil
}

// NewParserStrict creates a parser in strict mode that errors on malformed token sequences
// rather than silently tolerating mismatches.
// It preprocesses the tokens like NewParser: without that, the MySQL
// server's COM_STMT_PREPARE check (which uses it) rejected schema-qualified
// names such as INSERT INTO `app`.`User` (every Prisma write).
func NewParserStrict(tokens []Token) *Parser {
	return &Parser{
		tokens:    stripSchemaQualifiers(expandNamedWindows(tokens)),
		pos:       0,
		strict:    true,
		userVars:  newUserVariablesFor(tokens),
		windowErr: windowErrorOf(tokens),
	}
}

const (
	maxParserDepth     = 200
	maxParserListItems = 1 << 20 // IN lists and VALUES rows: ORMs send lists of many thousands
)

// toUpperFast is deprecated: use util.ToUpperFast.
func toUpperFast(s string) string { return util.ToUpperFast(s) }

func (p *Parser) enterDepth() error {
	if p.depth+1 > maxParserDepth {
		return fmt.Errorf("expression nesting depth exceeds maximum (%d)", maxParserDepth)
	}
	p.depth++
	return nil
}

func (p *Parser) leaveDepth() {
	p.depth--
}

// Parse parses the tokens and returns a statement. After the statement is
// parsed, any remaining tokens other than trailing semicolons are rejected —
// previously trailing garbage (e.g. `DELETE FROM t WHERE id = 1 SOME GARBAGE`)
// was silently ignored and the truncated statement executed.
func (p *Parser) Parse() (Statement, error) {
	if p.windowErr != nil {
		return nil, p.windowErr
	}
	stmt, err := p.parseStatement()
	if err != nil {
		return nil, syntaxErrorAt(err, p.input, p.current())
	}
	if err := p.expectStatementEnd(); err != nil {
		return nil, syntaxErrorAt(err, p.input, p.current())
	}
	if err := identifierNameError(stmt); err != nil {
		return nil, err
	}
	return p.placeInto(stmt) // into_placement.go
}

// parseStatement parses a single statement starting at the current token and
// leaves the parser positioned after it. Used by Parse (which additionally
// requires end-of-input) and by nested-statement contexts (procedure bodies,
// EXPLAIN, trigger bodies) where more tokens legitimately follow.
func (p *Parser) parseStatement() (Statement, error) {
	// Reset placeholder counter for each parse
	p.placeholderCount = 0
	p.derivedAliasCount = 0

	if p.current().Type == TokenEOF {
		return nil, fmt.Errorf("empty statement")
	}

	// START TRANSACTION is an alias for BEGIN, used by drivers/ORMs (e.g.
	// go-sql-driver for db.Begin()). START lexes as an identifier; parseBegin
	// consumes the leading keyword and the TRANSACTION token uniformly.
	if p.current().Type == TokenIdentifier && toUpperFast(p.current().Literal) == "START" &&
		p.peek().Type == TokenTransaction {
		return p.parseBegin()
	}

	if p.isGetDiagnostics() {
		return p.parseGetDiagnostics()
	}
	if isKeywordIdentifier(p.current(), "SIGNAL") || isKeywordIdentifier(p.current(), "RESIGNAL") {
		return p.parseSignal()
	}
	if op, ok := p.tableMaintenanceOp(); ok {
		return p.parseTableMaintenance(op)
	}
	if p.serverAdminAhead() {
		return p.parseServerAdmin() // server_admin.go
	}
	if isKeywordIdentifier(p.current(), "HELP") && p.peek().Type == TokenString {
		return p.parseHelp()
	}
	if isKeywordIdentifier(p.current(), "HANDLER") && p.peek().Type == TokenIdentifier {
		return p.parseHandler()
	}
	if isKeywordIdentifier(p.current(), "CACHE") && p.peek().Type == TokenIndex {
		return p.parseKeyCacheStmt("ASSIGN_TO_KEYCACHE")
	}
	if isKeywordIdentifier(p.current(), "LOAD") && p.peek().Type == TokenIndex {
		return p.parseKeyCacheStmt("PRELOAD_KEYS")
	}
	if stmt, ok, err := p.parsePreparedSQLStatement(); ok {
		return stmt, err
	}
	if isKeywordIdentifier(p.current(), "LOAD") && (isKeywordIdentifier(p.peek(), "DATA") || p.peek().Literal != "" && strings.EqualFold(p.peek().Literal, "DATA")) {
		return p.parseLoadData()
	}

	switch p.current().Type {
	case TokenWith:
		return p.parseWith()
	case TokenSelect:
		stmt, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		// Check for set operations (UNION/INTERSECT/EXCEPT) after SELECT
		if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
			return p.parseSetOp(stmt)
		}
		return stmt, nil
	case TokenLParen:
		if p.isParenthesizedQuery() {
			stmt, err := p.parseParenthesizedQuery()
			if err != nil {
				return nil, err
			}
			if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
				return p.parseSetOp(stmt)
			}
			return stmt, nil
		}
		return nil, fmt.Errorf("unexpected token: %s", p.current().Literal)
	case TokenValues, TokenTable:
		// TABLE t and VALUES ROW(...) are query expressions: a set
		// operation may follow (TABLE a UNION TABLE b).
		var stmt *SelectStmt
		var err error
		if p.current().Type == TokenValues {
			stmt, err = p.parseValuesStatement()
		} else {
			stmt, err = p.parseTableStatement()
		}
		if err != nil {
			return nil, err
		}
		if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
			return p.parseSetOp(stmt)
		}
		return stmt, nil
	case TokenInsert:
		return p.parseInsert()
	case TokenReplace:
		return p.parseReplace()
	case TokenUpdate:
		return withTableLimit(p.parseUpdate())
	case TokenDelete:
		return withTableLimit(p.parseDelete())
	case TokenTruncate:
		return p.parseTruncate()
	case TokenCreate:
		return p.parseCreate()
	case TokenDrop:
		return p.parseDrop()
	case TokenBegin:
		return p.parseBegin()
	case TokenCommit:
		return p.parseCommit()
	case TokenRollback:
		return p.parseRollback()
	case TokenSavepoint:
		return p.parseSavepoint()
	case TokenRelease:
		return p.parseRelease()
	case TokenCall:
		return p.parseCall()
	case TokenVacuum:
		return p.parseVacuum()
	case TokenAnalyze:
		return p.parseAnalyze()
	case TokenRefresh:
		return p.parseRefresh()
	case TokenAlter:
		if isKeywordIdentifier(p.peek(), "DATABASE") || isKeywordIdentifier(p.peek(), "SCHEMA") {
			return p.parseAlterDatabase()
		}
		if routineWord(p.peek(), "EVENT") {
			p.advance() // ALTER
			return p.parseAlterEvent()
		}
		if p.alterViewAhead() {
			return p.parseAlterView()
		}
		if next := p.peek(); next.Type == TokenProcedure || routineWord(next, "FUNCTION") {
			p.advance() // ALTER
			isFunction := p.current().Type != TokenProcedure
			p.advance()
			name, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			if p.match(TokenDot) { // db.name
				if name, err = p.expect(TokenIdentifier); err != nil {
					return nil, err
				}
			}
			start, startPos := p.current(), p.pos
			p.skipRoutineCharacteristics()
			for i := startPos; i < p.pos; i++ {
				if t := p.tokens[i]; routineWord(t, "DETERMINISTIC") || (t.Type == TokenNot && i+1 < p.pos && routineWord(p.tokens[i+1], "DETERMINISTIC")) {
					// MySQL's ALTER takes every characteristic but this one.
					return nil, syntaxErrorAt(fmt.Errorf("ALTER %s does not take DETERMINISTIC", name.Literal), p.input, t)
				}
			}
			stmt := &AlterRoutineStmt{Name: name.Literal, IsFunction: isFunction}
			if p.pos > 0 && p.tokens[p.pos-1].End > 0 && start.End > 0 && p.tokens[p.pos-1].End >= start.Pos {
				stmt.Characteristics = p.inputFrom(start)
			}
			if t := p.current(); t.Type != TokenEOF && t.Type != TokenSemicolon {
				return nil, syntaxErrorAt(fmt.Errorf("unexpected %s in ALTER %s", t.Literal, name.Literal), p.input, t)
			}
			return stmt, nil
		}
		if stmt, ok, err := p.parsePartitionMaintenance(); ok {
			return stmt, err
		}
		return p.parseAlterTable()
	case TokenRename:
		return p.parseRenameTable()
	case TokenShow:
		return p.parseShow()
	case TokenUse:
		return p.parseUse()
	case TokenDescribe:
		return p.parseDescribe()
	case TokenDesc:
		// DESC as statement-level (DESCRIBE alias), not inside ORDER BY
		return p.parseDescribe()
	case TokenExplain:
		return p.parseExplain()
	case TokenSet:
		return p.parseSetVar()
	default:
		if isKeywordIdentifier(p.current(), "REINDEX") {
			return p.parseReindex()
		}
		if (isKeywordIdentifier(p.current(), "LOCK") || isKeywordIdentifier(p.current(), "UNLOCK")) &&
			(p.peek().Type == TokenTables || p.peek().Type == TokenTable) {
			return p.parseLockTables()
		}
		if isKeywordIdentifier(p.current(), "FLUSH") {
			return p.parseFlush()
		}
		if isKeywordIdentifier(p.current(), "XA") {
			return p.parseXA()
		}
		if (isKeywordIdentifier(p.current(), "LOCK") || isKeywordIdentifier(p.current(), "UNLOCK")) &&
			isKeywordIdentifier(p.peek(), "INSTANCE") {
			// LOCK INSTANCE FOR BACKUP / UNLOCK INSTANCE (MySQL Shell and
			// backup tools): DDL already waits out hot backups here, so
			// they are accepted, like FLUSH statements.
			for p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
				p.advance()
			}
			return &FlushStmt{Instance: true}, nil
		}
		return nil, fmt.Errorf("unexpected token: %s", p.current().Literal)
	}
}

// parseReindex parses REINDEX [name]. REINDEX is not a reserved word, so a
// table may still be called reindex.
func (p *Parser) parseReindex() (*ReindexStmt, error) {
	p.advance() // consume REINDEX
	stmt := &ReindexStmt{}
	if p.current().Type == TokenIdentifier {
		stmt.Name = p.current().Literal
		p.advance()
	}
	return stmt, nil
}

// current returns the current token
func (p *Parser) current() Token {
	if p.pos >= len(p.tokens) {
		return Token{Type: TokenEOF}
	}
	return p.tokens[p.pos]
}

// peek returns the next token
func (p *Parser) peek() Token {
	if p.pos+1 >= len(p.tokens) {
		return Token{Type: TokenEOF}
	}
	return p.tokens[p.pos+1]
}

// advance moves to the next token
func (p *Parser) advance() {
	if p.pos < len(p.tokens) {
		p.pos++
	}
}

// expect checks if the current token is of the expected type and advances
func (p *Parser) expect(t TokenType) (Token, error) {
	if t == TokenIdentifier && nonReservedKeyword(p.current()) {
		// A keyword MySQL does not reserve names things (a table
		// `action`, an alias `AS timestamp`).
		tok := p.current()
		tok.Type = TokenIdentifier
		p.advance()
		return tok, nil
	}
	if p.current().Type != t {
		return Token{}, fmt.Errorf("expected %s, got %s", TokenTypeString(t), p.current().Literal)
	}
	tok := p.current()
	p.advance()
	return tok, nil
}

// strictExpect is like expect but only errors in strict mode; in permissive mode it
// silently ignores the mismatch, allowing the parse to continue from an unexpected token.
func (p *Parser) strictExpect(t TokenType) (Token, error) {
	if p.current().Type != t {
		if p.strict {
			return Token{}, fmt.Errorf("expected %s, got %s", TokenTypeString(t), p.current().Literal)
		}
		return Token{}, nil
	}
	tok := p.current()
	p.advance()
	return tok, nil
}

// match checks if the current token matches and advances if so
func (p *Parser) match(t TokenType) bool {
	if p.current().Type == t {
		p.advance()
		return true
	}
	return false
}

// isJoin checks if the current token starts a JOIN clause
func (p *Parser) isJoin() bool {
	switch p.current().Type {
	case TokenJoin, TokenInner, TokenLeft, TokenRight, TokenOuter, TokenFull, TokenCross, TokenNatural:
		return true
	}
	return isKeywordIdentifier(p.current(), "STRAIGHT_JOIN")
}

// parseTemporalExpr parses AS OF temporal expression
// Supports: AS OF '2024-01-15' or AS OF SYSTEM TIME '-1 hour'
func (p *Parser) parseTemporalExpr() (*TemporalExpr, error) {
	temporal := &TemporalExpr{}

	// Check for SYSTEM TIME syntax
	if p.match(TokenSystem) {
		if _, err := p.expect(TokenTime); err != nil {
			return nil, err
		}
		temporal.IsSystem = true
	}

	// Parse the timestamp expression
	tsExpr, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	temporal.Timestamp = tsExpr

	return temporal, nil
}

func (p *Parser) parseIfNotExists() bool {
	// Leave incomplete clauses unconsumed so the caller reports a syntax
	// error instead of silently treating them as IF NOT EXISTS.
	if p.current().Type == TokenIf && p.pos+2 < len(p.tokens) &&
		p.tokens[p.pos+1].Type == TokenNot && p.tokens[p.pos+2].Type == TokenExists {
		p.advance()
		p.advance()
		p.advance()
		return true
	}
	return false
}

// applyPlaceholderOffset recursively applies offset to placeholders.
//
//nolint:unused // retained for parser compatibility tests and future placeholder rewrites.
func applyPlaceholderOffset(expr Expression, offset int) {
	if expr == nil {
		return
	}

	switch e := expr.(type) {
	case *PlaceholderExpr:
		e.Index += offset
	case *BinaryExpr:
		applyPlaceholderOffset(e.Left, offset)
		applyPlaceholderOffset(e.Right, offset)
	case *UnaryExpr:
		applyPlaceholderOffset(e.Expr, offset)
	case *FunctionCall:
		for _, arg := range e.Args {
			applyPlaceholderOffset(arg, offset)
		}
		applyPlaceholderOffset(e.Filter, offset)
		for _, ob := range e.OrderBy {
			if ob != nil {
				applyPlaceholderOffset(ob.Expr, offset)
			}
		}
	case *WindowExpr:
		for _, arg := range e.Args {
			applyPlaceholderOffset(arg, offset)
		}
		applyPlaceholderOffset(e.Filter, offset)
		for _, partitionExpr := range e.PartitionBy {
			applyPlaceholderOffset(partitionExpr, offset)
		}
		for _, ob := range e.OrderBy {
			if ob != nil {
				applyPlaceholderOffset(ob.Expr, offset)
			}
		}
	case *RowExpr:
		for _, item := range e.Items {
			applyPlaceholderOffset(item, offset)
		}
	case *InExpr:
		applyPlaceholderOffset(e.Expr, offset)
		for _, item := range e.List {
			applyPlaceholderOffset(item, offset)
		}
	case *BetweenExpr:
		applyPlaceholderOffset(e.Expr, offset)
		applyPlaceholderOffset(e.Lower, offset)
		applyPlaceholderOffset(e.Upper, offset)
	case *LikeExpr:
		applyPlaceholderOffset(e.Expr, offset)
		applyPlaceholderOffset(e.Pattern, offset)
	case *IsNullExpr:
		applyPlaceholderOffset(e.Expr, offset)
	case *AliasExpr:
		applyPlaceholderOffset(e.Expr, offset)
	case *SubqueryExpr:
		// Subqueries would need their own handling
	}
}

// parseMatchAgainst parses MATCH (col1, col2, ...) AGAINST ('pattern')
func (p *Parser) parseMatchAgainst() (Expression, error) {
	p.advance() // consume MATCH

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// Parse column list
	var columns []Expression
	for {
		col, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		columns = append(columns, col)

		if !p.match(TokenComma) {
			break
		}
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	if _, err := p.expect(TokenAgainst); err != nil {
		return nil, err
	}

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// Parse search pattern
	prevStopAtMatchAgainstMode := p.stopAtMatchAgainstMode
	p.stopAtMatchAgainstMode = true
	pattern, err := p.parseExpression()
	p.stopAtMatchAgainstMode = prevStopAtMatchAgainstMode
	if err != nil {
		return nil, err
	}

	// Optional: IN BOOLEAN MODE or IN NATURAL LANGUAGE MODE
	mode := ""
	if p.match(TokenIn) {
		if p.match(TokenBoolean) {
			if _, err := p.expect(TokenMode); err != nil {
				return nil, err
			}
			mode = "BOOLEAN MODE"
		} else if p.match(TokenNatural) {
			if _, err := p.expect(TokenLanguage); err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenMode); err != nil {
				return nil, err
			}
			mode = "NATURAL LANGUAGE MODE"
		}
	}
	// [IN NATURAL LANGUAGE MODE] WITH QUERY EXPANSION: searched like
	// natural language mode.
	if p.current().Type == TokenWith && isKeywordIdentifier(p.peek(), "QUERY") {
		p.advance()
		p.advance()
		if !isKeywordIdentifier(p.current(), "EXPANSION") {
			return nil, fmt.Errorf("expected EXPANSION after WITH QUERY")
		}
		p.advance()
		mode = "NATURAL LANGUAGE MODE WITH QUERY EXPANSION"
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	return &MatchExpr{Columns: columns, Pattern: pattern, Mode: mode}, nil
}

// parseVectorLiteral parses a vector literal [0.1, 0.2, 0.3, ...]
func (p *Parser) parseVectorLiteral() (Expression, error) {
	p.advance() // consume [

	var values []float64

	// Empty vector []
	if p.current().Type == TokenRBracket {
		p.advance() // consume ]
		return &VectorLiteral{Values: values}, nil
	}

	// Parse comma-separated numbers
	for {
		// Optional unary minus: [-1, 0.5, ...]. The lexer emits '-' as a
		// separate token and parseUnary's sign folding never sees vector
		// components (parsePrimary dispatches '[' straight here), so it
		// must be folded explicitly.
		negate := false
		if p.current().Type == TokenMinus {
			p.advance()
			negate = true
		}

		// Expect a number
		if p.current().Type != TokenNumber {
			return nil, fmt.Errorf("expected number in vector literal, got %s", p.current().Literal)
		}

		val, err := strconv.ParseFloat(p.current().Literal, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid number in vector literal: %s", p.current().Literal)
		}
		if negate {
			val = -val
		}
		values = append(values, val)
		p.advance()

		// Check for closing bracket or comma
		if p.current().Type == TokenRBracket {
			p.advance() // consume ]
			break
		}

		if p.current().Type == TokenComma {
			p.advance() // consume ,
			continue
		}

		return nil, fmt.Errorf("expected ',' or ']' in vector literal, got %s", p.current().Literal)
	}

	return &VectorLiteral{Values: values}, nil
}

// parseNumber parses a number literal
func (p *Parser) parseNumber() (Expression, error) {
	tok := p.current()
	p.advance()

	// Hex literal (0x…): like x'…', a binary string that numeric contexts
	// read as an unsigned number (HexNumber). mysqldump --hex-blob writes
	// BLOB values this way, so reading it as a number corrupted them.
	if len(tok.Literal) > 2 && tok.Literal[0] == '0' && (tok.Literal[1] == 'x' || tok.Literal[1] == 'X') {
		digits := tok.Literal[2:]
		if len(digits)%2 != 0 {
			digits = "0" + digits
		}
		b, err := hex.DecodeString(digits)
		if err != nil {
			return nil, fmt.Errorf("invalid hex number: %s", tok.Literal)
		}
		return &StringLiteral{Value: string(b), Hex: true}, nil
	}

	val, err := strconv.ParseFloat(tok.Literal, 64)
	if err != nil {
		if math.IsInf(val, 0) {
			// MySQL's 1367 for a literal past DOUBLE's range (1e400); one
			// below it is 0.
			return nil, fmt.Errorf("Illegal double '%s' value found during parsing", tok.Literal) //nolint:staticcheck // MySQL's message (1367)
		}
		return nil, fmt.Errorf("invalid number: %s", tok.Literal)
	}

	return &NumberLiteral{Value: val, Raw: tok.Literal}, nil
}

// parseString parses a string literal
func (p *Parser) parseString() (Expression, error) {
	tok := p.current()
	p.advance()
	return &StringLiteral{Value: tok.Literal, Hex: tok.Hex, Bit: tok.Bit, Introducer: tok.Introducer}, nil
}

// parseParenthesized parses a parenthesized expression or subquery
func (p *Parser) parseParenthesized() (Expression, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// Check for subquery (WITH ... SELECT too)
	if t := p.current().Type; t == TokenSelect || t == TokenWith {
		stmt, err := p.parseSubquerySelect()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		return &SubqueryExpr{Query: stmt}, nil
	}

	if err := p.enterDepth(); err != nil {
		return nil, err
	}
	defer p.leaveDepth()

	expr, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	// (a, b, ...) is a row value, compared as a whole (rowComparison).
	if p.current().Type == TokenComma {
		row := &RowExpr{Items: []Expression{expr}}
		for p.match(TokenComma) {
			item, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			row.Items = append(row.Items, item)
			if len(row.Items) > maxParserListItems {
				return nil, fmt.Errorf("row value item count exceeds maximum (%d)", maxParserListItems)
			}
		}
		expr = row
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return expr, nil
}

// parseIdentifierList parses a comma-separated list of identifiers
func (p *Parser) parseIdentifierList() ([]string, error) {
	var ids []string

	for {
		// Allow keywords as column names (e.g., "key", "value", "text")
		tok := p.current()
		if tok.Type == TokenIdentifier || (tok.Literal != "" && tok.Type != TokenEOF && tok.Type != TokenRParen && tok.Type != TokenComma) {
			ids = append(ids, tok.Literal)
			p.advance()
		} else {
			return nil, fmt.Errorf("expected IDENTIFIER, got %s", tok.Literal)
		}

		if !p.match(TokenComma) {
			break
		}
	}

	return ids, nil
}

// run.tests: false, so the unused analyzer cannot see those references.
//
//nolint:unused // exercised by this package's tests; .golangci.yml sets
func reindexPlaceholdersFromExpr(expr Expression, offset int) {
	phs := collectPlaceholders(expr)
	for i, ph := range phs {
		ph.Index = offset + i
	}
}

// collectPlaceholders collects all PlaceholderExpr nodes from an expression
// run.tests: false, so the unused analyzer cannot see those references.
//
//nolint:unused // exercised by this package's tests; .golangci.yml sets
func collectPlaceholders(expr Expression) []*PlaceholderExpr {
	var placeholders []*PlaceholderExpr
	collectPlaceholdersRecursive(expr, &placeholders)
	return placeholders
}

// exercised by this package's tests; .golangci.yml sets run.tests: false, so
// the unused analyzer cannot see the test references.
//
//nolint:unused // reachable only through collectPlaceholders, which is
func collectPlaceholdersRecursive(expr Expression, placeholders *[]*PlaceholderExpr) {
	if expr == nil {
		return
	}

	switch e := expr.(type) {
	case *PlaceholderExpr:
		*placeholders = append(*placeholders, e)
	case *BinaryExpr:
		collectPlaceholdersRecursive(e.Left, placeholders)
		collectPlaceholdersRecursive(e.Right, placeholders)
	case *UnaryExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
	case *FunctionCall:
		for _, arg := range e.Args {
			collectPlaceholdersRecursive(arg, placeholders)
		}
		collectPlaceholdersRecursive(e.Filter, placeholders)
		for _, ob := range e.OrderBy {
			if ob != nil {
				collectPlaceholdersRecursive(ob.Expr, placeholders)
			}
		}
	case *WindowExpr:
		for _, arg := range e.Args {
			collectPlaceholdersRecursive(arg, placeholders)
		}
		collectPlaceholdersRecursive(e.Filter, placeholders)
		for _, partitionExpr := range e.PartitionBy {
			collectPlaceholdersRecursive(partitionExpr, placeholders)
		}
		for _, ob := range e.OrderBy {
			if ob != nil {
				collectPlaceholdersRecursive(ob.Expr, placeholders)
			}
		}
	case *RowExpr:
		for _, item := range e.Items {
			collectPlaceholdersRecursive(item, placeholders)
		}
	case *InExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
		for _, item := range e.List {
			collectPlaceholdersRecursive(item, placeholders)
		}
		if e.Subquery != nil {
			collectPlaceholdersRecursive(e.Subquery.Where, placeholders)
			collectPlaceholdersRecursive(e.Subquery.Having, placeholders)
			for _, col := range e.Subquery.Columns {
				collectPlaceholdersRecursive(col, placeholders)
			}
			for _, join := range e.Subquery.Joins {
				collectPlaceholdersRecursive(join.Condition, placeholders)
			}
		}
	case *BetweenExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
		collectPlaceholdersRecursive(e.Lower, placeholders)
		collectPlaceholdersRecursive(e.Upper, placeholders)
	case *LikeExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
		collectPlaceholdersRecursive(e.Pattern, placeholders)
		collectPlaceholdersRecursive(e.Escape, placeholders)
	case *IsNullExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
	case *SubqueryExpr:
		if e.Query != nil {
			collectPlaceholdersRecursive(e.Query.Where, placeholders)
			collectPlaceholdersRecursive(e.Query.Having, placeholders)
			for _, col := range e.Query.Columns {
				collectPlaceholdersRecursive(col, placeholders)
			}
			for _, join := range e.Query.Joins {
				collectPlaceholdersRecursive(join.Condition, placeholders)
			}
		}
	case *ExistsExpr:
		if e.Subquery != nil {
			collectPlaceholdersRecursive(e.Subquery.Where, placeholders)
			collectPlaceholdersRecursive(e.Subquery.Having, placeholders)
			for _, col := range e.Subquery.Columns {
				collectPlaceholdersRecursive(col, placeholders)
			}
			for _, join := range e.Subquery.Joins {
				collectPlaceholdersRecursive(join.Condition, placeholders)
			}
		}
	case *CaseExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
		for _, w := range e.Whens {
			collectPlaceholdersRecursive(w.Condition, placeholders)
			collectPlaceholdersRecursive(w.Result, placeholders)
		}
		collectPlaceholdersRecursive(e.Else, placeholders)
	case *AliasExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
	case *CastExpr:
		collectPlaceholdersRecursive(e.Expr, placeholders)
	case *MatchExpr:
		for _, col := range e.Columns {
			collectPlaceholdersRecursive(col, placeholders)
		}
		collectPlaceholdersRecursive(e.Pattern, placeholders)
	case *IntervalExpr:
		collectPlaceholdersRecursive(e.Value, placeholders)
	}
}

// parseProcedureBody parses BEGIN ... END block
func (p *Parser) parseProcedureBody() ([]Statement, error) {
	if p.isRoutineLabel() {
		// label: BEGIN ... END [label]: a labeled block LEAVE can exit.
		stmt, _, err := p.parseRoutineStatement()
		if err != nil {
			return nil, fmt.Errorf("error parsing procedure body: %w", err)
		}
		return []Statement{stmt}, nil
	}
	if _, err := p.expect(TokenBegin); err != nil {
		return nil, err
	}

	// Compound statements (DECLARE, IF, WHILE, ...) as in trigger bodies.
	statements, err := p.parseTriggerStatementList()
	if err != nil {
		return nil, fmt.Errorf("error parsing procedure body: %w", err)
	}

	if p.current().Type != TokenEnd {
		return nil, fmt.Errorf("expected END, got %s", p.current().Literal)
	}
	p.advance() // consume END

	return statements, nil
}

// parseBegin parses BEGIN TRANSACTION
// parseBegin parses BEGIN [WORK | TRANSACTION] and START TRANSACTION
// [characteristic, ...], where a characteristic is READ ONLY, READ WRITE
// or WITH CONSISTENT SNAPSHOT (mysqldump --single-transaction sends it).
func (p *Parser) parseBegin() (*BeginStmt, error) {
	stmt := &BeginStmt{}
	p.advance() // consume BEGIN / START

	if !p.match(TokenTransaction) && isKeywordIdentifier(p.current(), "WORK") {
		p.advance()
	}
	for first := true; ; first = false {
		switch {
		case isKeywordIdentifier(p.current(), "READ"):
			p.advance()
			switch {
			case isKeywordIdentifier(p.current(), "ONLY"):
				stmt.ReadOnly = true
			case isKeywordIdentifier(p.current(), "WRITE"):
				stmt.ReadWrite = true
			default:
				return nil, fmt.Errorf("expected ONLY or WRITE after READ, got %s", p.current().Literal)
			}
			p.advance()
		case p.current().Type == TokenWith && isKeywordIdentifier(p.peek(), "CONSISTENT"):
			p.advance()
			p.advance()
			if !isKeywordIdentifier(p.current(), "SNAPSHOT") {
				return nil, fmt.Errorf("expected SNAPSHOT, got %s", p.current().Literal)
			}
			p.advance()
			stmt.ConsistentSnapshot = true
		default:
			if !first {
				// START TRANSACTION READ ONLY, (a comma before nothing)
				return nil, syntaxErrorAt(fmt.Errorf("expected a transaction characteristic, got %s", p.current().Literal), p.input, p.current())
			}
			return stmt, nil
		}
		if stmt.ReadOnly && stmt.ReadWrite {
			// READ ONLY and READ WRITE together: MySQL's 1064 near the end.
			return nil, syntaxErrorAt(errors.New("READ ONLY and READ WRITE in one START TRANSACTION"), p.input, Token{Type: TokenEOF})
		}
		if !p.match(TokenComma) {
			return stmt, nil
		}
	}
}

// parseCompletionType reads WORK and MySQL's completion type after
// COMMIT or ROLLBACK: [AND [NO] CHAIN] [[NO] RELEASE] (AND CHAIN with
// RELEASE is a syntax error, as in MySQL's grammar).
func (p *Parser) parseCompletionType() (chain, release bool, err error) {
	if !p.match(TokenTransaction) && isKeywordIdentifier(p.current(), "WORK") {
		p.advance()
	}
	if p.current().Type == TokenAnd {
		p.advance()
		no := p.match(TokenNo)
		if !isKeywordIdentifier(p.current(), "CHAIN") {
			return false, false, syntaxErrorAt(fmt.Errorf("expected CHAIN, got %s", p.current().Literal), p.input, p.current())
		}
		p.advance()
		chain = !no
	}
	if p.current().Type == TokenNo && p.peek().Type == TokenRelease {
		p.advance()
		p.advance()
	} else if p.current().Type == TokenRelease {
		if chain {
			return false, false, syntaxErrorAt(fmt.Errorf("syntax error near RELEASE"), p.input, p.current())
		}
		p.advance()
		release = true
	}
	return chain, release, nil
}

// parseCommit parses COMMIT
func (p *Parser) parseCommit() (*CommitStmt, error) {
	p.advance() // consume COMMIT
	chain, release, err := p.parseCompletionType()
	if err != nil {
		return nil, err
	}
	return &CommitStmt{Chain: chain, Release: release}, nil
}

// parseRollback parses ROLLBACK
func (p *Parser) parseRollback() (Statement, error) {
	p.advance() // consume ROLLBACK
	if isKeywordIdentifier(p.current(), "WORK") && p.peek().Type == TokenTo {
		p.advance()
	}
	// Check for ROLLBACK [WORK] TO [SAVEPOINT] name
	if p.match(TokenTo) {
		p.match(TokenSavepoint) // optional SAVEPOINT keyword
		name, err := p.parseSavepointName()
		if err != nil {
			return nil, fmt.Errorf("expected savepoint name after ROLLBACK TO")
		}
		return &RollbackStmt{ToSavepoint: name}, nil
	}
	chain, release, err := p.parseCompletionType()
	if err != nil {
		return nil, err
	}
	return &RollbackStmt{Chain: chain, Release: release}, nil
}

func (p *Parser) parseSavepointName() (string, error) {
	// Savepoint names can be identifiers or SQL keywords used as names
	tok := p.current()
	if tok.Type == TokenIdentifier || tok.Literal != "" {
		p.advance()
		return tok.Literal, nil
	}
	return "", fmt.Errorf("expected savepoint name")
}

func (p *Parser) parseSavepoint() (*SavepointStmt, error) {
	p.advance() // consume SAVEPOINT
	name, err := p.parseSavepointName()
	if err != nil {
		return nil, err
	}
	return &SavepointStmt{Name: name}, nil
}

func (p *Parser) parseRelease() (*ReleaseSavepointStmt, error) {
	p.advance()             // consume RELEASE
	p.match(TokenSavepoint) // optional SAVEPOINT keyword
	name, err := p.parseSavepointName()
	if err != nil {
		return nil, fmt.Errorf("expected savepoint name after RELEASE")
	}
	return &ReleaseSavepointStmt{Name: name}, nil
}

// Parse parses a SQL string and returns the AST
func Parse(sql string) (Statement, error) {
	tokens, err := Tokenize(sql)
	if err != nil {
		return nil, err
	}

	parser := NewParser(tokens)
	parser.input = sql
	return parser.Parse()
}

// ParseWithVariables parses sql, replacing each @name and @@name reference
// for which lookup reports a value with that value, as a MySQL session sees
// its variables. An unknown @user variable is NULL; an unknown @@system
// variable is left for evaluation (the server default).
func ParseWithVariables(sql string, lookup func(name string) (interface{}, bool)) (Statement, error) {
	tokens, err := Tokenize(sql)
	if err != nil {
		return nil, err
	}
	parser := NewParser(tokens)
	parser.variables = lookup
	parser.input = sql
	return parser.Parse()
}

// ParseOptions selects how ParseWith reads a statement.
type ParseOptions struct {
	// Variables substitutes @name and @@name references, as in
	// ParseWithVariables; nil leaves them alone.
	Variables func(name string) (interface{}, bool)
	// DoubleQuotedStrings reads "text" as a string literal, as MySQL does
	// unless sql_mode has ANSI_QUOTES; otherwise it is an identifier.
	DoubleQuotedStrings bool
	// PipesAsOr reads || as logical OR, as MySQL does unless sql_mode has
	// PIPES_AS_CONCAT; otherwise it concatenates (SQL standard, SQLite).
	PipesAsOr bool
	// Strict is ParseStrict's mode.
	Strict bool
	// NoBackslashEscapes reads a backslash in a string literal as itself
	// and gives LIKE no default escape character, as MySQL does with
	// sql_mode NO_BACKSLASH_ESCAPES.
	NoBackslashEscapes bool
	// MySQLGroupConcat reads GROUP_CONCAT(a, b) as MySQL does, the
	// concatenation of a and b per row; otherwise b is the separator, as
	// in SQLite.
	MySQLGroupConcat bool
	// UserVariables, when the statement assigns user variables in an
	// expression (AssignsUserVariables), is where its @variables are read
	// and written at evaluation time; nil gives it a store of its own.
	UserVariables UserVariables
	// HighNotPrecedence binds NOT as tightly as !, as MySQL does with
	// sql_mode HIGH_NOT_PRECEDENCE: NOT 1 BETWEEN -5 AND 5 is
	// (NOT 1) BETWEEN -5 AND 5.
	HighNotPrecedence bool
	// RealAsFloat reads the type REAL as FLOAT (sql_mode REAL_AS_FLOAT).
	RealAsFloat bool
}

// ParseWith parses sql with opts.
func ParseWith(sql string, opts ParseOptions) (Statement, error) {
	tokens, err := tokenize(sql, opts.NoBackslashEscapes)
	if err != nil {
		return nil, err
	}
	if opts.DoubleQuotedStrings {
		for i := range tokens {
			if tokens[i].DoubleQuoted {
				tokens[i].Type, tokens[i].Quoted = TokenString, false
			}
		}
	}
	if opts.PipesAsOr {
		for i := range tokens {
			if tokens[i].Type == TokenConcat && tokens[i].Literal == "||" {
				tokens[i].Type = TokenOr
			}
		}
	}
	if opts.RealAsFloat {
		for i := range tokens {
			if tokens[i].Type == TokenReal && strings.EqualFold(tokens[i].Literal, "REAL") {
				tokens[i].Literal = "FLOAT"
			}
		}
	}
	parser := NewParser(tokens)
	if opts.Strict {
		parser = NewParserStrict(tokens)
	}
	parser.variables = opts.Variables
	parser.noBackslashEscapes = opts.NoBackslashEscapes
	parser.mysqlGroupConcat = opts.MySQLGroupConcat
	parser.highNotPrecedence = opts.HighNotPrecedence
	if parser.userVars != nil && opts.UserVariables != nil {
		parser.userVars = opts.UserVariables
	}
	parser.input = sql
	return parser.Parse()
}

// CountPlaceholders returns the number of positional `?` placeholders in sql.
// It tokenizes so that a `?` inside a string literal (part of a string token)
// is not miscounted as a placeholder. On a tokenizer error it returns 0 — the
// caller's subsequent parse surfaces the real error. Used to reject a query
// with fewer bind arguments than placeholders (which otherwise evaluates the
// unbound placeholders to a fail-closed NULL and returns silently wrong results).
func CountPlaceholders(sql string) int {
	// Every Query/Exec counts the placeholders of its text (tokenizing it
	// was 8% of a single-row INSERT): scan for '?' outside quotes and
	// comments, and tokenize only text the scan does not cover.
	if strings.IndexByte(sql, '?') < 0 {
		return 0
	}
	if n, ok := countPlaceholdersFast(sql); ok {
		return n
	}
	tokens, err := Tokenize(sql)
	if err != nil {
		return 0
	}
	n := 0
	for _, t := range tokens {
		if t.Type == TokenQuestion {
			n++
		}
	}
	return n
}

// countPlaceholdersFast counts '?' outside string literals, quoted
// identifiers and comments as the lexer reads them; ok is false for text
// it leaves to the lexer (executable comments, an unterminated quote or
// comment).
func countPlaceholdersFast(sql string) (int, bool) {
	n := 0
	for i := 0; i < len(sql); i++ {
		switch c := sql[i]; c {
		case '?':
			n++
		case '\'', '"':
			i++
			for ; i < len(sql); i++ {
				if sql[i] == '\\' {
					i++
					continue
				}
				if sql[i] == c {
					if i+1 < len(sql) && sql[i+1] == c {
						i++ // doubled quote
						continue
					}
					break
				}
			}
			if i >= len(sql) {
				return 0, false
			}
		case '`':
			i++
			for ; i < len(sql); i++ {
				if sql[i] == '`' {
					if i+1 < len(sql) && sql[i+1] == '`' {
						i++
						continue
					}
					break
				}
			}
			if i >= len(sql) {
				return 0, false
			}
		case '#':
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
		case '-':
			if i+1 < len(sql) && sql[i+1] == '-' {
				return 0, false // "--" comments depend on what follows: the lexer decides
			}
		case '/':
			if i+1 < len(sql) && sql[i+1] == '*' {
				if i+2 < len(sql) && (sql[i+2] == '!' || sql[i+2] == '+') {
					return 0, false // executable comments and hints hold code
				}
				end := strings.Index(sql[i+2:], "*/")
				if end < 0 {
					return 0, false
				}
				i += 2 + end + 1
			}
		}
	}
	return n, true
}

// ParseStrict parses a SQL string in strict mode: in addition to Parse's
// trailing-token rejection, the parser errors on malformed token sequences
// instead of silently tolerating mismatches.
func ParseStrict(sql string) (Statement, error) {
	tokens, err := Tokenize(sql)
	if err != nil {
		return nil, err
	}

	parser := NewParserStrict(tokens)
	parser.input = sql // syntax errors near the token, as Parse words them (1064, not 1105)
	return parser.Parse()
}

func (p *Parser) expectStatementEnd() error {
	for p.current().Type == TokenSemicolon {
		p.advance()
	}
	if p.current().Type != TokenEOF {
		return fmt.Errorf("unexpected token after statement: %s", p.current().Literal)
	}
	return nil
}

// parseVacuum parses a VACUUM statement
func (p *Parser) parseVacuum() (*VacuumStmt, error) {
	stmt := &VacuumStmt{}
	p.advance() // consume VACUUM

	// Optional table name
	if p.current().Type == TokenIdentifier {
		stmt.Table = p.current().Literal
		p.advance()
	}

	return stmt, nil
}

// tableMaintenanceOp reports whether the statement is ANALYZE, OPTIMIZE,
// CHECK, CHECKSUM or REPAIR [NO_WRITE_TO_BINLOG | LOCAL] TABLE.
func (p *Parser) tableMaintenanceOp() (string, bool) {
	tok := p.current()
	op := ""
	switch {
	case tok.Type == TokenAnalyze:
		op = "ANALYZE"
	case tok.Type == TokenCheck:
		op = "CHECK"
	case isKeywordIdentifier(tok, "OPTIMIZE"), isKeywordIdentifier(tok, "CHECKSUM"), isKeywordIdentifier(tok, "REPAIR"):
		op = toUpperFast(tok.Literal)
	default:
		return "", false
	}
	next := p.peek()
	if next.Type == TokenTable || next.Type == TokenTables || isKeywordIdentifier(next, "NO_WRITE_TO_BINLOG") || isKeywordIdentifier(next, "LOCAL") {
		return op, true
	}
	return "", false
}

// parseTableMaintenance parses op [NO_WRITE_TO_BINLOG | LOCAL] TABLE[S] t [, ...]
// followed by the operation's options (QUICK, EXTENDED, ...), which are
// accepted and ignored.
func (p *Parser) parseTableMaintenance(op string) (Statement, error) {
	p.advance() // op
	if isKeywordIdentifier(p.current(), "NO_WRITE_TO_BINLOG") || isKeywordIdentifier(p.current(), "LOCAL") {
		p.advance()
	}
	// MySQL accepts TABLES as well (CHECK TABLES t1, t2).
	if p.current().Type == TokenTables {
		p.advance()
	} else if _, err := p.expect(TokenTable); err != nil {
		return nil, err
	}
	stmt := &TableMaintenanceStmt{Op: op}
	for {
		name, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, fmt.Errorf("expected table name after %s TABLE", op)
		}
		table := name.Literal
		if p.current().Type == TokenDot { // db.table: one database
			p.advance()
			tok, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			table = tok.Literal
		}
		stmt.Tables = append(stmt.Tables, table)
		if !p.match(TokenComma) {
			break
		}
	}
	if op == "ANALYZE" && (p.current().Type == TokenUpdate || p.current().Type == TokenDrop) && isKeywordIdentifier(p.peek(), "HISTOGRAM") {
		return stmt, p.parseHistogramClause(stmt)
	}
	for p.current().Type == TokenIdentifier || p.current().Type == TokenFor {
		switch toUpperFast(p.current().Literal) {
		case "QUICK", "FAST", "MEDIUM", "EXTENDED", "CHANGED", "USE_FRM", "FOR", "UPGRADE":
			if toUpperFast(p.current().Literal) == "QUICK" {
				stmt.Quick = true
			}
			p.advance()
		default:
			return nil, fmt.Errorf("unexpected %s TABLE option %s", op, p.current().Literal)
		}
	}
	return stmt, nil
}

// parseKeyCacheStmt parses MyISAM's key cache statements, which InnoDB
// tables answer with a note: CACHE INDEX t [[INDEX | KEY] (i, ...)]
// [PARTITION (p, ...)] [, ...] IN cache, and LOAD INDEX INTO CACHE t
// [PARTITION (p, ...)] [[INDEX | KEY] (i, ...)] [IGNORE LEAVES] [, ...].
func (p *Parser) parseKeyCacheStmt(op string) (Statement, error) {
	p.advance() // CACHE | LOAD
	p.advance() // INDEX
	if op == "PRELOAD_KEYS" {
		if p.current().Type != TokenInto || !isKeywordIdentifier(p.peek(), "CACHE") {
			return nil, syntaxErrorAt(fmt.Errorf("expected INTO CACHE"), p.input, p.current())
		}
		p.advance()
		p.advance()
	}
	skipList := func() error { // (name, ...)
		if _, err := p.expect(TokenLParen); err != nil {
			return err
		}
		for p.current().Type != TokenRParen {
			if p.current().Type == TokenEOF {
				return syntaxErrorAt(fmt.Errorf("unterminated list"), p.input, p.current())
			}
			p.advance()
		}
		p.advance()
		return nil
	}
	stmt := &TableMaintenanceStmt{Op: op}
	for {
		name, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		table := name.Literal
		if p.match(TokenDot) {
			if name, err = p.expect(TokenIdentifier); err != nil {
				return nil, err
			}
			table = name.Literal
		}
		stmt.Tables = append(stmt.Tables, table)
		for {
			t := p.current()
			switch {
			case t.Type == TokenIndex || t.Type == TokenKey:
				p.advance()
				if err := skipList(); err != nil {
					return nil, err
				}
				continue
			case t.Type == TokenPartition:
				p.advance()
				if err := skipList(); err != nil {
					return nil, err
				}
				continue
			case op == "PRELOAD_KEYS" && t.Type == TokenIgnore && isKeywordIdentifier(p.peek(), "LEAVES"):
				p.advance()
				p.advance()
				continue
			}
			break
		}
		if !p.match(TokenComma) {
			break
		}
	}
	if op == "ASSIGN_TO_KEYCACHE" {
		if p.current().Type != TokenIn {
			return nil, syntaxErrorAt(fmt.Errorf("expected IN"), p.input, p.current())
		}
		p.advance()
		cache := p.current()
		if cache.Literal == "" || cache.Type == TokenEOF {
			return nil, syntaxErrorAt(fmt.Errorf("expected a key cache name"), p.input, cache)
		}
		p.advance()
		if !strings.EqualFold(cache.Literal, "default") {
			return nil, fmt.Errorf("Unknown key cache '%s'", cache.Literal) //nolint:staticcheck // MySQL's message (1284)
		}
	}
	return stmt, nil
}

// parseAnalyze parses an ANALYZE statement
func (p *Parser) parseAnalyze() (*AnalyzeStmt, error) {
	stmt := &AnalyzeStmt{}
	p.advance() // consume ANALYZE

	// Optional table name
	if p.current().Type == TokenIdentifier {
		stmt.Table = p.current().Literal
		p.advance()
	}

	return stmt, nil
}

// parseRefresh parses a REFRESH MATERIALIZED VIEW statement
func (p *Parser) parseRefresh() (*RefreshMaterializedViewStmt, error) {
	p.advance() // consume REFRESH

	if _, err := p.expect(TokenMaterialized); err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenView); err != nil {
		return nil, err
	}

	concurrently := false
	if isKeywordIdentifier(p.current(), "CONCURRENTLY") {
		concurrently = true
		p.advance()
	}

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}

	return &RefreshMaterializedViewStmt{Name: name.Literal, Concurrently: concurrently}, nil
}

// parseUse parses USE <database>
func (p *Parser) parseUse() (Statement, error) {
	p.advance() // consume USE

	tok := p.current()
	if tok.Type == TokenEOF {
		return nil, fmt.Errorf("expected database name after USE")
	}
	p.advance()
	return &UseStmt{Database: tok.Literal}, nil
}

// isStructuralKeyword returns true for SQL keywords that should NOT be treated
// as identifiers in expression context. These are keywords that have syntactic
// meaning in SQL clauses and would cause misparses if treated as column names.
func isStructuralKeyword(t TokenType) bool {
	switch t {
	case TokenSelect, TokenFrom, TokenWhere, TokenInsert, TokenUpdate, TokenDelete,
		TokenCreate, TokenDrop, TokenAlter, TokenBegin, TokenCommit, TokenRollback,
		TokenGroup, TokenOrder, TokenHaving, TokenLimit, TokenOffset,
		TokenInto, TokenValues, TokenSet, TokenJoin, TokenInner, TokenLeft, TokenRight,
		TokenOuter, TokenFull, TokenCross, TokenOn, TokenAnd, TokenOr, TokenNot,
		TokenIn, TokenBetween, TokenLike, TokenIs, TokenAs,
		TokenTable, TokenIndex, TokenView, TokenTrigger, TokenProcedure,
		TokenIf, TokenThen, TokenElse, TokenWhen, TokenEnd, TokenCase,
		TokenWith, TokenRecursive, TokenDistinct, TokenAll, TokenUnion, TokenIntersect, TokenExcept,
		TokenExists, TokenBy, TokenAsc, TokenDesc,
		TokenVacuum, TokenAnalyze, TokenRefresh, TokenShow, TokenUse, TokenDescribe,
		TokenCall, TokenMaterialized, TokenFulltext, TokenEscape,
		TokenSavepoint, TokenRelease, TokenTo:
		return true
	}
	return false
}

// expandNamedWindows rewrites named windows before parsing:
// WINDOW w AS (spec) [, ...] clauses are removed, OVER w becomes
// OVER (spec), and OVER (w ORDER BY ...) becomes OVER (spec ORDER BY ...).
// Names are statement-wide; a name defined twice is left alone, so it
// fails to parse instead of picking one of the definitions.
func expandNamedWindows(tokens []Token) []Token {
	isIdent := func(i int) bool {
		return i < len(tokens) && tokens[i].Type == TokenIdentifier
	}
	isWindowKeyword := func(i int) bool {
		return i < len(tokens) && tokens[i].Type == TokenWindow
	}
	// matchParen returns the index of the ')' closing the '(' at i.
	matchParen := func(i int) int {
		depth := 0
		for j := i; j < len(tokens); j++ {
			switch tokens[j].Type {
			case TokenLParen:
				depth++
			case TokenRParen:
				depth--
				if depth == 0 {
					return j
				}
			case TokenEOF:
				return -1
			}
		}
		return -1
	}
	defStart := func(i int) bool {
		return isIdent(i) && i+2 < len(tokens) && tokens[i+1].Type == TokenAs && tokens[i+2].Type == TokenLParen
	}
	hasWindow := false
	for i := range tokens {
		if isWindowKeyword(i) && defStart(i+1) {
			hasWindow = true
			break
		}
	}
	if !hasWindow {
		return tokens
	}

	defs := make(map[string][]Token)
	dup := make(map[string]bool)
	var out []Token
	for i := 0; i < len(tokens); i++ {
		if !isWindowKeyword(i) || !defStart(i+1) {
			out = append(out, tokens[i])
			continue
		}
		j := i + 1
		for {
			end := matchParen(j + 2)
			if end < 0 {
				return tokens
			}
			name := strings.ToLower(tokens[j].Literal)
			if _, seen := defs[name]; seen {
				dup[name] = true
			}
			defs[name] = tokens[j+3 : end]
			j = end + 1
			if j < len(tokens) && tokens[j].Type == TokenComma && defStart(j+1) {
				j++
				continue
			}
			break
		}
		i = j - 1
	}

	// WINDOW w2 AS (w1 ORDER BY a): a window that starts with another
	// window's name extends that window's specification.
	var resolve func(name string, depth int) []Token
	resolve = func(name string, depth int) []Token {
		spec := defs[name]
		if len(spec) == 0 || spec[0].Type != TokenIdentifier || depth > len(defs) {
			return spec
		}
		base := strings.ToLower(spec[0].Literal)
		if _, ok := defs[base]; !ok || dup[base] || base == name {
			return spec
		}
		expanded := append([]Token(nil), resolve(base, depth+1)...)
		return append(expanded, spec[1:]...)
	}
	resolved := make(map[string][]Token, len(defs))
	for name := range defs {
		resolved[name] = resolve(name, 0)
	}
	defs = resolved

	lookup := func(i int) ([]Token, bool) {
		if !isIdent(i) {
			return nil, false
		}
		name := strings.ToLower(tokens[i].Literal)
		spec, ok := defs[name]
		return spec, ok && !dup[name]
	}
	tokens = out
	out = make([]Token, 0, len(tokens))
	for i := 0; i < len(tokens); i++ {
		out = append(out, tokens[i])
		if tokens[i].Type != TokenOver {
			continue
		}
		if spec, ok := lookup(i + 1); ok {
			// OVER w
			name := tokens[i+1]
			out = append(out, Token{Type: TokenLParen, Literal: "(", Pos: name.Pos, End: name.Pos})
			out = appendAt(out, spec, name.Pos, name.Pos)
			out = append(out, Token{Type: TokenRParen, Literal: ")", Pos: name.Pos, End: name.End})
			i++
			continue
		}
		if i+1 < len(tokens) && tokens[i+1].Type == TokenLParen {
			if spec, ok := lookup(i + 2); ok {
				// OVER (w ...): the named window extended in place.
				out = append(out, tokens[i+1])
				out = appendAt(out, spec, tokens[i+2].Pos, tokens[i+2].End)
				i += 2
			}
		}
	}
	return out
}

// appendAt appends copies of spec placed at the name they replace: every
// token starts at pos and the last ends at end, so a select item's text
// (selectItemText) still spans the written OVER w.
func appendAt(out, spec []Token, pos, end int) []Token {
	for k, t := range spec {
		t.Pos, t.End = pos, pos
		if k == len(spec)-1 {
			t.End = end
		}
		out = append(out, t)
	}
	return out
}

// stripSchemaQualifiers drops database qualifiers the parser has no place
// for: the engine has one database, so app.orders names orders. It strips
// schema.table where a statement names a table (statement-initial UPDATE
// and DESCRIBE/DESC, INTO, TABLE/TABLES, top-level FROM, INDEX name ON,
// REFERENCES) and schema.table.column anywhere. FROM and JOIN table
// references in queries are handled by parseTableRef, and
// information_schema qualifiers and mysql.user are kept.
func stripSchemaQualifiers(tokens []Token) []Token {
	// performance_schema's variable, status, and threads tables are served as
	// information_schema virtual tables (Connector/J, ORMs, and admin tools read them).
	for i := 0; i+2 < len(tokens); i++ {
		if strings.EqualFold(tokens[i].Literal, "performance_schema") && tokens[i+1].Type == TokenDot {
			switch strings.ToLower(tokens[i+2].Literal) {
			case "session_variables", "global_variables", "session_status", "global_status", "threads",
				"processlist", "events_statements_summary_global_by_event_name", "setup_consumers",
				"session_connect_attrs", "session_account_connect_attrs":
				tokens[i].Literal = "information_schema"
			default:
				if _, ok := PerformanceSchemaTables[strings.ToLower(tokens[i+2].Literal)]; ok {
					tokens[i].Literal = "information_schema"
				}
			}
		}
	}
	isName := func(i int) bool {
		return i >= 0 && i < len(tokens) && (tokens[i].Type == TokenIdentifier || tokens[i].Quoted)
	}
	dotted := func(i int) bool { // tokens[i] . tokens[i+2]
		return isName(i) && i+2 < len(tokens) && tokens[i+1].Type == TokenDot && tokens[i+2].Literal != "" &&
			tokens[i+2].Type != TokenEOF && tokens[i+2].Type != TokenStar && !strings.EqualFold(tokens[i].Literal, "information_schema") &&
			!(strings.EqualFold(tokens[i].Literal, "mysql") && MySQLSystemTables[strings.ToLower(tokens[i+2].Literal)]) // mysql.user etc.: parseTableRef
	}
	// information_schema.table.column (SQLAlchemy writes them): the column,
	// since the table is the only information_schema table in such queries.
	infoColumn := func(i int) bool {
		return i+4 < len(tokens) && strings.EqualFold(tokens[i].Literal, "information_schema") &&
			tokens[i+1].Type == TokenDot && tokens[i+3].Type == TokenDot && tokens[i+4].Literal != "" &&
			tokens[i+4].Type != TokenEOF && tokens[i+4].Type != TokenStar
	}
	found := false
	for i := range tokens {
		if dotted(i) || infoColumn(i) {
			found = true
			break
		}
	}
	if !found {
		return tokens
	}
	out := make([]Token, 0, len(tokens))
	depth := 0
	stmtStart := 0 // index in out where the current statement starts
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		switch tok.Type {
		case TokenLParen:
			depth++
		case TokenRParen:
			depth--
		case TokenSemicolon:
			stmtStart = len(out) + 1
		}
		if infoColumn(i) {
			col := tokens[i+4]
			col.Type = TokenIdentifier
			out = append(out, col)
			i += 4
			continue
		}
		if dotted(i) {
			// schema.table.column -> table.column
			if dotted(i+2) && isName(i+2) {
				i++ // drop schema and its dot
				continue
			}
			if tableNamePosition(out, stmtStart, depth) {
				i++
				continue
			}
		}
		out = append(out, tok)
	}
	return out
}

// tableNamePosition reports whether the next token of a statement (after
// prev, which starts at stmtStart) names a table.
func tableNamePosition(prev []Token, stmtStart, depth int) bool {
	n := len(prev)
	if n == 0 || n <= stmtStart {
		return false
	}
	last := prev[n-1]
	first := n-1 == stmtStart
	switch {
	case last.Type == TokenUpdate, strings.EqualFold(last.Literal, "DESCRIBE"), strings.EqualFold(last.Literal, "DESC"):
		return first
	case last.Type == TokenInto, last.Type == TokenTable, last.Type == TokenTables,
		strings.EqualFold(last.Literal, "REFERENCES"), strings.EqualFold(last.Literal, "TRUNCATE"):
		return true
	case last.Type == TokenFrom:
		return depth == 0
	case last.Type == TokenLike:
		// CREATE TABLE x LIKE db.y
		return prev[stmtStart].Type == TokenCreate
	case strings.EqualFold(last.Literal, "TO"):
		// RENAME TABLE a TO b, ALTER TABLE a RENAME TO b
		return prev[stmtStart].Type == TokenRename || prev[stmtStart].Type == TokenAlter
	case last.Type == TokenRename:
		// ALTER TABLE db.a RENAME db.b (Liquibase writes it so)
		return prev[stmtStart].Type == TokenAlter
	case last.Type == TokenAs:
		// ALTER TABLE a RENAME AS db.b
		return n-2 >= stmtStart && prev[n-2].Type == TokenRename && prev[stmtStart].Type == TokenAlter
	case last.Type == TokenExists:
		// DROP TABLE IF EXISTS / CREATE TABLE IF NOT EXISTS
		return n-2 >= stmtStart && (prev[n-2].Type == TokenIf || prev[n-2].Type == TokenNot)
	case last.Type == TokenOn:
		// CREATE [UNIQUE] INDEX name ON / DROP INDEX name ON
		return n >= 3 && prev[n-3].Type == TokenIndex
	case last.Type == TokenComma:
		// DROP TABLE a.t, b.u
		for i := n - 2; i >= stmtStart; i-- {
			if prev[i].Type == TokenTable {
				return true
			}
			if prev[i].Type != TokenComma && prev[i].Type != TokenIdentifier && !prev[i].Quoted {
				return false
			}
		}
	}
	return false
}

// parseLockTables parses LOCK TABLES t [[AS] alias] {READ [LOCAL] |
// WRITE}, ... and UNLOCK TABLES. MySQL 8.4 removed LOW_PRIORITY WRITE.
func (p *Parser) parseLockTables() (Statement, error) {
	if isKeywordIdentifier(p.current(), "UNLOCK") {
		p.advance()
		p.advance() // TABLES
		return &LockTablesStmt{Unlock: true}, nil
	}
	p.advance()
	p.advance() // TABLES
	stmt := &LockTablesStmt{}
	for {
		name := p.current()
		if name.Type == TokenEOF || name.Type == TokenSemicolon {
			return nil, fmt.Errorf("expected a table name in LOCK TABLES")
		}
		p.advance()
		if p.current().Type == TokenAs {
			p.advance()
			p.advance()
		} else if p.current().Type == TokenIdentifier && !isKeywordIdentifier(p.current(), "READ") &&
			!isKeywordIdentifier(p.current(), "WRITE") && !isKeywordIdentifier(p.current(), "LOW_PRIORITY") {
			p.advance() // alias
		}
		write := false
		switch {
		case isKeywordIdentifier(p.current(), "READ"):
			p.advance()
			if isKeywordIdentifier(p.current(), "LOCAL") {
				p.advance()
			}
		case isKeywordIdentifier(p.current(), "WRITE"):
			p.advance()
			write = true
		default:
			return nil, fmt.Errorf("expected READ or WRITE in LOCK TABLES, got %s", p.current().Literal)
		}
		stmt.Tables = append(stmt.Tables, LockedTable{Name: name.Literal, Write: write})
		if !p.match(TokenComma) {
			return stmt, nil
		}
	}
}

// parseFlush parses FLUSH [NO_WRITE_TO_BINLOG | LOCAL] options; FLUSH
// TABLES [t, ...] WITH READ LOCK is a global read lock.
func (p *Parser) parseFlush() (Statement, error) {
	p.advance()
	if isKeywordIdentifier(p.current(), "NO_WRITE_TO_BINLOG") || isKeywordIdentifier(p.current(), "LOCAL") {
		p.advance()
	}
	if p.current().Type == TokenEOF || p.current().Type == TokenSemicolon {
		return nil, fmt.Errorf("expected a FLUSH option")
	}
	var words []string
	for p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		words = append(words, strings.ToUpper(p.current().Literal))
		p.advance()
	}
	text := strings.Join(words, " ")
	if (words[0] == "TABLES" || words[0] == "TABLE") && strings.HasSuffix(text, "WITH READ LOCK") {
		return &LockTablesStmt{Global: true}, nil
	}
	return &FlushStmt{}, nil
}

// parseHistogramClause parses ANALYZE TABLE's {UPDATE | DROP} HISTOGRAM ON
// col [, col] [WITH n BUCKETS] [MANUAL UPDATE | AUTO UPDATE] [USING DATA
// 'json'].
func (p *Parser) parseHistogramClause(stmt *TableMaintenanceStmt) error {
	stmt.Histogram = "UPDATE"
	if p.current().Type == TokenDrop {
		stmt.Histogram = "DROP"
	}
	p.advance() // UPDATE | DROP
	p.advance() // HISTOGRAM
	if _, err := p.expect(TokenOn); err != nil {
		return err
	}
	seen := map[string]bool{}
	for {
		name, err := p.expect(TokenIdentifier)
		if err != nil {
			return err
		}
		if seen[strings.ToLower(name.Literal)] && stmt.DuplicateColumn == "" {
			stmt.DuplicateColumn = name.Literal // 1060 when it runs
		}
		seen[strings.ToLower(name.Literal)] = true
		stmt.Columns = append(stmt.Columns, name.Literal)
		if !p.match(TokenComma) {
			break
		}
	}
	stmt.Buckets = 100
	if stmt.Histogram == "UPDATE" {
		if p.match(TokenWith) {
			tok := p.current()
			if tok.Type != TokenNumber {
				return syntaxErrorAt(fmt.Errorf("expected a bucket count"), p.input, tok)
			}
			p.advance()
			if strings.ContainsAny(tok.Literal, ".eE") {
				return syntaxErrorAt(fmt.Errorf("expected an integer bucket count"), p.input, tok)
			}
			n, err := strconv.ParseInt(tok.Literal, 10, 64)
			if err != nil || n < 1 || n > 1024 {
				n = 0 // out of range: 1690 when it runs
			}
			stmt.Buckets = int(n)
			if !isKeywordIdentifier(p.current(), "BUCKETS") {
				return syntaxErrorAt(fmt.Errorf("expected BUCKETS"), p.input, p.current())
			}
			p.advance()
		}
		if (isKeywordIdentifier(p.current(), "MANUAL") || isKeywordIdentifier(p.current(), "AUTO")) && p.peek().Type == TokenUpdate {
			stmt.AutoUpdate = isKeywordIdentifier(p.current(), "AUTO")
			p.advance()
			p.advance()
		}
		if isKeywordIdentifier(p.current(), "USING") || p.current().Type == TokenUsing {
			p.advance()
			if !isKeywordIdentifier(p.current(), "DATA") {
				return syntaxErrorAt(fmt.Errorf("expected DATA"), p.input, p.current())
			}
			p.advance()
			tok, err := p.expect(TokenString)
			if err != nil {
				return err
			}
			data := tok.Literal
			stmt.UsingData = &data
		}
	}
	if t := p.current(); t.Type != TokenEOF && t.Type != TokenSemicolon {
		return syntaxErrorAt(fmt.Errorf("unexpected %s", t.Literal), p.input, t)
	}
	return nil
}

type lookaheadParse struct {
	expr    Expression
	end, ph int
}

// keepLookahead records expr, parsed from start up to the current
// position, before a look-ahead backtracks to start.
func (p *Parser) keepLookahead(start int, expr Expression) {
	if p.lookahead == nil {
		p.lookahead = map[int]lookaheadParse{}
	}
	p.lookahead[start] = lookaheadParse{expr: expr, end: p.pos, ph: p.placeholderCount}
}

// takeLookahead returns the expression a look-ahead parsed at the current
// position, moving past it.
func (p *Parser) takeLookahead() (Expression, bool) {
	l, ok := p.lookahead[p.pos]
	if !ok {
		return nil, false
	}
	delete(p.lookahead, p.pos)
	p.pos, p.placeholderCount = l.end, l.ph
	return l.expr, true
}
