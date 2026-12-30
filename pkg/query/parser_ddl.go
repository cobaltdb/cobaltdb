package query

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// parseCreate parses a CREATE statement
// skipCreateObjectOptions skips MySQL's view and stored object options,
// [ALGORITHM = {UNDEFINED | MERGE | TEMPTABLE}] [DEFINER = user]
// [SQL SECURITY {DEFINER | INVOKER}], which mysqldump writes for views and
// triggers. Objects run with the caller's privileges here.
func (p *Parser) skipCreateObjectOptions() error {
	for {
		switch {
		case isKeywordIdentifier(p.current(), "ALGORITHM") && p.peek().Type == TokenEq:
			p.advance()
			p.advance()
			p.advance() // UNDEFINED, MERGE or TEMPTABLE
		case isKeywordIdentifier(p.current(), "DEFINER") && p.peek().Type == TokenEq:
			p.advance()
			p.advance()
			// user: name, 'name', `name` or CURRENT_USER[()], then @host as
			// one token (@localhost) or as @ and the host.
			p.advance()
			if p.current().Type == TokenLParen && p.peek().Type == TokenRParen {
				p.advance()
				p.advance()
			}
			if lit := p.current().Literal; strings.HasPrefix(lit, "@") && p.current().Type == TokenIdentifier {
				p.advance()
				if lit == "@" {
					p.advance() // the host
				}
			}
		case isKeywordIdentifier(p.current(), "SQL") && isKeywordIdentifier(p.peek(), "SECURITY"):
			p.advance()
			p.advance()
			p.advance() // DEFINER or INVOKER
		default:
			return nil
		}
		if p.current().Type == TokenEOF {
			return fmt.Errorf("unexpected end of CREATE statement")
		}
	}
}

func (p *Parser) parseCreate() (Statement, error) {
	p.advance() // consume CREATE

	orReplace := false
	if p.current().Type == TokenOr {
		p.advance()
		if _, err := p.expect(TokenReplace); err != nil {
			return nil, err
		}
		orReplace = true
	}

	if !orReplace && (isKeywordIdentifier(p.current(), "DATABASE") || isKeywordIdentifier(p.current(), "SCHEMA")) {
		return p.parseCreateDatabase()
	}
	if err := p.skipCreateObjectOptions(); err != nil {
		return nil, err
	}

	temporary := false
	if isKeywordIdentifier(p.current(), "TEMP") || isKeywordIdentifier(p.current(), "TEMPORARY") {
		temporary = true
		p.advance()
	}
	if orReplace && p.current().Type != TokenView {
		return nil, fmt.Errorf("OR REPLACE is only supported for CREATE VIEW")
	}

	switch p.current().Type {
	case TokenTable:
		stmt, err := p.parseCreateTable()
		if err != nil {
			return nil, err
		}
		stmt.Temporary = temporary
		return stmt, nil
	case TokenForeign:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateForeignTable()
	case TokenIndex:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateIndex()
	case TokenUnique:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		// CREATE UNIQUE INDEX ...
		p.advance() // consume UNIQUE
		if p.current().Type != TokenIndex {
			return nil, fmt.Errorf("expected INDEX after UNIQUE")
		}
		stmt, err := p.parseCreateIndex()
		if err != nil {
			return nil, err
		}
		stmt.Unique = true
		return stmt, nil
	case TokenCollection:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateCollection()
	case TokenView:
		stmt, err := p.parseCreateView()
		if err != nil {
			return nil, err
		}
		stmt.OrReplace = orReplace
		stmt.Temporary = temporary
		return stmt, nil
	case TokenTrigger:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateTrigger()
	case TokenProcedure:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateProcedure()
	case TokenMaterialized:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateMaterializedView()
	case TokenFulltext:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateFTSIndex()
	case TokenVector:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreateVectorIndex()
	case TokenPolicy:
		if temporary {
			return nil, fmt.Errorf("TEMPORARY is only supported for CREATE TABLE")
		}
		return p.parseCreatePolicy()
	default:
		if routineWord(p.current(), "FUNCTION") && !temporary {
			return p.parseCreateFunction()
		}
		if routineWord(p.current(), "EVENT") && !temporary && !orReplace {
			return p.parseCreateEvent() // event.go
		}
		if isKeywordIdentifier(p.current(), "SPATIAL") && p.peek().Type == TokenIndex && !temporary {
			// CREATE SPATIAL INDEX: an ordinary index shown as SPATIAL.
			p.advance()
			stmt, err := p.parseCreateIndex()
			if err != nil {
				return nil, err
			}
			stmt.Spatial = true
			return stmt, nil
		}
		return nil, fmt.Errorf("unexpected token after CREATE: %s", p.current().Literal)
	}
}

// parseCreateTable parses CREATE TABLE
func (p *Parser) parseCreateTable() (*CreateTableStmt, error) {
	stmt := &CreateTableStmt{}
	p.advance() // consume TABLE

	stmt.IfNotExists = p.parseIfNotExists()

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	// CREATE TABLE name LIKE source, or (LIKE source)
	if p.current().Type == TokenLike || (p.current().Type == TokenLParen && p.peek().Type == TokenLike) {
		paren := p.match(TokenLParen)
		p.advance() // consume LIKE
		source, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		stmt.LikeTable = source.Literal
		if paren {
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
		}
		return stmt, nil
	}

	// CREATE TABLE name (SELECT ...) [UNION (SELECT ...)] [LIMIT n]: a
	// parenthesized query is the source, not column definitions.
	if p.current().Type == TokenLParen && p.isParenthesizedQuery() {
		sel, err := p.parseParenthesizedQuery()
		if err != nil {
			return nil, err
		}
		if stmt.AsSelect, err = p.wrapSetOpSource(sel); err != nil {
			return nil, err
		}
		return stmt, nil
	}

	// CREATE TABLE name [table options] [AS] SELECT ...: options may come
	// before the query when no columns are declared (CREATE TABLE t
	// ENGINE=InnoDB SELECT ..., CREATE TABLE t CHARSET latin1 AS SELECT).
	if t := p.current().Type; t != TokenLParen && t != TokenAs && t != TokenSelect && t != TokenWith && t != TokenEOF {
		start := p.pos
		if err := p.parseTableOptions(stmt); err != nil {
			return nil, err
		}
		if p.pos != start && p.current().Type != TokenAs && p.current().Type != TokenSelect && p.current().Type != TokenWith {
			return nil, fmt.Errorf("expected AS or SELECT after table options, got %s", p.current().Literal)
		}
	}

	// CREATE TABLE name AS SELECT ... (CTAS). The AS keyword is optional.
	if p.current().Type == TokenAs || p.current().Type == TokenSelect || p.current().Type == TokenWith {
		p.match(TokenAs)
		sel, err := p.ctasQuery()
		if err != nil {
			return nil, err
		}
		stmt.AsSelect = sel
		return stmt, nil
	}

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// Column definitions and table constraints
	checkSeq := 0 // checks declared so far (CheckSeq)
	primarySeen := false
	notePrimary := func() {
		if primarySeen && !stmt.MultiplePrimaryKey {
			stmt.MultiplePrimaryKey, stmt.MultiplePrimaryKeyAt = true, len(stmt.KeyOrder)
		}
		primarySeen = true
	}
	for {
		constraintName := ""
		if isKeywordIdentifier(p.current(), "CONSTRAINT") {
			p.advance()
			// The symbol is optional: CONSTRAINT PRIMARY KEY (id), as
			// Moodle writes it.
			switch p.current().Type {
			case TokenPrimary, TokenUnique, TokenForeign, TokenCheck:
			default:
				nameTok, err := p.expect(TokenIdentifier)
				if err != nil {
					return nil, err
				}
				constraintName = nameTok.Literal
			}
		}

		// Check for FOREIGN KEY constraint
		if p.current().Type == TokenForeign {
			p.advance() // consume FOREIGN
			fk, err := p.parseForeignKeyDef()
			if err != nil {
				return nil, err
			}
			fk.Name = constraintName
			stmt.KeyOrder = append(stmt.KeyOrder, "f:"+strconv.Itoa(len(stmt.ForeignKeys)))
			stmt.ForeignKeys = append(stmt.ForeignKeys, fk)
			if !p.match(TokenComma) {
				break
			}
			continue
		}

		// Check for table-level PRIMARY KEY constraint
		if p.current().Type == TokenPrimary {
			p.advance() // consume PRIMARY
			if _, err := p.expect(TokenKey); err != nil {
				return nil, err
			}
			// MySQL accepts (and ignores) an index name and an index type
			// before the column list: PRIMARY KEY `name` USING BTREE (id).
			if p.current().Type != TokenLParen && p.current().Type != TokenUsing {
				if _, err := p.expect(TokenIdentifier); err != nil {
					return nil, err
				}
			}
			if p.current().Type == TokenUsing {
				p.advance()
				p.advance()
			}
			if _, err := p.expect(TokenLParen); err != nil {
				return nil, err
			}
			cols, err := p.parseIndexColumnList()
			if err != nil {
				return nil, err
			}
			notePrimary() // PRIMARY KEY (a), PRIMARY KEY (b): 1068 in key order
			if !stmt.MultiplePrimaryKey {
				stmt.PrimaryKey = append(stmt.PrimaryKey, cols...)
				stmt.PrimaryKeyOptions = p.indexColumnOptions
				stmt.KeyOrder = append(stmt.KeyOrder, "p:")
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
			p.skipIndexOptions()
			if !p.match(TokenComma) {
				break
			}
			continue
		}

		// MySQL in-table index definitions: KEY|INDEX [name] (cols) and
		// FULLTEXT|SPATIAL [KEY|INDEX] [name] (cols). SPATIAL keys are
		// accepted and ignored; FULLTEXT keys become full-text indexes
		// (MATCH ... AGAINST scans rows either way, but dumps keep them).
		if p.isTableIndexDefinition() {
			fullText := p.current().Type == TokenFulltext
			spatial := isKeywordIdentifier(p.current(), "SPATIAL")
			p.advance()
			if (fullText || spatial) && (p.current().Type == TokenKey || p.current().Type == TokenIndex) {
				p.advance()
			}
			name, cols, err := p.parseTableIndexBody()
			if err != nil {
				return nil, err
			}
			stmt.KeyOrder = append(stmt.KeyOrder, "k:"+strconv.Itoa(len(stmt.Indexes)))
			stmt.Indexes = append(stmt.Indexes, TableIndexDef{Name: name, Columns: cols, FullText: fullText, Spatial: spatial, ColumnOptions: p.indexColumnOptions, Comment: p.indexComment, Invisible: p.indexInvisible, Parser: p.indexParser})
			if !p.match(TokenComma) {
				break
			}
			continue
		}

		// Check for table-level UNIQUE [KEY|INDEX] [name] (col, ...) constraint.
		if p.current().Type == TokenUnique && (p.peek().Type == TokenLParen || p.peek().Type == TokenKey ||
			p.peek().Type == TokenIndex || p.peek().Type == TokenIdentifier) {
			p.advance() // consume UNIQUE
			if p.current().Type == TokenKey || p.current().Type == TokenIndex {
				p.advance()
			}
			name, cols, err := p.parseTableIndexBody()
			if err != nil {
				return nil, err
			}
			if constraintName == "" {
				constraintName = name
			}
			// The columns-only form loses key options. Leave the name empty
			// for the engine to allocate when an unnamed key has options.
			if constraintName != "" || len(p.indexColumnOptions) != 0 || p.indexComment != "" || p.indexInvisible {
				stmt.KeyOrder = append(stmt.KeyOrder, "n:"+strconv.Itoa(len(stmt.NamedUniqueConstraints)))
				stmt.NamedUniqueConstraints = append(stmt.NamedUniqueConstraints, UniqueConstraintDef{Name: constraintName, Columns: cols, ColumnOptions: p.indexColumnOptions, Comment: p.indexComment, Invisible: p.indexInvisible})
			} else {
				stmt.KeyOrder = append(stmt.KeyOrder, "u:"+strconv.Itoa(len(stmt.UniqueConstraints)))
				stmt.UniqueConstraints = append(stmt.UniqueConstraints, cols)
			}
			if !p.match(TokenComma) {
				break
			}
			continue
		}

		if p.current().Type == TokenCheck {
			p.advance()
			if _, err := p.expect(TokenLParen); err != nil {
				return nil, err
			}
			checkExpr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
			checkSeq++
			stmt.CheckConstraints = append(stmt.CheckConstraints, CheckConstraintDef{Name: constraintName, Expr: checkExpr, NotEnforced: !p.checkEnforced(), Seq: checkSeq})
			if !p.match(TokenComma) {
				break
			}
			continue
		}

		col, err := p.parseColumnDef()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, col)
		if col.CheckSeq != 0 {
			checkSeq++
			col.CheckSeq = checkSeq
		}
		if col.UnenforcedCheck != nil {
			checkSeq++
			col.UnenforcedCheck.Seq = checkSeq
			stmt.CheckConstraints = append(stmt.CheckConstraints, *col.UnenforcedCheck)
		}
		for _, extra := range col.ExtraChecks {
			checkSeq++
			extra.Seq = checkSeq
			stmt.CheckConstraints = append(stmt.CheckConstraints, extra)
		}
		if col.PrimaryKey {
			notePrimary()
		}
		if col.Unique || col.UniqueName != "" {
			stmt.KeyOrder = append(stmt.KeyOrder, "c:"+col.Name)
		}
		if col.ForeignKey != nil {
			stmt.KeyOrder = append(stmt.KeyOrder, "f:"+strconv.Itoa(len(stmt.ForeignKeys)))
			stmt.ForeignKeys = append(stmt.ForeignKeys, col.ForeignKey)
		}

		if !p.match(TokenComma) {
			break
		}
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	if err := p.parseTableOptions(stmt); err != nil {
		return nil, err
	}

	// Parse optional PARTITION BY clause
	if p.current().Type == TokenPartition {
		p.advance() // consume PARTITION
		if _, err := p.expect(TokenBy); err != nil {
			return nil, err
		}
		partitionDef, err := p.parsePartitionBy()
		if err != nil {
			return nil, err
		}
		stmt.Partition = partitionDef
	}

	// One primary key: a PRIMARY KEY column next to another one or to a
	// PRIMARY KEY (...) clause is MySQL's 1068 (the columns were merged
	// into one composite key, which enforced neither).
	keyed := 0
	if len(stmt.PrimaryKey) > 0 {
		keyed++
	}
	for _, c := range stmt.Columns {
		if c.PrimaryKey {
			keyed++
		}
	}
	if keyed > 1 && !stmt.MultiplePrimaryKey {
		return nil, errMultiplePrimaryKey
	}

	// CREATE TABLE t (column definitions) [AS] SELECT ...: MySQL's CTAS
	// with declared columns (the query's other columns are added after
	// them).
	if p.current().Type == TokenAs || p.current().Type == TokenSelect || p.current().Type == TokenWith {
		p.match(TokenAs)
		sel, err := p.ctasQuery()
		if err != nil {
			return nil, err
		}
		stmt.AsSelect = sel
	}

	return stmt, nil
}

// ctasQuery parses the query of CREATE TABLE ... AS: a SELECT or WITH
// query (a set operation wrapped), or a parenthesized query, which may
// start a set operation (CREATE TABLE t AS (SELECT ... LIMIT 2) UNION
// SELECT ..., as MySQL takes it; it was 1064).
func (p *Parser) ctasQuery() (*SelectStmt, error) {
	if p.current().Type == TokenLParen && p.isParenthesizedQuery() {
		sel, err := p.parseParenthesizedQuery()
		if err != nil {
			return nil, err
		}
		return p.wrapSetOpSource(sel)
	}
	return p.parseSubquerySelect() // a set operation is wrapped
}

// parseCreateForeignTable parses CREATE FOREIGN TABLE
func (p *Parser) parseCreateForeignTable() (*CreateForeignTableStmt, error) {
	stmt := &CreateForeignTableStmt{Options: make(map[string]string)}
	p.advance() // consume FOREIGN

	if _, err := p.expect(TokenTable); err != nil {
		return nil, err
	}

	stmt.IfNotExists = p.parseIfNotExists()

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	for {
		col, err := p.parseColumnDef()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, col)
		if !p.match(TokenComma) {
			break
		}
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	// WRAPPER 'name'
	if _, err := p.expect(TokenWrapper); err != nil {
		return nil, err
	}
	wrapper, err := p.expect(TokenString)
	if err != nil {
		return nil, err
	}
	stmt.Wrapper = wrapper.Literal

	// OPTIONS (key 'value', ...)
	if p.current().Type == TokenOptions {
		p.advance() // consume OPTIONS
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}
		for {
			keyTok, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			valTok, err := p.expect(TokenString)
			if err != nil {
				return nil, err
			}
			stmt.Options[keyTok.Literal] = valTok.Literal
			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	}

	return stmt, nil
}

// partitionNameList reads p1[, p2 ...].
// partitionCountLiteral reads the integer of COALESCE PARTITION n and
// ADD PARTITION PARTITIONS n.
func (p *Parser) partitionCountLiteral() (int, error) {
	tok := p.current()
	if tok.Type != TokenNumber || strings.ContainsAny(tok.Literal, ".eE") {
		return 0, syntaxErrorAt(fmt.Errorf("expected a partition count, got %s", tok.Literal), p.input, tok)
	}
	n, err := strconv.ParseUint(tok.Literal, 10, 31)
	if err != nil {
		return 0, syntaxErrorAt(fmt.Errorf("partition count %s out of range", tok.Literal), p.input, tok)
	}
	p.advance()
	return int(n), nil
}

// parsePartitionMaintenance parses ALTER TABLE t ANALYZE | CHECK |
// OPTIMIZE | REPAIR PARTITION {p[, ...] | ALL} [options] into a
// TableMaintenanceStmt; ok is false (nothing consumed) for other ALTER
// TABLE statements. MySQL takes no other action with them.
func (p *Parser) parsePartitionMaintenance() (Statement, bool, error) {
	at := func(i int) Token {
		if p.pos+i < len(p.tokens) {
			return p.tokens[p.pos+i]
		}
		return Token{Type: TokenEOF}
	}
	if at(1).Type != TokenTable || at(4).Type != TokenPartition {
		return nil, false, nil
	}
	var op string
	switch word := at(3); {
	case word.Type == TokenCheck:
		op = "CHECK"
	case word.Type == TokenAnalyze:
		op = "ANALYZE"
	case isKeywordIdentifier(word, "OPTIMIZE"), isKeywordIdentifier(word, "REPAIR"):
		op = strings.ToUpper(word.Literal)
	default:
		return nil, false, nil
	}
	table := at(2)
	if table.Type != TokenIdentifier && (table.Literal == "" || table.Type == TokenEOF) {
		return nil, false, nil
	}
	p.pos += 5
	stmt := &TableMaintenanceStmt{Op: op, Tables: []string{table.Literal}, OnPartitions: true}
	if !p.match(TokenAll) {
		names, err := p.partitionNameList()
		if err != nil {
			return nil, true, err
		}
		stmt.Partitions = names
	}
	for {
		t := p.current()
		w := strings.ToUpper(t.Literal)
		if t.Type == TokenEOF || t.Type == TokenSemicolon {
			return stmt, true, nil
		}
		switch {
		case op == "CHECK" && (w == "QUICK" || w == "FAST" || w == "MEDIUM" || w == "EXTENDED" || w == "CHANGED"),
			op == "REPAIR" && (w == "QUICK" || w == "EXTENDED" || w == "USE_FRM"):
			p.advance()
		case op == "CHECK" && w == "FOR" && isKeywordIdentifier(p.peek(), "UPGRADE"):
			p.advance()
			p.advance()
		default:
			return nil, true, syntaxErrorAt(fmt.Errorf("unexpected %s after %s PARTITION", t.Literal, op), p.input, t)
		}
	}
}

func (p *Parser) partitionNameList() ([]string, error) {
	var names []string
	for {
		name, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		names = append(names, name.Literal)
		if !p.match(TokenComma) {
			return names, nil
		}
	}
}

// checkEnforced reads a CHECK constraint's optional [NOT] ENFORCED and
// reports whether it is enforced (MySQL keeps a NOT ENFORCED check
// without checking it; the engine does not keep it).
func (p *Parser) checkEnforced() bool {
	if p.current().Type == TokenNot && strings.EqualFold(p.peek().Literal, "ENFORCED") {
		p.advance()
		p.advance()
		return false
	}
	if strings.EqualFold(p.current().Literal, "ENFORCED") && p.current().Type == TokenIdentifier {
		p.advance()
	}
	return true
}

// parsePartitionBy parses PARTITION BY in MySQL's forms: [LINEAR] HASH
// (expr), [LINEAR] KEY [ALGORITHM = n] ([columns]), RANGE|LIST (expr) and
// RANGE|LIST COLUMNS (columns), then PARTITIONS n, SUBPARTITION BY ...
// (skipped) and the partition definitions. A plain column is Column, any
// other expression Expression; COLUMNS lists are routed by their first
// column.
func (p *Parser) parsePartitionBy() (*PartitionDef, error) {
	def := &PartitionDef{}
	if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "LINEAR") {
		p.advance()
		def.Linear = true
		if t := p.current().Type; t != TokenHash && t != TokenKey {
			return nil, syntaxErrorAt(fmt.Errorf("LINEAR takes HASH or KEY"), p.input, p.current())
		}
	}
	switch p.current().Type {
	case TokenRange:
		p.advance()
		def.Type = PartitionTypeRange
	case TokenList:
		p.advance()
		def.Type = PartitionTypeList
	case TokenHash:
		p.advance()
		def.Type = PartitionTypeHash
	case TokenKey:
		p.advance()
		def.Type = PartitionTypeKey
		// KEY ALGORITHM = 1|2
		if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "ALGORITHM") {
			p.advance()
			p.match(TokenEq)
			alg := p.current()
			if alg.Literal != "1" && alg.Literal != "2" {
				return nil, syntaxErrorAt(fmt.Errorf("KEY ALGORITHM is 1 or 2"), p.input, alg)
			}
			def.Algorithm = int(alg.Literal[0] - '0')
			p.advance()
		}
	default:
		return nil, fmt.Errorf("expected RANGE, LIST, HASH, or KEY after PARTITION BY")
	}
	if p.current().Type == TokenColumns {
		p.advance() // RANGE COLUMNS (a, b) / LIST COLUMNS (a)
		def.Columns = true
	}
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	if p.current().Type != TokenRParen { // KEY () partitions by the primary key
		exprStart := p.current()
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if partitionReadsRandom(expr) {
			// MySQL's grammar refuses them while parsing (1064 with its
			// own message, near the expression).
			err := syntaxErrorAt(errRandomPartitionExpr, p.input, exprStart)
			if se, ok := err.(*SyntaxError); ok {
				se.Message = errRandomPartitionExpr.Error()
			}
			return nil, err
		}
		if id, ok := expr.(*Identifier); ok {
			def.Column = id.Name
		} else {
			def.Expression = expr
		}
		for p.match(TokenComma) { // further COLUMNS / KEY columns
			more, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			id, ok := more.(*Identifier)
			if !ok || def.Column == "" {
				return nil, syntaxErrorAt(fmt.Errorf("a partitioning column list takes column names"), p.input, p.current())
			}
			if def.ColumnList == nil {
				def.ColumnList = []string{def.Column}
			}
			def.ColumnList = append(def.ColumnList, id.Name)
		}
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	if err := p.parsePartitionDefs(def); err != nil {
		return nil, err
	}
	return def, nil
}

// skipParenthesized skips a balanced parenthesized group starting at the
// current '('.
func (p *Parser) skipParenthesized() error {
	if _, err := p.expect(TokenLParen); err != nil {
		return err
	}
	for depth := 1; depth > 0; p.advance() {
		switch p.current().Type {
		case TokenEOF:
			return fmt.Errorf("unexpected end of statement in parentheses")
		case TokenLParen:
			depth++
		case TokenRParen:
			depth--
		}
	}
	return nil
}

// skipPartitionOptions reads a partition's options up to the ',' or ')'
// ending its definition: COMMENT, MAX_ROWS and MIN_ROWS are kept on part,
// the rest (ENGINE = InnoDB, DATA DIRECTORY '...', a subpartition list)
// skipped.
func (p *Parser) skipPartitionOptions(part *SinglePartition) error {
	for {
		if p.current().Type == TokenIdentifier {
			name := strings.ToUpper(p.current().Literal)
			if name == "COMMENT" || name == "MAX_ROWS" || name == "MIN_ROWS" {
				p.advance()
				p.match(TokenEq)
				tok := p.current()
				switch {
				case name == "COMMENT" && tok.Type == TokenString:
					part.Comment = tok.Literal
				case name != "COMMENT" && tok.Type == TokenNumber:
					if name == "MAX_ROWS" {
						part.MaxRows = tok.Literal
					} else {
						part.MinRows = tok.Literal
					}
				default:
					return fmt.Errorf("unexpected %q after %s", tok.Literal, name)
				}
				p.advance()
				continue
			}
		}
		switch p.current().Type {
		case TokenComma, TokenRParen, TokenEOF, TokenSemicolon:
			return nil
		case TokenLParen:
			if err := p.skipParenthesized(); err != nil {
				return err
			}
		default:
			p.advance()
		}
	}
}

func (p *Parser) parsePartitionDefs(def *PartitionDef) error {
	if p.current().Type == TokenPartitions {
		p.advance()
		count, err := p.expect(TokenNumber)
		if err != nil {
			return err
		}
		num, err := strconv.Atoi(count.Literal)
		if err == nil && num == 0 {
			return fmt.Errorf("Number of partitions = 0 is not an allowed value") //nolint:staticcheck // MySQL's message (1504)
		}
		if err != nil || num <= 0 {
			return fmt.Errorf("invalid partition count: %s", count.Literal)
		}
		def.NumPartitions = num
	}
	// SUBPARTITION BY [LINEAR] HASH|KEY (...) [SUBPARTITIONS n]: the
	// engine does not subpartition; the clause is accepted and skipped.
	if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "SUBPARTITION") {
		p.advance()
		if _, err := p.expect(TokenBy); err != nil {
			return err
		}
		for p.current().Type != TokenLParen && p.current().Type != TokenEOF {
			p.advance()
		}
		if err := p.skipParenthesized(); err != nil {
			return err
		}
		if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "SUBPARTITIONS") {
			p.advance()
			p.advance()
		}
	}
	if p.current().Type != TokenLParen {
		return nil
	}
	p.advance()

	for p.current().Type == TokenPartition {
		p.advance()
		partName, err := p.expect(TokenIdentifier)
		if err != nil {
			return err
		}
		part := &SinglePartition{Name: partName.Literal}

		if p.current().Type == TokenValues {
			p.advance()
			switch {
			case p.current().Type == TokenLess:
				p.advance()
				if _, err := p.expect(TokenThan); err != nil {
					return fmt.Errorf("expected THAN after LESS: %w", err)
				}
				if p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "MAXVALUE") {
					// LESS THAN MAXVALUE, without parentheses.
					part.Values = append(part.Values, &Identifier{Name: "MAXVALUE"})
					p.advance()
					break
				}
				if _, err := p.expect(TokenLParen); err != nil {
					return err
				}
				valExpr, err := p.parseExpression()
				if err != nil {
					return err
				}
				part.Values = append(part.Values, valExpr)
				for p.match(TokenComma) { // RANGE COLUMNS (a, b) bounds
					more, err := p.parseExpression()
					if err != nil {
						return err
					}
					part.Values = append(part.Values, more)
				}
				if _, err := p.expect(TokenRParen); err != nil {
					return err
				}
			case p.current().Type == TokenIn:
				// LIST: VALUES IN (v, ...).
				p.advance()
				part.In = true
				if _, err := p.expect(TokenLParen); err != nil {
					return err
				}
				for {
					v, err := p.parseExpression()
					if err != nil {
						return err
					}
					part.Values = append(part.Values, v) // a RowExpr for LIST COLUMNS (a, b)
					if !p.match(TokenComma) {
						break
					}
				}
				if _, err := p.expect(TokenRParen); err != nil {
					return err
				}
			default:
				if _, err := p.expect(TokenLParen); err != nil {
					return err
				}
				valExpr, err := p.parseExpression()
				if err != nil {
					return err
				}
				part.Values = append(part.Values, valExpr)
				if _, err := p.expect(TokenRParen); err != nil {
					return err
				}
			}
		}
		if err := p.skipPartitionOptions(part); err != nil {
			return err
		}

		def.Partitions = append(def.Partitions, part)
		if !p.match(TokenComma) {
			break
		}
	}
	_, err := p.expect(TokenRParen)
	return err
}

// parseForeignKeyDef parses a FOREIGN KEY constraint
func (p *Parser) parseForeignKeyDef() (*ForeignKeyDef, error) {
	fk := &ForeignKeyDef{}

	if _, err := p.expect(TokenKey); err != nil {
		return nil, err
	}
	if p.current().Type != TokenLParen {
		// FOREIGN KEY index_name (...): the generated index's name when
		// the constraint has none (MySQL prefers the CONSTRAINT name).
		tok, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		fk.IndexName = tok.Literal
	}
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// Parse column names
	for {
		col, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		fk.Columns = append(fk.Columns, col.Literal)

		if !p.match(TokenComma) {
			break
		}
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	if err := p.parseReferencesClause(fk); err != nil {
		return nil, err
	}

	return fk, nil
}

// parseReferencesClause parses `REFERENCES table[(cols)] [ON DELETE ...] [ON UPDATE ...]`
// into fk. Shared by table-level FOREIGN KEY and inline column-level REFERENCES.
func (p *Parser) parseReferencesClause(fk *ForeignKeyDef) error {
	if _, err := p.expect(TokenReferences); err != nil {
		return err
	}

	// Referenced table
	refTable, err := p.expect(TokenIdentifier)
	if err != nil {
		return err
	}
	fk.ReferencedTable = refTable.Literal

	// Optional referenced columns
	if p.match(TokenLParen) {
		for {
			refCol, err := p.expect(TokenIdentifier)
			if err != nil {
				return err
			}
			fk.ReferencedColumns = append(fk.ReferencedColumns, refCol.Literal)

			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return err
		}
	}

	// ON DELETE and ON UPDATE (in any order, both optional)
	seenDelete := false
	seenUpdate := false
	for i := 0; i < 2; i++ {
		if !p.match(TokenOn) {
			break
		}
		if p.match(TokenDelete) {
			if seenDelete {
				return fmt.Errorf("duplicate ON DELETE clause in foreign key")
			}
			action, err := p.parseForeignKeyAction("DELETE")
			if err != nil {
				return err
			}
			fk.OnDelete = action
			seenDelete = true
		} else if p.match(TokenUpdate) {
			if seenUpdate {
				return fmt.Errorf("duplicate ON UPDATE clause in foreign key")
			}
			action, err := p.parseForeignKeyAction("UPDATE")
			if err != nil {
				return err
			}
			fk.OnUpdate = action
			seenUpdate = true
		} else {
			return fmt.Errorf("expected DELETE or UPDATE after ON")
		}
	}

	return nil
}

func (p *Parser) parseForeignKeyAction(kind string) (string, error) {
	if p.match(TokenCascade) {
		return "CASCADE", nil
	}
	if p.match(TokenSet) {
		if p.match(TokenNull) {
			return "SET NULL", nil
		}
		if p.match(TokenDefault) {
			return "SET DEFAULT", nil
		}
		return "", fmt.Errorf("expected NULL or DEFAULT after ON %s SET", kind)
	}
	if p.match(TokenRestrict) {
		return "RESTRICT", nil
	}
	if p.match(TokenNo) {
		if _, err := p.expect(TokenAction); err != nil {
			return "", fmt.Errorf("expected ACTION after ON %s NO", kind)
		}
		return "NO ACTION", nil
	}
	return "", fmt.Errorf("expected CASCADE, SET NULL, SET DEFAULT, RESTRICT, or NO ACTION after ON %s", kind)
}

// extraColumnTypes maps the MySQL (and a few PostgreSQL) column types the
// lexer does not treat as keywords to the storage type; they stay usable as
// names (a column called year or time).
var extraColumnTypes = map[string]TokenType{
	"MEDIUMINT": TokenInteger, "BIT": TokenInteger, "YEAR": TokenInteger, "SERIAL": TokenInteger,
	"INT2": TokenInteger, "INT4": TokenInteger, "INT8": TokenInteger, "BIGSERIAL": TokenInteger,
	"DEC": TokenReal, "FIXED": TokenReal, "FLOAT4": TokenReal, "FLOAT8": TokenReal,
	"TINYTEXT": TokenText, "MEDIUMTEXT": TokenText, "LONGTEXT": TokenText,
	"CHARACTER": TokenText, "UUID": TokenText, "CITEXT": TokenText,
	"BINARY": TokenBlob, "VARBINARY": TokenBlob, "TINYBLOB": TokenBlob,
	"MEDIUMBLOB": TokenBlob, "LONGBLOB": TokenBlob, "BYTEA": TokenBlob,
	"JSONB": TokenJSON,
	// MySQL's spatial types hold its internal geometry format (SRID +
	// WKB): stored as binary strings (no spatial functions yet).
	"GEOMETRY": TokenBlob, "POINT": TokenBlob, "LINESTRING": TokenBlob, "POLYGON": TokenBlob,
	"MULTIPOINT": TokenBlob, "MULTILINESTRING": TokenBlob, "MULTIPOLYGON": TokenBlob,
	"GEOMETRYCOLLECTION": TokenBlob, "GEOMCOLLECTION": TokenBlob,
}

// parseColumnDef parses a column definition
// renderTypeTokens writes a column type's tokens back as text: words
// upper-cased and separated by spaces, strings quoted, no spaces around
// parentheses and commas (DECIMAL(10,2), ENUM('a','b')).
func renderTypeTokens(toks []Token) string {
	var b strings.Builder
	prevWord := false
	// ENUM and SET members lose their trailing spaces, as in MySQL
	// (ENUM(' ', 'b ') has the members '' and 'b').
	listType := len(toks) > 0 && (strings.EqualFold(toks[0].Literal, "ENUM") || strings.EqualFold(toks[0].Literal, "SET"))
	for _, t := range toks {
		switch t.Type {
		case TokenLParen, TokenRParen, TokenComma:
			b.WriteString(t.Literal)
			prevWord = false
		case TokenString:
			lit := t.Literal
			if listType {
				lit = strings.TrimRight(lit, " ")
			}
			b.WriteString("'" + strings.ReplaceAll(lit, "'", "''") + "'")
			prevWord = false
		default:
			if prevWord {
				b.WriteByte(' ')
			}
			if t.Type == TokenNumber {
				b.WriteString(t.Literal)
			} else {
				b.WriteString(strings.ToUpper(t.Literal))
			}
			prevWord = true
		}
	}
	return b.String()
}

func (p *Parser) parseColumnDef() (*ColumnDef, error) {
	// Allow non-reserved keywords as column names (e.g., "key", "value", "text", "name"),
	// while refusing MySQL 8.4 reserved words (#32) and illegal tokens when unquoted.
	name := p.current()
	if name.Type == TokenIdentifier || (name.Literal != "" && name.Type != TokenEOF && name.Type != TokenLParen && name.Type != TokenRParen && name.Type != TokenComma && name.Type != TokenQualify && name.Type != TokenTablesample && name.Type != TokenIllegal) {
		p.advance()
	} else {
		return nil, fmt.Errorf("expected column name, got %s", name.Literal)
	}

	col := &ColumnDef{Name: name.Literal}
	// LONG and LONG VARCHAR are MEDIUMTEXT, LONG BYTE and LONG VARBINARY
	// MEDIUMBLOB (MySQL's old ODBC names).
	if isKeywordIdentifier(p.current(), "LONG") {
		typ := "MEDIUMTEXT"
		if next := strings.ToUpper(p.peek().Literal); next == "BYTE" || next == "VARBINARY" || next == "VARCHAR" {
			if next != "VARCHAR" {
				typ = "MEDIUMBLOB"
			}
			p.tokens = append(p.tokens[:p.pos+1], p.tokens[p.pos+2:]...)
		}
		p.tokens[p.pos] = Token{Type: TokenIdentifier, Literal: typ, Line: p.tokens[p.pos].Line, Column: p.tokens[p.pos].Column}
	}

	// MySQL's national character types are utf8mb3 CHAR/VARCHAR columns:
	// NVARCHAR(n), NCHAR(n), NATIONAL [VAR]CHAR(n), NCHAR VARCHAR(n),
	// NATIONAL CHAR[ACTER] VARYING(n) (nopCommerce declares NVARCHAR).
	if p.nationalCharType() {
		col.Collation = "utf8mb3_general_ci" // a COLLATE clause decides
	}

	// Data type
	typeStart := p.pos
	var enumValues []Expression
	switch {
	case p.current().Type == TokenInteger, p.current().Type == TokenText, p.current().Type == TokenReal,
		p.current().Type == TokenBlob, p.current().Type == TokenBoolean, p.current().Type == TokenJSON,
		p.current().Type == TokenDate, p.current().Type == TokenTimestamp, p.current().Type == TokenDatetime,
		p.current().Type == TokenVector:
		col.Type = p.current().Type
		p.advance()
		// DOUBLE PRECISION
		if col.Type == TokenReal && isKeywordIdentifier(p.current(), "PRECISION") {
			p.advance()
		}
	case p.current().Type == TokenTime:
		// TIME values are kept as 'HH:MM:SS' text.
		col.Type = TokenText
		p.advance()
	case p.current().Type == TokenIdentifier && extraColumnTypes[strings.ToUpper(p.current().Literal)] != 0:
		word := strings.ToUpper(p.current().Literal)
		col.Type = extraColumnTypes[word]
		p.advance()
		if word == "SERIAL" {
			// SERIAL = BIGINT UNSIGNED NOT NULL AUTO_INCREMENT UNIQUE
			col.NotNull, col.AutoIncrement, col.Unique = true, true, true
		}
		if word == "CHARACTER" && isKeywordIdentifier(p.current(), "VARYING") {
			p.advance()
		}
	case isKeywordIdentifier(p.current(), "ENUM") || p.current().Type == TokenSet:
		// MySQL ENUM('a','b') is stored as TEXT limited to its values by an
		// implicit CHECK; SET('a','b') as unrestricted TEXT.
		isEnum := p.current().Type != TokenSet
		col.Type = TokenText
		p.advance()
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}
		for {
			tok, err := p.expect(TokenString)
			if err != nil {
				return nil, err
			}
			if isEnum {
				enumValues = append(enumValues, &StringLiteral{Value: strings.TrimRight(tok.Literal, " ")}) // members lose trailing spaces
			}
			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("expected data type, got %s", p.current().Literal)
	}
	unsigned, zerofill := false, false

	// Parse optional type parameters like VARCHAR(255), DECIMAL(10,2), CHAR(50), VECTOR(768)
	if p.current().Type == TokenLParen {
		p.advance() // consume '('
		// For VECTOR type, parse dimensions
		if col.Type == TokenVector {
			tok, err := p.expect(TokenNumber)
			if err != nil {
				return nil, err
			}
			dims, err := strconv.Atoi(tok.Literal)
			if err != nil || dims <= 0 {
				return nil, fmt.Errorf("invalid vector dimensions: %s", tok.Literal)
			}
			col.Dimensions = dims
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
		} else {
			// For other types, just skip parameters
			for p.current().Type != TokenRParen && p.current().Type != TokenEOF {
				p.advance()
			}
			if p.current().Type == TokenRParen {
				p.advance() // consume ')'
			}
		}
	}

	col.SQLType = renderTypeTokens(p.tokens[typeStart:p.pos])

	// Column constraints
	pendingConstraintName := ""
	defer func() {
		if unsigned {
			col.SQLType += " UNSIGNED"
		}
		if zerofill {
			col.SQLType += " ZEROFILL" // shown by SHOW CREATE TABLE, pads results
		}
		// Fold the implicit ENUM and UNSIGNED checks into the column CHECK.
		var implicit Expression
		if len(enumValues) > 0 {
			implicit = &InExpr{Expr: &Identifier{Name: col.Name}, List: enumValues}
		}
		if unsigned {
			ge := &BinaryExpr{Left: &Identifier{Name: col.Name}, Operator: TokenGte, Right: &NumberLiteral{Value: 0, Raw: "0"}}
			if implicit == nil {
				implicit = ge
			} else {
				implicit = &BinaryExpr{Left: implicit, Operator: TokenAnd, Right: ge}
			}
		}
		if implicit == nil {
			return
		}
		if col.Check == nil {
			col.Check = implicit
		} else {
			col.Check = &BinaryExpr{Left: col.Check, Operator: TokenAnd, Right: implicit}
		}
	}()
	for {
		switch {
		case isKeywordIdentifier(p.current(), "UNSIGNED"):
			// MySQL UNSIGNED: values below zero are rejected (implicit CHECK).
			unsigned = true
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "ZEROFILL"):
			// MySQL's ZEROFILL implies UNSIGNED.
			unsigned, zerofill = true, true
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "SIGNED"):
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "BINARY"):
			// MySQL's CHAR(n) BINARY / TEXT BINARY is the binary collation
			// of the column's character set (Sequelize writes it for UUIDs,
			// OpenEMR for lang_constants.constant_name, whose lookups must
			// stay case-sensitive under a _ci table default).
			if col.Collation == "" {
				col.Collation = "utf8mb4_bin"
			}
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "ASCII"), isKeywordIdentifier(p.current(), "UNICODE"):
			p.advance()
			continue
		case p.current().Type == TokenNull:
			// Explicit NULL: the default.
			col.ExplicitNull = true
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "INVISIBLE"):
			col.Invisible = true
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "VISIBLE"):
			col.Invisible = false
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "COMMENT"):
			p.advance()
			tok, err := p.expect(TokenString)
			if err != nil {
				return nil, err
			}
			col.Comment = tok.Literal
			continue
		case isKeywordIdentifier(p.current(), "GENERATED") || (p.current().Type == TokenAs && p.peek().Type == TokenLParen):
			// Generated column: [GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED].
			if p.current().Type != TokenAs {
				p.advance() // GENERATED
				if !isKeywordIdentifier(p.current(), "ALWAYS") && p.current().Type != TokenAll {
					return nil, fmt.Errorf("expected ALWAYS after GENERATED")
				}
				p.advance()
				if p.current().Type != TokenAs {
					return nil, fmt.Errorf("expected AS after GENERATED ALWAYS")
				}
			}
			p.advance() // AS
			if _, err := p.expect(TokenLParen); err != nil {
				return nil, err
			}
			expr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
			col.Generated = expr
			if isKeywordIdentifier(p.current(), "VIRTUAL") || isKeywordIdentifier(p.current(), "STORED") || isKeywordIdentifier(p.current(), "PERSISTENT") {
				col.GeneratedStored = !isKeywordIdentifier(p.current(), "VIRTUAL")
				p.advance()
			}
			continue
		case isKeywordIdentifier(p.current(), "CHARSET"),
			isKeywordIdentifier(p.current(), "CHARACTER") && (p.peek().Type == TokenSet || isKeywordIdentifier(p.peek(), "SET")):
			// CHARACTER SET x alone gives the column x's default collation,
			// not the table's; a COLLATE (before or after) decides.
			if isKeywordIdentifier(p.current(), "CHARACTER") {
				p.advance()
			}
			p.advance()
			if col.Collation == "" {
				col.Collation = CharsetDefaultCollation(p.current().Literal)
			}
			p.advance()
			continue
		}
		if isKeywordIdentifier(p.current(), "CONSTRAINT") {
			p.advance()
			nameTok, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			pendingConstraintName = nameTok.Literal
			continue
		}
		switch p.current().Type {
		case TokenPrimary:
			p.advance()
			if _, err := p.expect(TokenKey); err != nil {
				return nil, err
			}
			col.PrimaryKey = true
			pendingConstraintName = ""
		case TokenKey:
			// A bare KEY column attribute is PRIMARY KEY (MySQL).
			p.advance()
			col.PrimaryKey = true
			pendingConstraintName = ""
		case TokenNot:
			p.advance()
			if _, err := p.expect(TokenNull); err != nil {
				return nil, err
			}
			col.NotNull = true
			pendingConstraintName = ""
		case TokenUnique:
			p.advance()
			if p.current().Type == TokenKey {
				p.advance() // UNIQUE KEY, MySQL's long form of UNIQUE
			}
			if pendingConstraintName != "" {
				col.UniqueName = pendingConstraintName
			} else {
				col.Unique = true
			}
			pendingConstraintName = ""
		case TokenAutoIncrement:
			p.advance()
			col.AutoIncrement = true
			pendingConstraintName = ""
		case TokenDefault:
			p.advance()
			col.DefaultParenthesized = p.current().Type == TokenLParen
			binaryDefault := strings.EqualFold(p.current().Literal, "BINARY")
			val, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			// `DEFAULT NULL COLLATE x` (Doctrine's column order): the
			// COLLATE is the column's, not part of the default. The
			// expression parser takes it as a postfix COLLATE, which made
			// the default "NULL COLLATE x" and dropped the collation.
			if fc, ok := val.(*FunctionCall); ok && fc.Name == CollateFunction && !col.DefaultParenthesized && !binaryDefault && len(fc.Args) == 2 {
				if name, ok := fc.Args[1].(*StringLiteral); ok {
					val = fc.Args[0]
					col.Collation = name.Value
				}
			}
			if lit, ok := val.(*StringLiteral); ok && !lit.Hex {
				// An ENUM/SET default names a member: its trailing spaces
				// go, as the members' do.
				if up := strings.ToUpper(col.SQLType); strings.HasPrefix(up, "ENUM") || strings.HasPrefix(up, "SET") {
					val = &StringLiteral{Value: strings.TrimRight(lit.Value, " ")}
				}
			}
			col.Default = val
			pendingConstraintName = ""
		case TokenOn:
			// MySQL column attribute ON UPDATE <expr>, e.g.
			// ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP.
			if p.peek().Type != TokenUpdate {
				return nil, fmt.Errorf("expected UPDATE after ON in column definition, got %s", p.peek().Literal)
			}
			p.advance()
			p.advance()
			val, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			col.OnUpdate = val
			pendingConstraintName = ""
		case TokenCheck:
			p.advance()
			if _, err := p.expect(TokenLParen); err != nil {
				return nil, err
			}
			checkExpr, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return nil, err
			}
			enforced := p.checkEnforced()
			switch {
			case col.CheckSeq != 0 || col.UnenforcedCheck != nil:
				col.ExtraChecks = append(col.ExtraChecks, CheckConstraintDef{Name: pendingConstraintName, Expr: checkExpr, NotEnforced: !enforced})
			case enforced:
				col.Check = checkExpr
				col.CheckName = pendingConstraintName
				col.CheckSeq = 1 // numbered by CREATE TABLE
			default:
				col.UnenforcedCheck = &CheckConstraintDef{Name: pendingConstraintName, Expr: checkExpr, NotEnforced: true}
			}
			pendingConstraintName = ""
		case TokenReferences:
			// Inline column-level FK: `col TYPE REFERENCES other(col)`.
			fk := &ForeignKeyDef{Name: pendingConstraintName, Columns: []string{col.Name}}
			if err := p.parseReferencesClause(fk); err != nil {
				return nil, err
			}
			col.ForeignKey = fk
			pendingConstraintName = ""
		case TokenIdentifier:
			if strings.EqualFold(p.current().Literal, "SRID") && p.peek().Type == TokenNumber {
				// A spatial column's SRID attribute (MySQL 8): only
				// geometries of that SRID are stored.
				p.advance()
				n, err := strconv.ParseUint(p.current().Literal, 10, 32)
				if err != nil {
					return nil, fmt.Errorf("invalid SRID %s", p.current().Literal)
				}
				srid := uint32(n)
				col.SRID = &srid
				p.advance()
				continue
			}
			if !strings.EqualFold(p.current().Literal, "COLLATE") {
				return col, nil
			}
			p.advance()
			if p.current().Type == TokenRParen || p.current().Type == TokenComma || p.current().Type == TokenEOF {
				return nil, fmt.Errorf("expected collation name after COLLATE")
			}
			col.Collation = p.current().Literal
			p.advance()
		default:
			return col, nil
		}
	}
}

// parseCreateIndex parses CREATE INDEX
func (p *Parser) parseCreateIndex() (*CreateIndexStmt, error) {
	stmt := &CreateIndexStmt{}
	p.advance() // consume INDEX

	if p.match(TokenUnique) {
		stmt.Unique = true
	}

	stmt.IfNotExists = p.parseIfNotExists()

	index, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Index = index.Literal
	p.indexComment, p.indexInvisible, p.indexParser = "", false, ""
	p.skipIndexOptions() // CREATE INDEX i USING BTREE ON t (...)

	if _, err := p.expect(TokenOn); err != nil {
		return nil, err
	}

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	columns, err := p.parseIndexColumnList()
	if err != nil {
		return nil, err
	}
	stmt.Columns = columns
	stmt.ColumnOptions = p.indexColumnOptions

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	p.skipIndexOptions() // USING BTREE, COMMENT '...', VISIBLE, ALGORITHM=, LOCK=
	stmt.Comment = p.indexComment
	stmt.Invisible = p.indexInvisible

	return stmt, nil
}

func (p *Parser) parseIndexColumnList() ([]string, error) {
	var columns, options []string
	hasOptions := false
	defer func() {
		p.indexColumnOptions = nil
		if hasOptions {
			p.indexColumnOptions = options
		}
	}()
	for {
		if p.current().Type == TokenLParen {
			// A functional key part, ((expr)): kept as "(expr text)";
			// the engine gives it a hidden generated column.
			part, err := p.parseFunctionalKeyPart()
			if err != nil {
				return nil, err
			}
			columns = append(columns, part)
			opt, err := p.consumeIndexColumnModifiers()
			if err != nil {
				return nil, err
			}
			options = append(options, opt)
			hasOptions = hasOptions || opt != ""
			if !p.match(TokenComma) {
				break
			}
			continue
		}
		tok := p.current()
		if tok.Type != TokenIdentifier && !(tok.Literal != "" && tok.Type != TokenEOF && tok.Type != TokenRParen && tok.Type != TokenComma) {
			return nil, fmt.Errorf("expected IDENTIFIER, got %s", tok.Literal)
		}
		columns = append(columns, tok.Literal)
		p.advance()

		opt, err := p.consumeIndexColumnModifiers()
		if err != nil {
			return nil, err
		}
		options = append(options, opt)
		hasOptions = hasOptions || opt != ""

		if !p.match(TokenComma) {
			break
		}
	}
	return columns, nil
}

// IsFunctionalKeyPart reports whether an index column is a functional key
// part, "(expr)".
func IsFunctionalKeyPart(col string) bool {
	return strings.HasPrefix(col, "(") && strings.HasSuffix(col, ")")
}

// parseFunctionalKeyPart reads (expr) and returns it as written.
func (p *Parser) parseFunctionalKeyPart() (string, error) {
	p.advance() // (
	start := p.pos
	if _, err := p.parseExpression(); err != nil {
		return "", err
	}
	end := p.pos
	if _, err := p.expect(TokenRParen); err != nil {
		return "", err
	}
	if p.input == "" || end <= start || end > len(p.tokens) {
		return "", fmt.Errorf("functional key part needs the statement text")
	}
	text := strings.TrimSpace(p.input[p.tokens[start].Pos:p.tokens[end-1].End])
	return "(" + text + ")", nil
}

func (p *Parser) consumeIndexColumnModifiers() (string, error) {
	// The options are returned as MySQL prints them after the column:
	// "(10)", " DESC" or "(10) DESC" ("" for none).
	prefix, desc := "", false
	for {
		switch {
		case p.current().Type == TokenLParen && p.peek().Type == TokenNumber:
			// MySQL key prefix length: `email`(191). The whole value is
			// indexed; the length is kept for SHOW CREATE TABLE and dumps.
			p.advance()
			prefix = "(" + p.current().Literal + ")"
			p.advance()
			if _, err := p.expect(TokenRParen); err != nil {
				return "", err
			}
		case p.current().Type == TokenAsc || p.current().Type == TokenDesc:
			desc = p.current().Type == TokenDesc
			p.advance()
		case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "COLLATE"):
			p.advance()
			if p.current().Type == TokenRParen || p.current().Type == TokenComma || p.current().Type == TokenEOF {
				return "", fmt.Errorf("expected collation name after COLLATE")
			}
			p.advance()
		default:
			if desc {
				return prefix + " DESC", nil
			}
			return prefix, nil
		}
	}
}

// isTableIndexDefinition reports whether CREATE TABLE's next element is a
// MySQL index definition (KEY|INDEX [name] (...), FULLTEXT|SPATIAL ...)
// rather than a column that happens to be named key or index
// (key TEXT PRIMARY KEY).
func (p *Parser) isTableIndexDefinition() bool {
	tok := p.current()
	if tok.Quoted {
		return false
	}
	if tok.Type == TokenFulltext || isKeywordIdentifier(tok, "SPATIAL") {
		next := p.peek()
		return next.Type == TokenKey || next.Type == TokenIndex || next.Type == TokenLParen ||
			(next.Type == TokenIdentifier && p.tokenAt(p.pos+2).Type == TokenLParen)
	}
	if tok.Type != TokenKey && tok.Type != TokenIndex {
		return false
	}
	next := p.peek()
	if next.Type == TokenLParen || next.Type == TokenUsing {
		return true
	}
	if isKeywordIdentifier(next, "ENUM") || next.Literal == "" || next.Type == TokenEOF {
		return false
	}
	after := p.tokenAt(p.pos + 2)
	if next.Type == TokenIdentifier {
		return after.Type == TokenLParen || after.Type == TokenUsing
	}
	// An index named like a type keyword, KEY timestamp (timestamp): an
	// index when the parenthesis holds no number (a column named key of
	// type TIMESTAMP(6) has one). It was read as a column named KEY.
	if !isKeywordToken(next) {
		return false
	}
	if after.Type == TokenUsing {
		return true
	}
	return after.Type == TokenLParen && p.tokenAt(p.pos+3).Type != TokenNumber
}

func (p *Parser) tokenAt(i int) Token {
	if i < 0 || i >= len(p.tokens) {
		return Token{Type: TokenEOF}
	}
	return p.tokens[i]
}

// parseTableIndexBody parses "[name] (col, ...)" and the trailing index
// options of an index defined inside CREATE TABLE.
func (p *Parser) parseTableIndexBody() (string, []string, error) {
	p.indexComment, p.indexInvisible, p.indexParser = "", false, ""
	name := ""
	if p.current().Type == TokenIdentifier {
		name = p.current().Literal
		p.advance()
	} else if cur := p.current(); cur.Type != TokenUsing && cur.Type != TokenLParen && isKeywordToken(cur) &&
		(p.peek().Type == TokenLParen || p.peek().Type == TokenUsing) {
		name = cur.Literal // a keyword name: KEY timestamp (timestamp)
		p.advance()
	}
	p.skipIndexOptions()
	if _, err := p.expect(TokenLParen); err != nil {
		return "", nil, err
	}
	cols, err := p.parseIndexColumnList()
	if err != nil {
		return "", nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return "", nil, err
	}
	p.skipIndexOptions()
	return name, cols, nil
}

// skipIndexOptions skips MySQL index options that do not change semantics:
// USING BTREE|HASH, COMMENT 'text', KEY_BLOCK_SIZE [=] n, VISIBLE,
// INVISIBLE.
func (p *Parser) skipIndexOptions() {
	for {
		switch {
		case p.current().Type == TokenUsing:
			p.advance()
			p.advance()
		case isKeywordIdentifier(p.current(), "COMMENT"):
			p.advance()
			if p.current().Type == TokenString {
				p.indexComment = p.current().Literal
			}
			p.advance()
		case isKeywordIdentifier(p.current(), "KEY_BLOCK_SIZE"):
			p.advance()
			p.match(TokenEq)
			p.advance()
		case isKeywordIdentifier(p.current(), "VISIBLE"), isKeywordIdentifier(p.current(), "INVISIBLE"):
			p.indexInvisible = isKeywordIdentifier(p.current(), "INVISIBLE")
			p.advance()
		case p.current().Type == TokenWith && strings.EqualFold(p.peek().Literal, "PARSER"):
			// FULLTEXT ... WITH PARSER ngram
			p.advance()
			p.advance()
			p.indexParser = strings.ToLower(p.current().Literal)
			p.advance()
		case strings.EqualFold(p.current().Literal, "ALGORITHM") || strings.EqualFold(p.current().Literal, "LOCK"):
			// Online DDL clauses of CREATE/DROP INDEX (ALGORITHM=INPLACE,
			// LOCK=NONE; Mattermost's migrations write them): DDL here
			// takes its own locks, so they are accepted and ignored.
			if p.peek().Type != TokenEq && p.peek().Type != TokenIdentifier && !isWordToken(p.peek()) {
				return
			}
			p.advance()
			p.match(TokenEq)
			p.advance()
		default:
			return
		}
	}
}

// parseTableOptions consumes MySQL table options after CREATE TABLE's
// column list (ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=... COMMENT=...
// ROW_FORMAT=... AUTO_INCREMENT=n), as mysqldump writes them. Only
// AUTO_INCREMENT is used; storage is not configurable per table.
func (p *Parser) parseTableOptions(stmt *CreateTableStmt) error {
	charsetCollationImplied := false // stmt.Collation came from CHARSET, not COLLATE
	for {
		tok := p.current()
		if tok.Type == TokenEOF || tok.Type == TokenSemicolon || tok.Type == TokenPartition {
			return nil
		}
		if tok.Type == TokenComma {
			p.advance()
			continue
		}
		name := strings.ToUpper(tok.Literal)
		if tok.Type == TokenDefault {
			// DEFAULT CHARSET=..., DEFAULT COLLATE=..., DEFAULT CHARACTER SET ...
			p.advance()
			name = strings.ToUpper(p.current().Literal)
		}
		switch name {
		case "ENGINE", "CHARSET", "COLLATE", "COMMENT", "ROW_FORMAT", "KEY_BLOCK_SIZE",
			"STATS_PERSISTENT", "STATS_AUTO_RECALC", "STATS_SAMPLE_PAGES", "PACK_KEYS",
			"CHECKSUM", "DELAY_KEY_WRITE", "MAX_ROWS", "MIN_ROWS", "AVG_ROW_LENGTH",
			"COMPRESSION", "ENCRYPTION", "INSERT_METHOD", "TABLESPACE", "AUTO_INCREMENT":
			p.advance()
		case "CHARACTER":
			p.advance()
			if !isKeywordIdentifier(p.current(), "SET") && p.current().Type != TokenSet {
				return fmt.Errorf("expected SET after CHARACTER, got %s", p.current().Literal)
			}
			p.advance()
		default:
			return nil
		}
		p.match(TokenEq)
		if p.current().Type == TokenEOF {
			return fmt.Errorf("missing value for table option %s", name)
		}
		switch name {
		case "AUTO_INCREMENT":
			n, err := strconv.ParseInt(p.current().Literal, 10, 64)
			if err != nil || n < 0 {
				return fmt.Errorf("invalid AUTO_INCREMENT table option: %s", p.current().Literal)
			}
			stmt.AutoIncrementStart = n
		case "COLLATE":
			stmt.Collation = strings.ToLower(p.current().Literal)
		case "ENGINE":
			stmt.Engine = p.current().Literal
		case "COMMENT":
			stmt.Comment = p.current().Literal
		case "ROW_FORMAT":
			stmt.RowFormat = strings.ToUpper(p.current().Literal)
		case "KEY_BLOCK_SIZE", "STATS_PERSISTENT", "STATS_AUTO_RECALC", "STATS_SAMPLE_PAGES",
			"PACK_KEYS", "CHECKSUM", "DELAY_KEY_WRITE", "MAX_ROWS", "MIN_ROWS", "AVG_ROW_LENGTH", "COMPRESSION":
			if stmt.Options == nil {
				stmt.Options = map[string]string{}
			}
			value := p.current().Literal
			if p.current().Type != TokenString {
				value = strings.ToUpper(value)
				if value == "DEFAULT" {
					value = ""
				}
			}
			stmt.Options[name] = value
		case "CHARSET", "CHARACTER":
			if collation := CharsetDefaultCollation(p.current().Literal); stmt.Collation == "" || charsetCollationImplied {
				stmt.Collation = collation
				charsetCollationImplied = true
			}
		}
		if name == "COLLATE" {
			charsetCollationImplied = false
		}
		p.advance()
	}
}

// errMultiplePrimaryKey is MySQL's 1068.
var errMultiplePrimaryKey = errors.New("Multiple primary key defined") //nolint:staticcheck // MySQL's message (1068)

// ErrMultiplePrimaryKey is MySQL's 1068, which the engine reports for a
// CREATE TABLE marked MultiplePrimaryKey.
var ErrMultiplePrimaryKey = errMultiplePrimaryKey

// CharsetDefaultCollation is MySQL 8's default collation of a character
// set, which a table declaring only DEFAULT CHARSET=x gets.
func CharsetDefaultCollation(charset string) string {
	switch cs := strings.ToLower(charset); cs {
	case "utf8mb4":
		return "utf8mb4_0900_ai_ci"
	case "utf8", "utf8mb3":
		return "utf8mb3_general_ci"
	case "latin1":
		return "latin1_swedish_ci"
	case "binary":
		return "binary"
	default:
		return cs + "_general_ci"
	}
}

// parseCreateCollection parses CREATE COLLECTION
func (p *Parser) parseCreateCollection() (*CreateCollectionStmt, error) {
	stmt := &CreateCollectionStmt{}
	p.advance() // consume COLLECTION

	stmt.IfNotExists = p.parseIfNotExists()

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	return stmt, nil
}

// parseCreateView parses CREATE VIEW
// alterViewAhead reports whether the ALTER at the current token starts
// ALTER [ALGORITHM = ...] [DEFINER = ...] [SQL SECURITY ...] VIEW.
func (p *Parser) alterViewAhead() bool {
	next := p.peek()
	return next.Type == TokenView ||
		(next.Type != TokenTable && (isKeywordIdentifier(next, "ALGORITHM") || isKeywordIdentifier(next, "DEFINER") || isKeywordIdentifier(next, "SQL")))
}

// parseAlterView parses ALTER VIEW, which has CREATE VIEW's syntax and
// replaces the definition of an existing view.
func (p *Parser) parseAlterView() (*CreateViewStmt, error) {
	p.advance() // consume ALTER
	if err := p.skipCreateObjectOptions(); err != nil {
		return nil, err
	}
	if p.current().Type != TokenView {
		return nil, fmt.Errorf("expected VIEW after ALTER, got %s", p.current().Literal)
	}
	stmt, err := p.parseCreateView()
	if err != nil {
		return nil, err
	}
	if stmt.IfNotExists {
		return nil, fmt.Errorf("IF NOT EXISTS is not allowed in ALTER VIEW")
	}
	stmt.OrReplace = true
	stmt.Alter = true
	return stmt, nil
}

// expectSchemaQualifiedName reads name or db.name, keeping name: the
// engine has one database per instance.
func (p *Parser) expectSchemaQualifiedName() (string, error) {
	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return "", err
	}
	if p.current().Type == TokenDot {
		p.advance()
		inner, err := p.expect(TokenIdentifier)
		if err != nil {
			return "", err
		}
		return inner.Literal, nil
	}
	return name.Literal, nil
}

func (p *Parser) parseCreateView() (*CreateViewStmt, error) {
	stmt := &CreateViewStmt{}
	p.advance() // consume VIEW

	stmt.IfNotExists = p.parseIfNotExists()

	name, err := p.expectSchemaQualifiedName()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	if p.match(TokenLParen) {
		columns, err := p.parseIdentifierList()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
		stmt.Columns = columns
	}

	// AS SELECT query
	if _, err := p.expect(TokenAs); err != nil {
		return nil, err
	}
	var cteSelect *SelectStmt // the main query of a WITH body
	if p.current().Type == TokenWith {
		// CREATE VIEW v AS WITH c AS (...) SELECT ... (Metabase's
		// v_subscriptions).
		st, err := p.parseWith()
		if err != nil {
			return nil, fmt.Errorf("failed to parse view query: %w", err)
		}
		withStmt, ok := st.(*SelectStmtWithCTE)
		if !ok || withStmt.Select == nil {
			return nil, fmt.Errorf("failed to parse view query: expected SELECT after WITH")
		}
		if withStmt.IsRecursive {
			return nil, fmt.Errorf("failed to parse view query: a recursive WITH in a view is not supported")
		}
		// CTEs run only as top-level statements; in a view each reference
		// becomes a derived table running the CTE's query.
		if err := inlineCTEs(withStmt.Select, withStmt.CTEs); err != nil {
			return nil, fmt.Errorf("failed to parse view query: %w", err)
		}
		stmt.Query = withStmt.Select
		cteSelect = withStmt.Select
	} else if p.isParenthesizedQuery() {
		// CREATE VIEW v AS (SELECT ...) (Metabase's audit views): the
		// parentheses only group; a plain inner query is the view's query,
		// so its select list still names the view's columns.
		wrapped, err := p.parseParenthesizedQuery()
		if err != nil {
			return nil, fmt.Errorf("failed to parse view query: %w", err)
		}
		stmt.Query = wrapped
		if inner := wrapped.From.Subquery; inner != nil && len(wrapped.OrderBy) == 0 && wrapped.Limit == nil && wrapped.Offset == nil {
			stmt.Query = inner
		}
	} else {
		stmt.Query, err = p.parseSelect()
		if err != nil {
			return nil, fmt.Errorf("failed to parse view query: %w", err)
		}
	}
	// Views store a single SelectStmt: a set operation is kept as
	// SELECT * FROM (<set operation>), like an expression subquery; its
	// first branch names the columns. (The UNION tail used to be dropped
	// silently, then refused.)
	first := stmt.Query
	if cteSelect != nil {
		first = cteSelect
	}
	if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
		setOp, err := p.parseSetOp(stmt.Query)
		if err != nil {
			return nil, fmt.Errorf("failed to parse view query: %w", err)
		}
		alias := p.nextDerivedTableAlias()
		stmt.Query = &SelectStmt{
			Columns: []Expression{&StarExpr{}},
			From:    &TableRef{Name: alias, Alias: alias, SubqueryStmt: setOp},
		}
	}
	// WITH [CASCADED | LOCAL] CHECK OPTION: accepted; views are not
	// updatable here, so there are no writes through them to check.
	if p.current().Type == TokenWith {
		p.advance()
		if strings.EqualFold(p.current().Literal, "CASCADED") || strings.EqualFold(p.current().Literal, "LOCAL") {
			p.advance()
		}
		if _, err := p.expect(TokenCheck); err != nil {
			return nil, err
		}
		if !strings.EqualFold(p.current().Literal, "OPTION") {
			return nil, fmt.Errorf("expected OPTION after WITH CHECK, got %s", p.current().Literal)
		}
		p.advance()
	}
	if len(stmt.Columns) > 0 && len(stmt.Columns) != len(first.Columns) {
		return nil, errColumnListCount
	}
	applyViewColumnAliases(first, stmt.Columns)
	if len(stmt.Columns) == 0 {
		nameViewExpressionColumns(first)
	}

	return stmt, nil
}

// nameViewExpressionColumns gives an unaliased expression item of a view
// its text as alias, as MySQL names the view's column (CREATE VIEW v AS
// SELECT id + 1 FROM t has the column `id + 1`; it was `expr`).
func nameViewExpressionColumns(sel *SelectStmt) {
	if sel == nil || len(sel.ColumnText) != len(sel.Columns) {
		return
	}
	for i, item := range sel.Columns {
		if _, ok := item.(*AliasExpr); ok || sel.ColumnText[i] == "" {
			continue
		}
		sel.Columns[i] = &AliasExpr{Expr: item, Alias: sel.ColumnText[i]}
	}
}

func applyViewColumnAliases(sel *SelectStmt, columns []string) {
	if sel == nil || len(columns) == 0 {
		return
	}
	for i, name := range columns {
		if i >= len(sel.Columns) {
			return
		}
		if alias, ok := sel.Columns[i].(*AliasExpr); ok {
			sel.Columns[i] = &AliasExpr{Expr: alias.Expr, Alias: name}
			continue
		}
		sel.Columns[i] = &AliasExpr{Expr: sel.Columns[i], Alias: name}
	}
}

// parseDropView parses DROP VIEW
func (p *Parser) parseDropView() (*DropViewStmt, error) {
	stmt := &DropViewStmt{}
	p.advance() // consume VIEW

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	name, err := p.expectSchemaQualifiedName()
	if err != nil {
		return nil, err
	}
	stmt.Name = name
	for p.match(TokenComma) {
		more, err := p.expectSchemaQualifiedName()
		if err != nil {
			return nil, err
		}
		stmt.More = append(stmt.More, more)
	}
	// RESTRICT and CASCADE are accepted and ignored, as in MySQL.
	if p.current().Type == TokenCascade || strings.EqualFold(p.current().Literal, "RESTRICT") {
		p.advance()
	}

	return stmt, nil
}

// parseCreateTrigger parses CREATE TRIGGER
func (p *Parser) parseCreateTrigger() (*CreateTriggerStmt, error) {
	stmt := &CreateTriggerStmt{}
	p.advance() // consume TRIGGER

	stmt.IfNotExists = p.parseIfNotExists()

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	// BEFORE, AFTER, or INSTEAD OF
	if p.current().Type == TokenBefore {
		p.advance()
		stmt.Time = "BEFORE"
	} else if p.current().Type == TokenAfter {
		p.advance()
		stmt.Time = "AFTER"
	} else if p.current().Type == TokenInstead {
		p.advance()
		if _, err := p.expect(TokenOf); err != nil {
			return nil, err
		}
		stmt.Time = "INSTEAD OF"
	} else {
		return nil, fmt.Errorf("expected BEFORE, AFTER, or INSTEAD OF")
	}

	// INSERT, UPDATE, DELETE
	switch p.current().Type {
	case TokenInsert:
		stmt.Event = "INSERT"
	case TokenUpdate:
		stmt.Event = "UPDATE"
	case TokenDelete:
		stmt.Event = "DELETE"
	default:
		return nil, fmt.Errorf("expected INSERT, UPDATE, or DELETE")
	}
	p.advance()

	// ON table_name
	if _, err := p.expect(TokenOn); err != nil {
		return nil, err
	}
	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	// FOR EACH ROW (optional)
	if p.match(TokenFor) {
		if _, err := p.expect(TokenEach); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenRow); err != nil {
			return nil, err
		}
	}
	// FOLLOWS | PRECEDES other_trigger
	if isKeywordIdentifier(p.current(), "FOLLOWS") || isKeywordIdentifier(p.current(), "PRECEDES") {
		stmt.Order = strings.ToUpper(p.current().Literal)
		p.advance()
		other, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		stmt.OrderTrigger = other.Literal
	}

	// WHEN condition (optional)
	if p.match(TokenWhen) {
		cond, err := p.parseExpression()
		if err != nil {
			return nil, fmt.Errorf("trigger WHEN: %w", err)
		}
		stmt.Condition = cond
	}

	// Parse BEGIN ... END block
	if p.current().Type == TokenBegin {
		p.advance() // consume BEGIN
		body, err := p.parseTriggerStatementList()
		if err != nil {
			return nil, fmt.Errorf("trigger body: %w", err)
		}
		if p.current().Type != TokenEnd {
			return nil, fmt.Errorf("trigger body: expected END, got %s", p.current().Literal)
		}
		p.advance() // consume END
		stmt.Body = body
	} else if p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		// Single-statement trigger body without BEGIN ... END (valid SQL).
		// Without this, the body is left empty and the trigger silently never
		// fires (executeTriggers skips a zero-length body).
		bodyStmt, err := p.parseTriggerStatement()
		if err != nil {
			return nil, fmt.Errorf("trigger body: %w", err)
		}
		stmt.Body = append(stmt.Body, bodyStmt)
	}

	return stmt, nil
}

// parseDropTrigger parses DROP TRIGGER
func (p *Parser) parseDropTrigger() (*DropTriggerStmt, error) {
	stmt := &DropTriggerStmt{}
	p.advance() // consume TRIGGER

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	return stmt, nil
}

// parseCreateProcedure parses CREATE PROCEDURE
func (p *Parser) parseCreateProcedure() (*CreateProcedureStmt, error) {
	stmt := &CreateProcedureStmt{}
	p.advance() // consume PROCEDURE

	stmt.IfNotExists = p.parseIfNotExists()

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	if p.match(TokenDot) { // db.name
		if name, err = p.expect(TokenIdentifier); err != nil {
			return nil, err
		}
	}
	stmt.Name = name.Literal

	// (parameters)
	open := p.current()
	if p.match(TokenLParen) {
		for !p.match(TokenRParen) {
			param := &ParamDef{Mode: TokenIn}

			// Optional IN/OUT/INOUT keyword
			if p.current().Type == TokenIn {
				param.Mode = TokenIn
				p.advance() // consume IN
			} else if p.current().Type == TokenOut {
				param.Mode = TokenOut
				p.advance() // consume OUT
			} else if p.current().Type == TokenInout {
				param.Mode = TokenInout
				p.advance() // consume INOUT
			}

			paramName, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			param.Name = paramName.Literal

			// Type, with its size and attributes (VARCHAR(10), INT UNSIGNED)
			param.Type = p.current().Type
			typeStart := p.pos
			p.skipTypeText()
			param.TypeText = p.typeTextFrom(typeStart)

			stmt.Params = append(stmt.Params, param)

			if !p.match(TokenComma) && p.current().Type != TokenRParen {
				break
			}
		}
		if p.pos > 0 && p.tokens[p.pos-1].Type == TokenRParen {
			stmt.ParamText = p.inputBetween(open, p.tokens[p.pos-1])
		}
	}
	if err := duplicateRoutineParam(stmt.Params); err != nil {
		return nil, err
	}

	p.skipRoutineCharacteristics()
	bodyStart := p.current()
	defer func() { stmt.BodyText = p.inputFrom(bodyStart) }()

	// Parse procedure body: BEGIN ... END, or (MySQL) a single statement.
	if p.current().Type == TokenBegin || p.isRoutineLabel() {
		body, err := p.parseProcedureBody()
		if err != nil {
			return nil, err
		}
		stmt.Body = body
	} else if p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		body, err := p.parseTriggerStatement() // one statement, compound ones too
		if err != nil {
			return nil, err
		}
		stmt.Body = []Statement{body}
	}

	return stmt, nil
}

// routineWord reports whether tok spells word, whatever token type the
// lexer gave it (LANGUAGE, SQL and NO are keywords).
func routineWord(tok Token, word string) bool {
	return strings.EqualFold(tok.Literal, word)
}

// mysqlFunctionTokens are the names MySQL's lexer returns as function
// tokens when '(' follows (lex.h's sql_functions).
var mysqlFunctionTokens = map[string]bool{
	"ADDDATE": true, "BIT_AND": true, "BIT_OR": true, "BIT_XOR": true, "CAST": true, "COUNT": true,
	"CURDATE": true, "CURTIME": true, "DATE_ADD": true, "DATE_SUB": true, "EXTRACT": true,
	"GROUP_CONCAT": true, "JSON_OBJECTAGG": true, "JSON_ARRAYAGG": true, "MAX": true, "MID": true,
	"MIN": true, "NOW": true, "POSITION": true, "SESSION_USER": true, "STD": true, "STDDEV": true,
	"STDDEV_POP": true, "STDDEV_SAMP": true, "ST_COLLECT": true, "SUBDATE": true, "SUBSTR": true,
	"SUBSTRING": true, "SUM": true, "SYSDATE": true, "SYSTEM_USER": true, "TRIM": true,
	"VARIANCE": true, "VAR_POP": true, "VAR_SAMP": true,
}

// duplicateRoutineParam is MySQL's 1330 for a parameter list naming one
// parameter twice (names compare case-insensitively).
func duplicateRoutineParam(params []*ParamDef) error {
	seen := make(map[string]bool, len(params))
	for _, prm := range params {
		k := strings.ToLower(prm.Name)
		if seen[k] {
			return fmt.Errorf("Duplicate parameter: %s", prm.Name) //nolint:staticcheck // MySQL's message (1330)
		}
		seen[k] = true
	}
	return nil
}

// inputBetween is the input text strictly between tokens open and
// closing, "" when the parser has no input or the tokens no offsets.
func (p *Parser) inputBetween(open, closing Token) string {
	if p.input == "" || open.End == 0 || closing.End == 0 || closing.Pos < open.End || closing.Pos > len(p.input) {
		return ""
	}
	return p.input[open.End:closing.Pos]
}

// inputFrom is the input text from token start through the last token
// read, "" when the parser has no input or the tokens no offsets.
func (p *Parser) inputFrom(start Token) string {
	if p.input == "" || start.End == 0 || p.pos == 0 {
		return ""
	}
	last := p.tokens[p.pos-1]
	if last.End == 0 || last.End < start.Pos || last.End > len(p.input) {
		return ""
	}
	return p.input[start.Pos:last.End]
}

// skipRoutineCharacteristics skips the characteristics MySQL allows
// between a routine's parameter list and its body: COMMENT 'text',
// LANGUAGE SQL, [NOT] DETERMINISTIC, CONTAINS SQL, NO SQL, READS SQL
// DATA, MODIFIES SQL DATA and SQL SECURITY {DEFINER | INVOKER}. They do
// not change how CobaltDB runs the routine.
func (p *Parser) skipRoutineCharacteristics() {
	for {
		tok := p.current()
		switch {
		case routineWord(tok, "COMMENT"):
			p.advance()
			if p.current().Type == TokenString {
				p.advance()
			}
		case routineWord(tok, "LANGUAGE"):
			p.advance()
			p.advance() // SQL
		case tok.Type == TokenNot && routineWord(p.peek(), "DETERMINISTIC"):
			p.advance()
			p.advance()
		case routineWord(tok, "DETERMINISTIC"):
			p.advance()
		case routineWord(tok, "CONTAINS"), routineWord(tok, "NO"):
			p.advance()
			p.advance() // SQL
		case routineWord(tok, "READS"), routineWord(tok, "MODIFIES"):
			p.advance()
			p.advance() // SQL
			p.advance() // DATA
		case routineWord(tok, "SQL") && routineWord(p.peek(), "SECURITY"):
			p.advance()
			p.advance()
			p.advance() // DEFINER | INVOKER
		default:
			return
		}
	}
}

// parseDropProcedure parses DROP PROCEDURE
func (p *Parser) parseDropProcedure() (*DropProcedureStmt, error) {
	stmt := &DropProcedureStmt{}
	p.advance() // consume PROCEDURE

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	return stmt, nil
}

// parseDropPolicy parses DROP POLICY
func (p *Parser) parseDropPolicy() (*DropPolicyStmt, error) {
	stmt := &DropPolicyStmt{}
	p.advance() // consume POLICY

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	// ON table (optional but recommended)
	if p.current().Type == TokenOn {
		p.advance() // consume ON
		table, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		stmt.Table = table.Literal
	}

	return stmt, nil
}

// parseDrop parses a DROP statement
// parseCreateDatabase parses CREATE {DATABASE | SCHEMA} [IF NOT EXISTS]
// name [options]; of the options only the collation is kept
// (parseDatabaseCollation).
func (p *Parser) parseCreateDatabase() (*CreateDatabaseStmt, error) {
	p.advance() // consume DATABASE / SCHEMA
	stmt := &CreateDatabaseStmt{}
	if p.match(TokenIf) {
		if _, err := p.expect(TokenNot); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfNotExists = true
	}
	name := p.current()
	if name.Type != TokenIdentifier {
		return nil, fmt.Errorf("expected database name, got %s", name.Literal)
	}
	stmt.Name = name.Literal
	p.advance()
	stmt.Collation = p.parseDatabaseCollation()
	return stmt, nil
}

// parseDatabaseCollation reads the rest of a CREATE/ALTER DATABASE
// statement's options and returns the collation they set: COLLATE's, else
// the default collation of CHARACTER SET's character set, else "".
func (p *Parser) parseDatabaseCollation() string {
	collation, charset := "", ""
	for p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		word := strings.ToUpper(p.current().Literal)
		switch {
		case word == "COLLATE":
			p.advance()
			p.match(TokenEq)
			collation = strings.ToLower(p.current().Literal)
		case word == "CHARSET" || (word == "CHARACTER" && strings.EqualFold(p.peek().Literal, "SET")):
			if word == "CHARACTER" {
				p.advance()
			}
			p.advance()
			p.match(TokenEq)
			charset = p.current().Literal
		}
		if p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
			p.advance()
		}
	}
	if collation == "" && charset != "" && !strings.EqualFold(charset, "DEFAULT") {
		collation = CharsetDefaultCollation(charset)
	}
	if strings.EqualFold(collation, "default") {
		collation = ""
	}
	return collation
}

func (p *Parser) parseDrop() (Statement, error) {
	p.advance() // consume DROP
	// DROP TEMPORARY TABLE drops temporary tables only.
	temporary := false
	if isKeywordIdentifier(p.current(), "TEMPORARY") && p.peek().Type == TokenTable {
		p.advance()
		temporary = true
	}

	if isKeywordIdentifier(p.current(), "DATABASE") || isKeywordIdentifier(p.current(), "SCHEMA") {
		return p.parseDropDatabase()
	}

	if strings.EqualFold(p.current().Literal, "TABLES") {
		// DROP TABLES t1, t2 is DROP TABLE (MySQL accepts the plural).
		p.tokens[p.pos].Type = TokenTable
	}
	switch p.current().Type {
	case TokenTable:
		stmt, err := p.parseDropTable()
		if err == nil {
			stmt.Temporary = temporary
		}
		return stmt, err
	case TokenIndex:
		stmt, err := p.parseDropIndex()
		if err != nil {
			return nil, err
		}
		if stmt.Table != "" && strings.EqualFold(stmt.Index, "PRIMARY") {
			// DROP INDEX `PRIMARY` ON t drops the primary key, as in MySQL.
			return &AlterTableStmt{Table: stmt.Table, Action: "DROP_PRIMARY_KEY"}, nil
		}
		return stmt, nil
	case TokenView:
		return p.parseDropView()
	case TokenCollection:
		return p.parseDropCollection()
	case TokenTrigger:
		return p.parseDropTrigger()
	case TokenProcedure:
		return p.parseDropProcedure()
	case TokenMaterialized:
		return p.parseDropMaterializedView()
	case TokenPolicy:
		return p.parseDropPolicy()
	default:
		if routineWord(p.current(), "EVENT") {
			return p.parseDropEvent()
		}
		if routineWord(p.current(), "FUNCTION") {
			stmt, err := p.parseDropProcedure() // consumes FUNCTION like PROCEDURE
			if err != nil {
				return nil, err
			}
			stmt.IsFunction = true
			return stmt, nil
		}
		return nil, fmt.Errorf("unexpected token after DROP: %s", p.current().Literal)
	}
}

// parseAlterDatabase parses ALTER {DATABASE | SCHEMA} [name] options; of
// the options only the collation is kept (parseDatabaseCollation).
func (p *Parser) parseAlterDatabase() (*AlterDatabaseStmt, error) {
	p.advance() // consume ALTER
	p.advance() // consume DATABASE / SCHEMA
	stmt := &AlterDatabaseStmt{}
	if cur := p.current(); cur.Type == TokenIdentifier {
		switch strings.ToUpper(cur.Literal) {
		case "CHARACTER", "CHARSET", "COLLATE", "DEFAULT", "READ", "ENCRYPTION":
		default:
			stmt.Name = cur.Literal
			p.advance()
		}
	}
	stmt.Collation = p.parseDatabaseCollation()
	return stmt, nil
}

// parseDropDatabase parses DROP {DATABASE | SCHEMA} [IF EXISTS] name.
func (p *Parser) parseDropDatabase() (*DropDatabaseStmt, error) {
	p.advance() // consume DATABASE / SCHEMA
	stmt := &DropDatabaseStmt{}
	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}
	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal
	return stmt, nil
}

// parseDropCollection parses DROP COLLECTION
func (p *Parser) parseDropCollection() (*DropCollectionStmt, error) {
	stmt := &DropCollectionStmt{}
	p.advance() // consume COLLECTION

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal
	return stmt, nil
}

// parseDropTable parses DROP TABLE
func (p *Parser) parseDropTable() (*DropTableStmt, error) {
	stmt := &DropTableStmt{}
	p.advance() // consume TABLE

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal
	for p.match(TokenComma) {
		more, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		stmt.More = append(stmt.More, more.Literal)
	}
	// MySQL's RESTRICT / CASCADE do nothing.
	if isKeywordIdentifier(p.current(), "RESTRICT") || p.current().Type == TokenCascade {
		p.advance()
	}

	return stmt, nil
}

// parseDropIndex parses DROP INDEX
func (p *Parser) parseDropIndex() (*DropIndexStmt, error) {
	stmt := &DropIndexStmt{}
	p.advance() // consume INDEX

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	index, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Index = index.Literal
	if p.match(TokenOn) {
		table, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		stmt.Table = table.Literal
	}
	p.skipIndexOptions() // ALGORITHM=INPLACE, LOCK=NONE

	return stmt, nil
}

// parseAlterTable parses ALTER TABLE name action [, action ...] with the
// MySQL actions migrations emit (ADD/DROP INDEX, MODIFY, CHANGE, ALTER
// COLUMN ... DEFAULT, FIRST/AFTER, table options).
func (p *Parser) parseAlterTable() (*AlterTableStmt, error) {
	p.advance() // consume ALTER

	if _, err := p.expect(TokenTable); err != nil {
		return nil, err
	}

	// Table name (allow keywords as table names)
	tableName := p.current()
	if tableName.Type == TokenIdentifier || (tableName.Literal != "" && tableName.Type != TokenEOF) {
		p.advance()
	} else {
		return nil, fmt.Errorf("expected table name, got %s", tableName.Literal)
	}

	if t := p.current().Type; t == TokenEOF || t == TokenSemicolon {
		// ALTER TABLE t with no action: a no-op, as in MySQL.
		return &AlterTableStmt{Table: tableName.Literal, Action: "TABLE_OPTIONS", AutoIncrement: -1}, nil
	}
	var first *AlterTableStmt
	for {
		stmt := &AlterTableStmt{Table: tableName.Literal}
		if err := p.parseAlterTableAction(stmt); err != nil {
			return nil, err
		}
		extra := stmt.More // ADD (c1 ..., c2 ...) yields one action per column
		stmt.More = nil
		if first == nil {
			first = stmt
		} else {
			first.More = append(first.More, stmt)
		}
		first.More = append(first.More, extra...)
		if !p.match(TokenComma) {
			break
		}
	}
	return first, nil
}

// alterName accepts an identifier or a keyword used as a name.
func (p *Parser) alterName(what string) (string, error) {
	tok := p.current()
	if tok.Type != TokenIdentifier && !tok.Quoted && mysqlKeywords[strings.ToUpper(tok.Literal)] {
		// A reserved word names nothing unquoted (DROP INDEX IF EXISTS i).
		return "", syntaxErrorAt(fmt.Errorf("expected %s, got %s", what, tok.Literal), p.input, tok)
	}
	if tok.Type == TokenIdentifier || (tok.Literal != "" && tok.Type != TokenEOF && tok.Type != TokenComma &&
		tok.Type != TokenLParen && tok.Type != TokenSemicolon) {
		p.advance()
		return tok.Literal, nil
	}
	return "", fmt.Errorf("expected %s, got %s", what, tok.Literal)
}

// parseColumnPosition parses an optional FIRST or AFTER col.
func (p *Parser) parseColumnPosition(stmt *AlterTableStmt) error {
	switch {
	case isKeywordIdentifier(p.current(), "FIRST"):
		p.advance()
		stmt.First = true
	case isKeywordIdentifier(p.current(), "AFTER") || p.current().Type == TokenAfter:
		p.advance()
		col, err := p.alterName("column name after AFTER")
		if err != nil {
			return err
		}
		stmt.After = col
	}
	return nil
}

// parseIndexKeyword consumes INDEX or KEY, reporting whether one was there.
func (p *Parser) parseIndexKeyword() bool {
	if p.current().Type == TokenIndex || p.current().Type == TokenKey {
		p.advance()
		return true
	}
	return false
}

// parseAlterIndexDef parses [name] (col, ...) [index options] of ADD INDEX.
func (p *Parser) parseAlterIndexDef(stmt *AlterTableStmt) error {
	if p.current().Type != TokenLParen {
		name, err := p.alterName("index name")
		if err != nil {
			return err
		}
		stmt.ConstraintName = name
	}
	// USING BTREE before the column list
	if p.current().Type == TokenUsing {
		p.advance()
		p.advance()
	}
	cols, err := p.parseParenthesizedIndexColumns()
	if err != nil {
		return err
	}
	stmt.ConstraintColumns = cols
	stmt.ConstraintColumnOptions = p.indexColumnOptions
	p.indexComment, p.indexInvisible, p.indexParser = "", false, ""
	p.skipIndexOptions()
	stmt.ConstraintComment = p.indexComment
	stmt.ConstraintInvisible = p.indexInvisible
	stmt.ConstraintParser = p.indexParser
	return nil
}

// parseParenthesizedIndexColumns parses (col [(len)] [ASC|DESC], ...).
func (p *Parser) parseParenthesizedIndexColumns() ([]string, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	cols, err := p.parseIndexColumnList()
	if err != nil {
		return nil, err
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return cols, nil
}

func (p *Parser) parseAlterTableAction(stmt *AlterTableStmt) error {
	switch p.current().Type {
	case TokenCoalesce:
		// COALESCE PARTITION n (HASH/KEY tables)
		p.advance()
		if _, err := p.expect(TokenPartition); err != nil {
			return err
		}
		n, err := p.partitionCountLiteral()
		if err != nil {
			return err
		}
		stmt.Action = "COALESCE_PARTITION"
		stmt.PartitionCount = n
		return nil
	case TokenTruncate:
		// TRUNCATE PARTITION p1[, p2 ...] | ALL
		p.advance()
		if _, err := p.expect(TokenPartition); err != nil {
			return err
		}
		stmt.Action = "TRUNCATE_PARTITION"
		if p.match(TokenAll) {
			return nil
		}
		names, err := p.partitionNameList()
		if err != nil {
			return err
		}
		stmt.PartitionNames = names
		return nil
	case TokenAdd:
		p.advance()
		return p.parseAlterAdd(stmt)

	case TokenDrop:
		p.advance()
		switch {
		case p.current().Type == TokenPartition:
			// DROP PARTITION p1[, p2 ...]
			p.advance()
			stmt.Action = "DROP_PARTITION"
			names, err := p.partitionNameList()
			if err != nil {
				return err
			}
			stmt.PartitionNames = names
			return nil
		case isKeywordIdentifier(p.current(), "CONSTRAINT") || p.current().Type == TokenCheck:
			isCheck := p.current().Type == TokenCheck
			p.advance()
			name, err := p.alterName("constraint name")
			if err != nil {
				return err
			}
			stmt.Action = "DROP_CONSTRAINT"
			stmt.ConstraintName = name
			if isCheck {
				stmt.ConstraintType = "CHECK"
			}
		case p.current().Type == TokenForeign:
			p.advance()
			if _, err := p.expect(TokenKey); err != nil {
				return err
			}
			name, err := p.alterName("foreign key name")
			if err != nil {
				return err
			}
			stmt.Action = "DROP_CONSTRAINT"
			stmt.ConstraintName = name
			stmt.ConstraintType = "FOREIGN KEY"
		case p.current().Type == TokenIndex || p.current().Type == TokenKey:
			p.advance()
			name, err := p.alterName("index name")
			if err != nil {
				return err
			}
			stmt.Action = "DROP_INDEX"
			stmt.ConstraintName = name
		case p.current().Type == TokenPrimary:
			p.advance()
			if _, err := p.expect(TokenKey); err != nil {
				return err
			}
			stmt.Action = "DROP_PRIMARY_KEY"
		default:
			p.match(TokenColumn) // COLUMN keyword is optional
			name, err := p.alterName("column name")
			if err != nil {
				return err
			}
			stmt.Action = "DROP"
			stmt.NewName = name // the dropped column
		}

	case TokenRename:
		// RENAME [TO|AS] new_name, RENAME COLUMN old TO new
		p.advance()
		if p.match(TokenColumn) {
			oldName, err := p.alterName("old column name")
			if err != nil {
				return err
			}
			if !strings.EqualFold(p.current().Literal, "TO") {
				return fmt.Errorf("expected TO, got %s", p.current().Literal)
			}
			p.advance()
			newName, err := p.alterName("new column name")
			if err != nil {
				return err
			}
			stmt.Action = "RENAME_COLUMN"
			stmt.OldName, stmt.NewName = oldName, newName
			return nil
		}
		if p.current().Type == TokenIndex || p.current().Type == TokenKey {
			// RENAME {INDEX | KEY} old TO new
			p.advance()
			oldName, err := p.alterName("old index name")
			if err != nil {
				return err
			}
			if !strings.EqualFold(p.current().Literal, "TO") {
				return fmt.Errorf("expected TO, got %s", p.current().Literal)
			}
			p.advance()
			newName, err := p.alterName("new index name")
			if err != nil {
				return err
			}
			stmt.Action = "RENAME_INDEX"
			stmt.OldName, stmt.NewName = oldName, newName
			return nil
		}
		if strings.EqualFold(p.current().Literal, "TO") || p.current().Type == TokenAs {
			p.advance()
		}
		newName, err := p.alterName("new table name")
		if err != nil {
			return err
		}
		stmt.Action = "RENAME_TABLE"
		stmt.NewName = newName

	case TokenAlter:
		// ALTER [COLUMN] col SET DEFAULT expr | DROP DEFAULT
		p.advance()
		if p.current().Type == TokenCheck || isKeywordIdentifier(p.current(), "CONSTRAINT") {
			// ALTER CHECK | CONSTRAINT name [NOT] ENFORCED (MySQL 8.0.19):
			// only checks are affected, as in MySQL.
			p.advance()
			name, err := p.alterName("constraint name")
			if err != nil {
				return err
			}
			notEnforced := p.current().Type == TokenNot
			if !isKeywordIdentifier(p.current(), "ENFORCED") && !notEnforced {
				return fmt.Errorf("expected [NOT] ENFORCED after ALTER CHECK %s", name)
			}
			p.checkEnforced()
			stmt.Action = "ALTER_CHECK"
			stmt.ConstraintName = name
			stmt.ConstraintType = "CHECK"
			stmt.ConstraintNotEnforced = notEnforced
			return nil
		}
		if p.match(TokenIndex) {
			// ALTER INDEX idx VISIBLE | INVISIBLE (MySQL 8): index
			// visibility is an optimizer hint; the index is checked to
			// exist and kept as it is.
			name, err := p.alterName("index name")
			if err != nil {
				return err
			}
			word := strings.ToUpper(p.current().Literal)
			if word != "VISIBLE" && word != "INVISIBLE" {
				return fmt.Errorf("expected VISIBLE or INVISIBLE after ALTER INDEX %s", name)
			}
			p.advance()
			stmt.Action = "INDEX_VISIBILITY"
			stmt.OldName = name
			stmt.ConstraintInvisible = word == "INVISIBLE"
			return nil
		}
		p.match(TokenColumn)
		name, err := p.alterName("column name")
		if err != nil {
			return err
		}
		stmt.OldName = name
		switch {
		case p.match(TokenSet):
			if isKeywordIdentifier(p.current(), "VISIBLE") || isKeywordIdentifier(p.current(), "INVISIBLE") {
				// ALTER COLUMN c SET VISIBLE | INVISIBLE (MySQL 8.0.23)
				stmt.Action = "SET_VISIBILITY"
				stmt.Column.Invisible = isKeywordIdentifier(p.current(), "INVISIBLE")
				p.advance()
				break
			}
			if _, err := p.expect(TokenDefault); err != nil {
				return err
			}
			// SET DEFAULT (expr) is an expression default, as in CREATE
			// TABLE, but MySQL's ALTER reads a parenthesized plain literal
			// as the literal: SET DEFAULT (5) is '5', (-2) an expression.
			parenthesized := p.current().Type == TokenLParen
			unsignedLiteral := p.peek().Type == TokenNumber || p.peek().Type == TokenString
			def, err := p.parseExpression()
			if err != nil {
				return err
			}
			switch def.(type) {
			case *NumberLiteral, *StringLiteral:
				stmt.Column.DefaultParenthesized = parenthesized && !unsignedLiteral
			default:
				stmt.Column.DefaultParenthesized = parenthesized
			}
			stmt.Action = "SET_DEFAULT"
			stmt.Column.Default = def
		case p.match(TokenDrop):
			if _, err := p.expect(TokenDefault); err != nil {
				return err
			}
			stmt.Action = "DROP_DEFAULT"
		case isKeywordIdentifier(p.current(), "VISIBLE"), isKeywordIdentifier(p.current(), "INVISIBLE"):
			// ALTER COLUMN c SET VISIBLE | INVISIBLE is read above as SET;
			// this is the bare MySQL 8 form without SET.
			stmt.Action = "SET_VISIBILITY"
			stmt.Column.Invisible = isKeywordIdentifier(p.current(), "INVISIBLE")
			p.advance()
		default:
			return fmt.Errorf("expected SET DEFAULT or DROP DEFAULT after ALTER COLUMN %s", name)
		}

	case TokenPartition:
		// PARTITION BY ...: partition the table (again).
		p.advance()
		if _, err := p.expect(TokenBy); err != nil {
			return err
		}
		def, err := p.parsePartitionBy()
		if err != nil {
			return err
		}
		stmt.Action = "PARTITION_BY"
		stmt.NewPartitions = def
		return nil
	case TokenIdentifier, TokenDefault, TokenAutoIncrement:
		word := strings.ToUpper(p.current().Literal)
		switch {
		case word == "REMOVE" && isKeywordIdentifier(p.peek(), "PARTITIONING"):
			p.advance()
			p.advance()
			stmt.Action = "REMOVE_PARTITIONING"
			return nil
		case word == "REBUILD" && p.peek().Type == TokenPartition:
			// REBUILD PARTITION p[, ...] | ALL: InnoDB rebuilds them; here
			// the names are only checked.
			p.advance()
			p.advance()
			stmt.Action = "REBUILD_PARTITION"
			if p.match(TokenAll) {
				return nil
			}
			names, err := p.partitionNameList()
			if err != nil {
				return err
			}
			stmt.PartitionNames = names
			return nil
		case word == "REORGANIZE":
			// REORGANIZE PARTITION p[, ...] INTO (PARTITION ..., ...)
			p.advance()
			if _, err := p.expect(TokenPartition); err != nil {
				return err
			}
			names, err := p.partitionNameList()
			if err != nil {
				return err
			}
			if !(p.current().Type == TokenInto || strings.EqualFold(p.current().Literal, "INTO")) {
				return fmt.Errorf("expected INTO after REORGANIZE PARTITION names")
			}
			p.advance()
			stmt.Action = "REORGANIZE_PARTITION"
			stmt.PartitionNames = names
			stmt.NewPartitions = &PartitionDef{}
			return p.parsePartitionDefs(stmt.NewPartitions)
		case word == "MODIFY":
			p.advance()
			p.match(TokenColumn)
			col, err := p.parseColumnDef()
			if err != nil {
				return err
			}
			stmt.Action = "MODIFY"
			stmt.Column = *col
			stmt.More = append(stmt.More, columnCheckActions(stmt.Table, col)...)
			return p.parseColumnPosition(stmt)
		case word == "CHANGE":
			p.advance()
			p.match(TokenColumn)
			oldName, err := p.alterName("column name")
			if err != nil {
				return err
			}
			col, err := p.parseColumnDef()
			if err != nil {
				return err
			}
			stmt.Action = "CHANGE"
			stmt.OldName = oldName
			stmt.Column = *col
			stmt.More = append(stmt.More, columnCheckActions(stmt.Table, col)...)
			return p.parseColumnPosition(stmt)
		case (word == "ENABLE" || word == "DISABLE") && isKeywordIdentifier(p.peek(), "KEYS"):
			// MySQL's ALTER TABLE ... DISABLE|ENABLE KEYS (mysqldump wraps
			// every INSERT block in them) only defers non-unique index
			// maintenance; indexes here are always maintained.
			p.advance()
			p.advance()
			stmt.Action = "KEYS_HINT"
			stmt.KeysToggle = true
		case word == "ENABLE":
			p.advance()
			for _, want := range []string{"ROW", "LEVEL", "SECURITY"} {
				if !strings.EqualFold(p.current().Literal, want) {
					return fmt.Errorf("expected %s in ENABLE ROW LEVEL SECURITY, got %s", want, p.current().Literal)
				}
				p.advance()
			}
			stmt.Action = "ENABLE_RLS"
		case word == "CONVERT":
			// CONVERT TO CHARACTER SET x [COLLATE y] (or CHARSET x): the
			// table default and every text column take the collation (y,
			// else x's default); text is UTF-8 already.
			p.advance()
			if !strings.EqualFold(p.current().Literal, "TO") {
				return fmt.Errorf("expected TO after CONVERT, got %s", p.current().Literal)
			}
			p.advance()
			charset, collation := "", ""
			for p.current().Type != TokenComma && p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
				w := strings.ToUpper(p.current().Literal)
				p.advance()
				switch w {
				case "CHARACTER", "DEFAULT", "=":
					continue
				case "SET", "CHARSET":
					p.match(TokenEq)
					charset = p.current().Literal
					p.advance()
				case "COLLATE":
					p.match(TokenEq)
					collation = p.current().Literal
					p.advance()
				}
			}
			if collation == "" && charset != "" && !strings.EqualFold(charset, "DEFAULT") {
				collation = CharsetDefaultCollation(charset)
			}
			stmt.Action = "CONVERT_CHARSET"
			stmt.TableCollation = collation
		case word == "WITHOUT" && isKeywordIdentifier(p.peek(), "VALIDATION"):
			// Only EXCHANGE PARTITION takes it; MySQL's message names WITH.
			return fmt.Errorf("Incorrect usage of ALTER and WITH VALIDATION") //nolint:staticcheck // MySQL's message (1221)
		case word == "EXCHANGE" && p.peek().Type == TokenPartition:
			// EXCHANGE PARTITION p WITH TABLE t [{WITH | WITHOUT} VALIDATION]
			p.advance()
			p.advance()
			part, err := p.expect(TokenIdentifier)
			if err != nil {
				return err
			}
			if _, err := p.expect(TokenWith); err != nil {
				return err
			}
			if _, err := p.expect(TokenTable); err != nil {
				return err
			}
			table, err := p.alterName("table name")
			if err != nil {
				return err
			}
			stmt.Action = "EXCHANGE_PARTITION"
			stmt.PartitionNames = []string{part.Literal}
			stmt.ExchangeTable = table
			switch {
			case p.current().Type == TokenWith && isKeywordIdentifier(p.peek(), "VALIDATION"):
				p.advance()
				p.advance()
			case isKeywordIdentifier(p.current(), "WITHOUT") && isKeywordIdentifier(p.peek(), "VALIDATION"):
				p.advance()
				p.advance()
				stmt.WithoutValidation = true
			}
			return nil
		case word == "ALGORITHM" || word == "LOCK" || word == "FORCE":
			// Online DDL hints: ALGORITHM [=] INPLACE, LOCK [=] NONE, FORCE.
			p.advance()
			stmt.Force = word == "FORCE"
			if word != "FORCE" {
				p.match(TokenEq)
				value := strings.ToUpper(p.current().Literal)
				if word == "ALGORITHM" {
					switch value {
					case "DEFAULT", "INSTANT", "INPLACE", "COPY":
					default:
						return fmt.Errorf("Unknown ALGORITHM '%s'", p.current().Literal) //nolint:staticcheck // MySQL's message (1800)
					}
					stmt.Algorithm = value
				} else {
					switch value {
					case "DEFAULT", "NONE", "SHARED", "EXCLUSIVE":
					default:
						return fmt.Errorf("Unknown LOCK type '%s'", p.current().Literal) //nolint:staticcheck // MySQL's message (1801)
					}
					stmt.Lock = value
				}
				p.advance()
			}
			stmt.Action = "KEYS_HINT"
		default:
			// Table options: ENGINE=..., AUTO_INCREMENT=n, COMMENT=...
			opts := &CreateTableStmt{AutoIncrementStart: -1}
			start := p.pos
			if err := p.parseTableOptions(opts); err != nil {
				return err
			}
			if p.pos == start {
				return fmt.Errorf("unsupported ALTER TABLE action: %s", p.current().Literal)
			}
			// parseTableOptions takes the comma before a following action
			// (DEFAULT CHARSET=x, MODIFY ...); leave it to the action list.
			if p.tokens[p.pos-1].Type == TokenComma {
				p.pos--
			}
			stmt.Action = "KEYS_HINT"
			if opts.AutoIncrementStart >= 0 {
				stmt.Action = "AUTO_INCREMENT"
			}
			stmt.AutoIncrement = opts.AutoIncrementStart
			stmt.Engine = opts.Engine
			for _, tok := range p.tokens[start:p.pos] {
				if isKeywordIdentifier(tok, "COMMENT") {
					comment := opts.Comment
					stmt.TableComment = &comment
				}
			}
			if opts.RowFormat != "" {
				if opts.Options == nil {
					opts.Options = map[string]string{}
				}
				opts.Options["ROW_FORMAT"] = opts.RowFormat
			}
			if opts.Collation != "" || stmt.TableComment != nil || len(opts.Options) > 0 {
				stmt.Action = "TABLE_OPTIONS"
				stmt.TableCollation = opts.Collation
				stmt.TableOptions = opts.Options
			}
		}

	case TokenWith:
		if !isKeywordIdentifier(p.peek(), "VALIDATION") {
			return syntaxErrorAt(fmt.Errorf("unexpected WITH in ALTER TABLE"), p.input, p.current())
		}
		// Only EXCHANGE PARTITION takes it.
		return fmt.Errorf("Incorrect usage of ALTER and WITH VALIDATION") //nolint:staticcheck // MySQL's message (1221)
	case TokenOrder:
		// ALTER TABLE t ORDER BY col [ASC | DESC], ...: MySQL reorders the
		// rows once (InnoDB ignores it for a table with a primary key).
		// Rows here have no physical order a query without ORDER BY may
		// rely on, so it is accepted as a no-op; it must be the last
		// action, as its column list takes the remaining commas.
		p.advance()
		if _, err := p.expect(TokenBy); err != nil {
			return err
		}
		for {
			// MySQL's alter_order_list: [table.]column [ASC | DESC], ...
			if _, err := p.alterName("column name"); err != nil {
				return err
			}
			for p.current().Type == TokenDot {
				p.advance()
				if _, err := p.alterName("column name"); err != nil {
					return err
				}
			}
			if p.current().Type == TokenAsc || p.current().Type == TokenDesc {
				p.advance()
			}
			if !p.match(TokenComma) {
				break
			}
		}
		if t := p.current(); t.Type != TokenEOF && t.Type != TokenSemicolon {
			return syntaxErrorAt(fmt.Errorf("ORDER BY must be ALTER TABLE's last action"), p.input, t)
		}
		stmt.Action = "KEYS_HINT"
		stmt.Reorder = true
	default:
		return fmt.Errorf("expected ADD, DROP, MODIFY, CHANGE, ALTER, RENAME, ORDER BY or a table option, got %s", p.current().Literal)
	}
	return nil
}

func (p *Parser) parseAlterTableAddConstraint(stmt *AlterTableStmt) error {
	p.advance() // consume CONSTRAINT
	stmt.Action = "ADD_CONSTRAINT"
	switch p.current().Type {
	case TokenPrimary, TokenUnique, TokenForeign, TokenCheck:
		// ADD CONSTRAINT UNIQUE KEY name (...): the symbol is optional in
		// MySQL (Mattermost's migrations leave it out).
		return p.parseAlterConstraintBody(stmt)
	}
	constraintName := p.current()
	if constraintName.Type != TokenIdentifier && (constraintName.Literal == "" || constraintName.Type == TokenEOF) {
		return fmt.Errorf("expected constraint name, got %s", constraintName.Literal)
	}
	stmt.ConstraintName = constraintName.Literal
	p.advance()
	return p.parseAlterConstraintBody(stmt)
}

// parseAlterConstraintBody parses UNIQUE (...), PRIMARY KEY (...), FOREIGN
// KEY ... REFERENCES ... or CHECK (...) of ADD [CONSTRAINT name].
func (p *Parser) parseAlterConstraintBody(stmt *AlterTableStmt) error {
	switch p.current().Type {
	case TokenPrimary:
		p.advance()
		if _, err := p.expect(TokenKey); err != nil {
			return err
		}
		stmt.Action = "ADD_PRIMARY_KEY"
		return p.parseAlterIndexDef(stmt)
	case TokenUnique:
		p.advance()
		p.parseIndexKeyword()
		if p.current().Type != TokenLParen {
			name, err := p.alterName("index name")
			if err != nil {
				return err
			}
			// MySQL names the key after index_name when given, else after
			// the constraint symbol.
			stmt.ConstraintName = name
		}
		cols, err := p.parseParenthesizedIndexColumns()
		if err != nil {
			return err
		}
		stmt.ConstraintType = "UNIQUE"
		stmt.ConstraintColumns = cols
		stmt.ConstraintColumnOptions = p.indexColumnOptions
		p.indexComment, p.indexInvisible, p.indexParser = "", false, ""
		p.skipIndexOptions()
		stmt.ConstraintComment = p.indexComment
		stmt.ConstraintInvisible = p.indexInvisible
		return nil
	case TokenForeign:
		p.advance()
		fk, err := p.parseForeignKeyDef()
		if err != nil {
			return err
		}
		fk.Name = stmt.ConstraintName
		stmt.ConstraintType = "FOREIGN KEY"
		stmt.ConstraintColumns = append([]string(nil), fk.Columns...)
		stmt.ForeignKey = fk
		return nil
	case TokenCheck:
		p.advance()
		if _, err := p.expect(TokenLParen); err != nil {
			return err
		}
		checkExpr, err := p.parseExpression()
		if err != nil {
			return err
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return err
		}
		stmt.ConstraintNotEnforced = !p.checkEnforced()
		stmt.ConstraintType = "CHECK"
		stmt.ConstraintCheck = checkExpr
		return nil
	default:
		return fmt.Errorf("unsupported ALTER TABLE ADD CONSTRAINT type: %s", p.current().Literal)
	}
}

// parseCall parses CALL procedure statement
func (p *Parser) parseCall() (*CallProcedureStmt, error) {
	p.advance() // consume CALL

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	if p.match(TokenDot) { // db.name
		if name, err = p.expect(TokenIdentifier); err != nil {
			return nil, err
		}
	}

	stmt := &CallProcedureStmt{
		Name: name.Literal,
	}

	// Parse arguments
	if p.match(TokenLParen) {
		for !p.match(TokenRParen) {
			arg, err := p.parseCallArg()
			if err != nil {
				return nil, err
			}
			stmt.Args = append(stmt.Args, arg)
			stmt.Params = append(stmt.Params, arg.Expr)
			if !p.match(TokenComma) {
				if _, err := p.expect(TokenRParen); err != nil {
					return nil, err
				}
				break
			}
		}
	}

	// Placeholder ordinals are assigned at creation in appearance order
	// (parsePrimary); no per-argument reindexing is needed.
	return stmt, nil
}

func (p *Parser) parseCallArg() (CallArg, error) {
	if p.current().Type == TokenIdentifier && p.peek().Type == TokenFatArrow {
		name := p.current().Literal
		p.advance() // consume name
		p.advance() // consume =>
		expr, err := p.parseExpression()
		if err != nil {
			return CallArg{}, err
		}
		return CallArg{Name: name, Expr: expr}, nil
	}

	userVar := ""
	if cur := p.current(); cur.Type == TokenIdentifier && strings.HasPrefix(cur.Literal, "@") &&
		!strings.HasPrefix(cur.Literal, "@@") && (p.peek().Type == TokenComma || p.peek().Type == TokenRParen) {
		userVar = cur.Literal
	}
	expr, err := p.parseExpression()
	if err != nil {
		return CallArg{}, err
	}
	return CallArg{Expr: expr, Var: userVar}, nil
}

// parseCreateMaterializedView parses CREATE MATERIALIZED VIEW
func (p *Parser) parseCreateMaterializedView() (*CreateMaterializedViewStmt, error) {
	stmt := &CreateMaterializedViewStmt{}
	p.advance() // consume MATERIALIZED
	if _, err := p.expect(TokenView); err != nil {
		return nil, err
	}

	stmt.IfNotExists = p.parseIfNotExists()

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	if _, err := p.expect(TokenAs); err != nil {
		return nil, err
	}
	stmt.Query, err = p.parseSelect()
	if err != nil {
		return nil, fmt.Errorf("failed to parse materialized view query: %w", err)
	}
	// Materialized views store a single SelectStmt; a set-operation tail was
	// previously dropped silently (see parseCreateView).
	if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
		return nil, fmt.Errorf("%s is not supported in CREATE MATERIALIZED VIEW", p.current().Literal)
	}

	return stmt, nil
}

// parseDropMaterializedView parses DROP MATERIALIZED VIEW
func (p *Parser) parseDropMaterializedView() (*DropMaterializedViewStmt, error) {
	stmt := &DropMaterializedViewStmt{}
	p.advance() // consume MATERIALIZED
	if _, err := p.expect(TokenView); err != nil {
		return nil, err
	}

	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	return stmt, nil
}

// parseCreateFTSIndex parses CREATE FULLTEXT INDEX
func (p *Parser) parseCreateFTSIndex() (*CreateFTSIndexStmt, error) {
	stmt := &CreateFTSIndexStmt{}
	p.advance() // consume FULLTEXT

	if _, err := p.expect(TokenIndex); err != nil {
		return nil, err
	}

	stmt.IfNotExists = p.parseIfNotExists()

	index, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Index = index.Literal

	if _, err := p.expect(TokenOn); err != nil {
		return nil, err
	}

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	columns, err := p.parseIdentifierList()
	if err != nil {
		return nil, err
	}
	stmt.Columns = columns

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	p.indexComment, p.indexInvisible, p.indexParser = "", false, ""
	p.skipIndexOptions()
	stmt.Parser = p.indexParser
	stmt.Invisible = p.indexInvisible

	return stmt, nil
}

// parseCreateVectorIndex parses CREATE VECTOR INDEX
// CREATE VECTOR INDEX [IF NOT EXISTS] idx_name ON table_name (column_name)
func (p *Parser) parseCreateVectorIndex() (*CreateVectorIndexStmt, error) {
	stmt := &CreateVectorIndexStmt{}
	p.advance() // consume VECTOR

	if _, err := p.expect(TokenIndex); err != nil {
		return nil, err
	}

	stmt.IfNotExists = p.parseIfNotExists()

	index, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Index = index.Literal

	if _, err := p.expect(TokenOn); err != nil {
		return nil, err
	}

	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// Vector index only supports a single column
	column, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Column = column.Literal

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	return stmt, nil
}

// parseCreatePolicy parses CREATE POLICY for row-level security
// CREATE POLICY name ON table [FOR {ALL | SELECT | INSERT | UPDATE | DELETE}]
//
//	[TO role [, ...]] [USING (expression)] [WITH CHECK (expression)]
func (p *Parser) parseCreatePolicy() (*CreatePolicyStmt, error) {
	stmt := &CreatePolicyStmt{
		Permissive: true,  // default
		Event:      "ALL", // default
	}
	p.advance() // consume POLICY

	// Policy name
	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

	// ON table
	if _, err := p.expect(TokenOn); err != nil {
		return nil, err
	}
	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal

	// Optional AS PERMISSIVE / AS RESTRICTIVE clause
	if p.current().Type == TokenAs {
		p.advance() // consume AS
		switch toUpperFast(p.current().Literal) {
		case "PERMISSIVE":
			stmt.Permissive = true
			p.advance()
		case "RESTRICTIVE":
			stmt.Permissive = false
			p.advance()
		default:
			return nil, fmt.Errorf("expected PERMISSIVE or RESTRICTIVE after AS, got %s", p.current().Literal)
		}
	}

	// Optional FOR clause
	if p.match(TokenFor) {
		eventTok := p.current()
		switch eventTok.Type {
		case TokenAll:
			stmt.Event = "ALL"
			p.advance()
		case TokenSelect:
			stmt.Event = "SELECT"
			p.advance()
		case TokenInsert:
			stmt.Event = "INSERT"
			p.advance()
		case TokenUpdate:
			stmt.Event = "UPDATE"
			p.advance()
		case TokenDelete:
			stmt.Event = "DELETE"
			p.advance()
		default:
			return nil, fmt.Errorf("expected ALL, SELECT, INSERT, UPDATE, or DELETE after FOR, got %s", eventTok.Literal)
		}
	}

	// Optional TO clause for roles
	if p.current().Type == TokenTo {
		p.advance() // consume TO
		roles, err := p.parseIdentifierList()
		if err != nil {
			return nil, err
		}
		stmt.ForRoles = roles
	}

	// Optional USING clause
	if p.current().Type == TokenUsing {
		p.advance() // consume USING
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}
		usingExpr, err := p.parseExpression()
		if err != nil {
			return nil, fmt.Errorf("error in USING expression: %w", err)
		}
		stmt.Using = usingExpr
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	}

	// Optional WITH CHECK clause
	if p.current().Type == TokenWith {
		p.advance() // consume WITH
		if _, err := p.expect(TokenCheck); err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenLParen); err != nil {
			return nil, err
		}
		checkExpr, err := p.parseExpression()
		if err != nil {
			return nil, fmt.Errorf("error in WITH CHECK expression: %w", err)
		}
		stmt.WithCheck = checkExpr
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	}

	return stmt, nil
}

// parseRenameTable parses MySQL's RENAME TABLE a TO b [, c TO d ...] as
// ALTER TABLE a RENAME TO b with the further renames in More.
func (p *Parser) parseRenameTable() (*AlterTableStmt, error) {
	p.advance() // consume RENAME
	if p.current().Type != TokenTable && p.current().Type != TokenTables {
		return nil, fmt.Errorf("expected TABLE after RENAME, got %s", p.current().Literal)
	}
	p.advance()
	var first *AlterTableStmt
	for {
		from, err := p.alterName("table name")
		if err != nil {
			return nil, err
		}
		if !strings.EqualFold(p.current().Literal, "TO") {
			return nil, fmt.Errorf("expected TO in RENAME TABLE, got %s", p.current().Literal)
		}
		p.advance()
		to, err := p.alterName("new table name")
		if err != nil {
			return nil, err
		}
		stmt := &AlterTableStmt{Table: from, Action: "RENAME_TABLE", NewName: to, RenameStatement: true}
		if first == nil {
			first = stmt
		} else {
			first.More = append(first.More, stmt)
		}
		if !p.match(TokenComma) {
			return first, nil
		}
	}
}

// parseCreateFunction parses MySQL's CREATE FUNCTION name (param type, ...)
// RETURNS type [characteristic ...] {RETURN expr | BEGIN RETURN expr; END}.
// A body is one RETURN expression; parameters are read as columns of it.
func (p *Parser) parseCreateFunction() (*CreateProcedureStmt, error) {
	stmt := &CreateProcedureStmt{IsFunction: true}
	p.advance() // consume FUNCTION
	stmt.IfNotExists = p.parseIfNotExists()
	name := p.current()
	if name.Literal == "" || name.Type == TokenEOF || name.Type == TokenLParen {
		return nil, fmt.Errorf("expected a function name")
	}
	if !name.Quoted && p.peek().Type == TokenLParen && (mysqlKeywords[strings.ToUpper(name.Literal)] || mysqlFunctionTokens[strings.ToUpper(name.Literal)]) {
		// A reserved word, or a name MySQL's lexer reads as a function
		// token before '(' (SUM, NOW, TRIM, ...), is no function name.
		return nil, syntaxErrorAt(fmt.Errorf("%s is no function name", name.Literal), p.input, name)
	}
	p.advance()
	if p.current().Type == TokenDot { // db.name
		p.advance()
		name = p.current()
		if name.Literal == "" || name.Type == TokenEOF || name.Type == TokenLParen {
			return nil, fmt.Errorf("expected a function name")
		}
		p.advance()
	}
	stmt.Name = name.Literal
	open, err := p.expect(TokenLParen)
	if err != nil {
		return nil, err
	}
	for p.current().Type != TokenRParen {
		paramName := p.current()
		if paramName.Literal == "" || paramName.Type == TokenEOF {
			return nil, fmt.Errorf("expected a parameter name")
		}
		if paramName.Type == TokenIn || paramName.Type == TokenOut || paramName.Type == TokenInout {
			// A function's parameters take no mode (MySQL's grammar).
			return nil, syntaxErrorAt(fmt.Errorf("a function parameter takes no %s", paramName.Literal), p.input, paramName)
		}
		p.advance()
		param := &ParamDef{Mode: TokenIn, Name: paramName.Literal, Type: p.current().Type}
		typeStart := p.pos
		p.skipTypeText()
		param.TypeText = p.typeTextFrom(typeStart)
		stmt.Params = append(stmt.Params, param)
		if !p.match(TokenComma) {
			break
		}
	}
	closing, err := p.expect(TokenRParen)
	if err != nil {
		return nil, err
	}
	stmt.ParamText = p.inputBetween(open, closing)
	if err := duplicateRoutineParam(stmt.Params); err != nil {
		return nil, err
	}
	if !routineWord(p.current(), "RETURNS") {
		return nil, fmt.Errorf("expected RETURNS after the parameters of function %s", stmt.Name)
	}
	p.advance()
	start := p.pos
	p.skipTypeText()
	stmt.ReturnType = p.typeTextFrom(start)
	p.skipRoutineCharacteristics()
	bodyStart := p.current()
	defer func() { stmt.BodyText = p.inputFrom(bodyStart) }()
	// The body: RETURN expr, or a compound statement (BEGIN ... END with
	// DECLARE, SET, IF, loops, SELECT ... INTO and RETURN). A body that is
	// one RETURN keeps it as Return, evaluated directly.
	var body []Statement
	if p.current().Type == TokenBegin || p.isRoutineLabel() {
		body, err = p.parseProcedureBody()
	} else {
		var one Statement
		one, err = p.parseTriggerStatement()
		body = []Statement{one}
	}
	if err != nil {
		return nil, fmt.Errorf("function %s: %w", stmt.Name, err)
	}
	if len(body) == 1 {
		if ret, ok := body[0].(*ReturnStmt); ok {
			stmt.Return = ret.Value
			return stmt, nil
		}
	}
	stmt.Body = body
	return stmt, nil
}

// typeTextFrom joins the tokens of a type read from start as written.
func (p *Parser) typeTextFrom(start int) string {
	parts := make([]string, 0, p.pos-start)
	for _, tok := range p.tokens[start:p.pos] {
		parts = append(parts, typeTokenText(tok))
	}
	text := strings.ReplaceAll(strings.ReplaceAll(strings.Join(parts, " "), "( ", "("), " )", ")")
	return strings.ReplaceAll(strings.ReplaceAll(text, " , ", ","), " (", "(")
}

// typeTokenText is a type token as written: ENUM/SET members and
// CHARSET names keep their quotes (ENUM('a','b'), not ENUM(a,b)).
func typeTokenText(tok Token) string {
	if tok.Type == TokenString {
		return "'" + strings.ReplaceAll(tok.Literal, "'", "''") + "'"
	}
	return tok.Literal
}

// skipTypeText consumes a column type: its name, a parenthesized size and
// following words such as UNSIGNED or CHARSET x, stopping at a comma or
// parenthesis that closes the list, or at what follows a function's
// RETURNS type (RETURN, BEGIN, a characteristic).
func (p *Parser) skipTypeText() {
	first := true
	for {
		tok := p.current()
		if tok.Type == TokenEOF || tok.Type == TokenComma || tok.Type == TokenRParen || tok.Type == TokenSemicolon || tok.Type == TokenBegin {
			return
		}
		if !first {
			for _, w := range []string{"RETURN", "DETERMINISTIC", "NOT", "COMMENT", "LANGUAGE", "CONTAINS", "NO", "READS", "MODIFIES", "SQL"} {
				if routineWord(tok, w) {
					return
				}
			}
		}
		first = false
		p.advance()
		if tok.Type != TokenLParen && p.current().Type == TokenLParen {
			depth := 0
			for {
				t := p.current()
				if t.Type == TokenEOF {
					return
				}
				p.advance()
				if t.Type == TokenLParen {
					depth++
				} else if t.Type == TokenRParen {
					depth--
					if depth == 0 {
						break
					}
				}
			}
		}
	}
}

// nationalCharType rewrites a national character type at the parser's
// position into its plain CHAR or VARCHAR token and reports whether there
// was one.
func (p *Parser) nationalCharType() bool {
	word := strings.ToUpper(p.current().Literal)
	if p.current().Type == TokenString || (word != "NATIONAL" && word != "NCHAR" && word != "NVARCHAR") {
		return false
	}
	drop := func() { // the token after the current one
		p.tokens = append(p.tokens[:p.pos+1], p.tokens[p.pos+2:]...)
	}
	typ := "VARCHAR"
	switch word {
	case "NATIONAL":
		next := strings.ToUpper(p.peek().Literal)
		if next != "CHAR" && next != "CHARACTER" && next != "VARCHAR" {
			return false
		}
		drop()
		typ = next
		if typ == "CHARACTER" {
			typ = "CHAR"
		}
		if typ == "CHAR" && isKeywordIdentifier(p.peek(), "VARYING") {
			drop()
			typ = "VARCHAR"
		}
	case "NCHAR":
		typ = "CHAR"
		if next := strings.ToUpper(p.peek().Literal); next == "VARCHAR" || next == "VARYING" {
			drop()
			typ = "VARCHAR"
		}
	}
	tok := p.tokens[p.pos]
	tok.Type, tok.Literal = TokenText, typ
	p.tokens[p.pos] = tok
	return true
}

// parseAlterAdd parses an ALTER TABLE ... ADD action after ADD.
func (p *Parser) parseAlterAdd(stmt *AlterTableStmt) error {
	switch {
	case isKeywordIdentifier(p.current(), "CONSTRAINT"):
		if err := p.parseAlterTableAddConstraint(stmt); err != nil {
			return err
		}
	case p.current().Type == TokenForeign || p.current().Type == TokenCheck:
		stmt.Action = "ADD_CONSTRAINT"
		if err := p.parseAlterConstraintBody(stmt); err != nil {
			return err
		}
	case p.current().Type == TokenUnique:
		p.advance()
		p.parseIndexKeyword()
		stmt.Action = "ADD_INDEX"
		stmt.ConstraintType = "UNIQUE"
		return p.parseAlterIndexDef(stmt)
	case p.current().Type == TokenIndex || p.current().Type == TokenKey:
		p.advance()
		stmt.Action = "ADD_INDEX"
		stmt.ConstraintType = "INDEX"
		return p.parseAlterIndexDef(stmt)
	case isKeywordIdentifier(p.current(), "FULLTEXT") || p.current().Type == TokenFulltext:
		p.advance()
		p.parseIndexKeyword()
		stmt.Action = "ADD_FULLTEXT"
		return p.parseAlterIndexDef(stmt)
	case isKeywordIdentifier(p.current(), "SPATIAL"):
		// An ordinary index shown as SPATIAL, like SPATIAL keys in
		// CREATE TABLE.
		p.advance()
		p.parseIndexKeyword()
		stmt.Action = "ADD_INDEX"
		stmt.ConstraintType = "INDEX"
		stmt.Spatial = true
		return p.parseAlterIndexDef(stmt)
	case p.current().Type == TokenPrimary:
		p.advance()
		if _, err := p.expect(TokenKey); err != nil {
			return err
		}
		stmt.Action = "ADD_PRIMARY_KEY"
		return p.parseAlterIndexDef(stmt)
	case p.current().Type == TokenPartition && p.peek().Type == TokenPartitions:
		// ADD PARTITION PARTITIONS n (HASH/KEY tables)
		p.advance()
		p.advance()
		n, err := p.partitionCountLiteral()
		if err != nil {
			return err
		}
		stmt.Action = "ADD_PARTITION_COUNT"
		stmt.PartitionCount = n
		return nil
	case p.current().Type == TokenPartition:
		// ADD PARTITION (PARTITION p VALUES LESS THAN (...), ...)
		p.advance()
		stmt.Action = "ADD_PARTITION"
		stmt.NewPartitions = &PartitionDef{}
		return p.parsePartitionDefs(stmt.NewPartitions)
	default:
		p.match(TokenColumn) // COLUMN keyword is optional
		stmt.Action = "ADD"
		if p.match(TokenLParen) {
			// ADD [COLUMN] (c1 def, INDEX i (c1), ...): one action per
			// element, columns, keys and constraints alike, as MySQL's
			// table_element_list (the keys were a syntax error).
			var actions []*AlterTableStmt
			for {
				var action *AlterTableStmt
				if p.alterAddElementAhead() {
					action = &AlterTableStmt{Table: stmt.Table}
					if err := p.parseAlterAdd(action); err != nil {
						return err
					}
				} else {
					col, err := p.parseColumnDef()
					if err != nil {
						return err
					}
					action = &AlterTableStmt{Table: stmt.Table, Action: "ADD", Column: *col, More: columnCheckActions(stmt.Table, col)}
				}
				// Flat: the element's own further actions follow it.
				more := action.More
				action.More = nil
				actions = append(append(actions, action), more...)
				if !p.match(TokenComma) {
					break
				}
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return err
			}
			*stmt = *actions[0]
			stmt.More = actions[1:]
			return nil
		}
		col, err := p.parseColumnDef()
		if err != nil {
			return err
		}
		stmt.Column = *col
		stmt.More = append(stmt.More, columnCheckActions(stmt.Table, col)...)
		return p.parseColumnPosition(stmt)
	}
	return nil
}

// alterAddElementAhead reports whether the next element of an ADD (...)
// list is a key or constraint rather than a column.
func (p *Parser) alterAddElementAhead() bool {
	t := p.current()
	switch t.Type {
	case TokenForeign, TokenCheck, TokenUnique, TokenIndex, TokenKey, TokenPrimary, TokenFulltext:
		return true
	}
	return isKeywordIdentifier(t, "CONSTRAINT") || isKeywordIdentifier(t, "FULLTEXT") || isKeywordIdentifier(t, "SPATIAL")
}

// columnCheckActions are the ADD CHECK actions an ALTER TABLE column
// definition implies besides the column's own enforced CHECK: a NOT
// ENFORCED first check and every later one, which MySQL adds as table
// checks (they were dropped).
func columnCheckActions(table string, col *ColumnDef) []*AlterTableStmt {
	var actions []*AlterTableStmt
	add := func(c CheckConstraintDef) {
		actions = append(actions, &AlterTableStmt{Table: table, Action: "ADD_CONSTRAINT", ConstraintType: "CHECK",
			ConstraintName: c.Name, ConstraintCheck: c.Expr, ConstraintNotEnforced: c.NotEnforced})
	}
	if col.UnenforcedCheck != nil {
		add(*col.UnenforcedCheck)
	}
	for _, c := range col.ExtraChecks {
		add(c)
	}
	return actions
}

// errRandomPartitionExpr is the 1064 MySQL's grammar gives a partitioning
// expression calling a random or time function.
var errRandomPartitionExpr = errors.New("Constant, random or timezone-dependent expressions in (sub)partitioning function are not allowed") //nolint:staticcheck // MySQL's message (1064)

// randomPartitionFunctions are the functions MySQL's grammar refuses in a
// partitioning expression.
var randomPartitionFunctions = map[string]bool{
	"RAND": true, "UUID": true, "UUID_SHORT": true, "NOW": true, "CURRENT_TIMESTAMP": true,
	"LOCALTIME": true, "LOCALTIMESTAMP": true, "SYSDATE": true, "CURDATE": true, "CURRENT_DATE": true,
	"CURTIME": true, "CURRENT_TIME": true, "UTC_DATE": true, "UTC_TIME": true, "UTC_TIMESTAMP": true,
	"CONNECTION_ID": true, "LAST_INSERT_ID": true, "FOUND_ROWS": true, "ROW_COUNT": true,
	"SLEEP": true, "BENCHMARK": true, "GET_LOCK": true, "RELEASE_LOCK": true, "USER": true,
	"CURRENT_USER": true, "SESSION_USER": true, "SYSTEM_USER": true, "DATABASE": true, "SCHEMA": true,
}

// partitionReadsRandom reports a call of randomPartitionFunctions (or
// UNIX_TIMESTAMP without arguments) in a partitioning expression.
func partitionReadsRandom(e Expression) bool {
	switch x := e.(type) {
	case *FunctionCall:
		name := strings.ToUpper(x.Name)
		if randomPartitionFunctions[name] || (name == "UNIX_TIMESTAMP" && len(x.Args) == 0) {
			return true
		}
		for _, a := range x.Args {
			if partitionReadsRandom(a) {
				return true
			}
		}
	case *BinaryExpr:
		return partitionReadsRandom(x.Left) || partitionReadsRandom(x.Right)
	case *UnaryExpr:
		return partitionReadsRandom(x.Expr)
	case *StringLiteral:
		return x.Session != ""
	case *NumberLiteral:
		return x.Session != ""
	}
	return false
}
