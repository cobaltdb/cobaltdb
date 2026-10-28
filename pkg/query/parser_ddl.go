package query

import (
	"fmt"
	"strconv"
	"strings"
)

// parseCreate parses a CREATE statement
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

	// CREATE TABLE name AS SELECT ... (CTAS). The AS keyword is optional.
	if p.current().Type == TokenAs || p.current().Type == TokenSelect || p.current().Type == TokenWith {
		p.match(TokenAs)
		sel, err := p.parseSelect()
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
	for {
		constraintName := ""
		if isKeywordIdentifier(p.current(), "CONSTRAINT") {
			p.advance()
			nameTok, err := p.expect(TokenIdentifier)
			if err != nil {
				return nil, err
			}
			constraintName = nameTok.Literal
		}

		// Check for FOREIGN KEY constraint
		if p.current().Type == TokenForeign {
			p.advance() // consume FOREIGN
			fk, err := p.parseForeignKeyDef()
			if err != nil {
				return nil, err
			}
			fk.Name = constraintName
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
			if _, err := p.expect(TokenLParen); err != nil {
				return nil, err
			}
			cols, err := p.parseIndexColumnList()
			if err != nil {
				return nil, err
			}
			stmt.PrimaryKey = append(stmt.PrimaryKey, cols...)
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
		// FULLTEXT|SPATIAL [KEY|INDEX] [name] (cols). FULLTEXT/SPATIAL are
		// accepted and ignored (MATCH ... AGAINST does not use an index).
		if p.isTableIndexDefinition() {
			ignored := p.current().Type == TokenFulltext || isKeywordIdentifier(p.current(), "SPATIAL")
			p.advance()
			if ignored && (p.current().Type == TokenKey || p.current().Type == TokenIndex) {
				p.advance()
			}
			name, cols, err := p.parseTableIndexBody()
			if err != nil {
				return nil, err
			}
			if !ignored {
				stmt.Indexes = append(stmt.Indexes, TableIndexDef{Name: name, Columns: cols})
			}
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
			if constraintName != "" {
				stmt.NamedUniqueConstraints = append(stmt.NamedUniqueConstraints, UniqueConstraintDef{Name: constraintName, Columns: cols})
			} else {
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
			stmt.CheckConstraints = append(stmt.CheckConstraints, CheckConstraintDef{Name: constraintName, Expr: checkExpr})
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
		if col.ForeignKey != nil {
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

	return stmt, nil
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

// parsePartitionBy parses PARTITION BY clause
func (p *Parser) parsePartitionBy() (*PartitionDef, error) {
	def := &PartitionDef{}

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
	default:
		return nil, fmt.Errorf("expected RANGE, LIST, HASH, or KEY after PARTITION BY")
	}

	// Parse column or expression in parentheses
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}

	// For simplicity, expect a single column name
	if p.current().Type == TokenIdentifier {
		def.Column = p.current().Literal
		p.advance()
	} else {
		// Could be an expression
		expr, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		def.Expression = expr
	}

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	if err := p.parsePartitionDefs(def); err != nil {
		return nil, err
	}
	return def, nil
}

func (p *Parser) parsePartitionDefs(def *PartitionDef) error {
	if p.current().Type == TokenPartitions {
		p.advance()
		count, err := p.expect(TokenNumber)
		if err != nil {
			return err
		}
		num, err := strconv.Atoi(count.Literal)
		if err != nil || num <= 0 {
			return fmt.Errorf("invalid partition count: %s", count.Literal)
		}
		def.NumPartitions = num
		return nil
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
			if p.current().Type == TokenLess {
				p.advance()
				if _, err := p.expect(TokenThan); err != nil {
					return fmt.Errorf("expected THAN after LESS: %w", err)
				}
			}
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

// parseColumnDef parses a column definition
func (p *Parser) parseColumnDef() (*ColumnDef, error) {
	// Allow keywords as column names (e.g., "key", "value", "text", "name")
	name := p.current()
	if name.Type == TokenIdentifier || (name.Literal != "" && name.Type != TokenEOF && name.Type != TokenLParen && name.Type != TokenRParen && name.Type != TokenComma) {
		p.advance()
	} else {
		return nil, fmt.Errorf("expected column name, got %s", name.Literal)
	}

	col := &ColumnDef{Name: name.Literal}

	// Data type
	var enumValues []Expression
	switch {
	case p.current().Type == TokenInteger, p.current().Type == TokenText, p.current().Type == TokenReal,
		p.current().Type == TokenBlob, p.current().Type == TokenBoolean, p.current().Type == TokenJSON,
		p.current().Type == TokenDate, p.current().Type == TokenTimestamp, p.current().Type == TokenDatetime,
		p.current().Type == TokenVector:
		col.Type = p.current().Type
		p.advance()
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
				enumValues = append(enumValues, &StringLiteral{Value: tok.Literal})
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
	unsigned := false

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

	// Column constraints
	pendingConstraintName := ""
	defer func() {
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
		case isKeywordIdentifier(p.current(), "SIGNED"), isKeywordIdentifier(p.current(), "ZEROFILL"):
			p.advance()
			continue
		case p.current().Type == TokenNull:
			// Explicit NULL: the default.
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "COMMENT"):
			p.advance()
			if _, err := p.expect(TokenString); err != nil {
				return nil, err
			}
			continue
		case isKeywordIdentifier(p.current(), "CHARSET"):
			p.advance()
			p.advance()
			continue
		case isKeywordIdentifier(p.current(), "CHARACTER") && (p.peek().Type == TokenSet || isKeywordIdentifier(p.peek(), "SET")):
			p.advance()
			p.advance()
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
		case TokenNot:
			p.advance()
			if _, err := p.expect(TokenNull); err != nil {
				return nil, err
			}
			col.NotNull = true
			pendingConstraintName = ""
		case TokenUnique:
			p.advance()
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
			val, err := p.parseExpression()
			if err != nil {
				return nil, err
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
			col.Check = checkExpr
			col.CheckName = pendingConstraintName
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

	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}

	return stmt, nil
}

func (p *Parser) parseIndexColumnList() ([]string, error) {
	var columns []string
	for {
		tok := p.current()
		if tok.Type != TokenIdentifier && !(tok.Literal != "" && tok.Type != TokenEOF && tok.Type != TokenRParen && tok.Type != TokenComma) {
			return nil, fmt.Errorf("expected IDENTIFIER, got %s", tok.Literal)
		}
		columns = append(columns, tok.Literal)
		p.advance()

		if err := p.consumeIndexColumnModifiers(); err != nil {
			return nil, err
		}

		if !p.match(TokenComma) {
			break
		}
	}
	return columns, nil
}

func (p *Parser) consumeIndexColumnModifiers() error {
	for {
		switch {
		case p.current().Type == TokenLParen && p.peek().Type == TokenNumber:
			// MySQL key prefix length: `email`(191). The whole value is
			// indexed.
			p.advance()
			p.advance()
			if _, err := p.expect(TokenRParen); err != nil {
				return err
			}
		case p.current().Type == TokenAsc || p.current().Type == TokenDesc:
			p.advance()
		case p.current().Type == TokenIdentifier && strings.EqualFold(p.current().Literal, "COLLATE"):
			p.advance()
			if p.current().Type == TokenRParen || p.current().Type == TokenComma || p.current().Type == TokenEOF {
				return fmt.Errorf("expected collation name after COLLATE")
			}
			p.advance()
		default:
			return nil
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
	if next.Type != TokenIdentifier || isKeywordIdentifier(next, "ENUM") {
		return false
	}
	after := p.tokenAt(p.pos + 2)
	return after.Type == TokenLParen || after.Type == TokenUsing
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
	name := ""
	if p.current().Type == TokenIdentifier {
		name = p.current().Literal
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
			p.advance()
		case isKeywordIdentifier(p.current(), "KEY_BLOCK_SIZE"):
			p.advance()
			p.match(TokenEq)
			p.advance()
		case isKeywordIdentifier(p.current(), "VISIBLE"), isKeywordIdentifier(p.current(), "INVISIBLE"):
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
		if name == "AUTO_INCREMENT" {
			n, err := strconv.ParseInt(p.current().Literal, 10, 64)
			if err != nil || n < 0 {
				return fmt.Errorf("invalid AUTO_INCREMENT table option: %s", p.current().Literal)
			}
			stmt.AutoIncrementStart = n
		}
		p.advance()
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
func (p *Parser) parseCreateView() (*CreateViewStmt, error) {
	stmt := &CreateViewStmt{}
	p.advance() // consume VIEW

	stmt.IfNotExists = p.parseIfNotExists()

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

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
	stmt.Query, err = p.parseSelect()
	if err != nil {
		return nil, fmt.Errorf("failed to parse view query: %w", err)
	}
	// Views store a single SelectStmt; set operations cannot be represented.
	// Previously the UNION/INTERSECT/EXCEPT tail was silently dropped and the
	// view contained only the first SELECT branch — wrong data with no error.
	if p.current().Type == TokenUnion || p.current().Type == TokenIntersect || p.current().Type == TokenExcept {
		return nil, fmt.Errorf("%s is not supported in CREATE VIEW", p.current().Literal)
	}
	if len(stmt.Columns) > 0 && len(stmt.Columns) != len(stmt.Query.Columns) {
		return nil, fmt.Errorf("view column list has %d columns but query returns %d columns", len(stmt.Columns), len(stmt.Query.Columns))
	}
	applyViewColumnAliases(stmt.Query, stmt.Columns)

	return stmt, nil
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

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Name = name.Literal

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

		for p.current().Type != TokenEnd && p.current().Type != TokenEOF {
			// Skip semicolons between statements
			if p.current().Type == TokenSemicolon {
				p.advance()
				continue
			}
			bodyStmt, err := p.parseStatement()
			if err != nil {
				return nil, fmt.Errorf("trigger body: %w", err)
			}
			stmt.Body = append(stmt.Body, bodyStmt)
			// Skip optional semicolon after statement
			if p.current().Type == TokenSemicolon {
				p.advance()
			}
		}

		if p.current().Type == TokenEnd {
			p.advance() // consume END
		}
	} else if p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		// Single-statement trigger body without BEGIN ... END (valid SQL).
		// Without this, the body is left empty and the trigger silently never
		// fires (executeTriggers skips a zero-length body).
		bodyStmt, err := p.parseStatement()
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
	stmt.Name = name.Literal

	// (parameters)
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

			// Type
			param.Type = p.current().Type
			p.advance()

			stmt.Params = append(stmt.Params, param)

			if !p.match(TokenComma) && p.current().Type != TokenRParen {
				break
			}
		}
	}

	// Parse procedure body: BEGIN ... END
	if p.current().Type == TokenBegin {
		body, err := p.parseProcedureBody()
		if err != nil {
			return nil, err
		}
		stmt.Body = body
	}

	return stmt, nil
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
func (p *Parser) parseDrop() (Statement, error) {
	p.advance() // consume DROP

	switch p.current().Type {
	case TokenTable:
		return p.parseDropTable()
	case TokenIndex:
		return p.parseDropIndex()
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
		return nil, fmt.Errorf("unexpected token after DROP: %s", p.current().Literal)
	}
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

	return stmt, nil
}

// parseAlterTable parses ALTER TABLE ... ADD/DROP/RENAME ...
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

	stmt := &AlterTableStmt{Table: tableName.Literal}

	switch p.current().Type {
	case TokenAdd:
		// ADD COLUMN
		p.advance()
		if isKeywordIdentifier(p.current(), "CONSTRAINT") {
			if err := p.parseAlterTableAddConstraint(stmt); err != nil {
				return nil, err
			}
			break
		}
		p.match(TokenColumn) // COLUMN keyword is optional
		stmt.Action = "ADD"
		col, err := p.parseColumnDef()
		if err != nil {
			return nil, err
		}
		stmt.Column = *col

	case TokenDrop:
		// DROP COLUMN
		p.advance()
		if isKeywordIdentifier(p.current(), "CONSTRAINT") {
			p.advance()
			constraintName := p.current()
			if constraintName.Type == TokenIdentifier || (constraintName.Literal != "" && constraintName.Type != TokenEOF) {
				stmt.Action = "DROP_CONSTRAINT"
				stmt.ConstraintName = constraintName.Literal
				p.advance()
				break
			}
			return nil, fmt.Errorf("expected constraint name, got %s", constraintName.Literal)
		}
		p.match(TokenColumn) // COLUMN keyword is optional
		stmt.Action = "DROP"
		colName := p.current()
		if colName.Type == TokenIdentifier || (colName.Literal != "" && colName.Type != TokenEOF) {
			stmt.NewName = colName.Literal // Store column name to drop in NewName
			p.advance()
		} else {
			return nil, fmt.Errorf("expected column name, got %s", colName.Literal)
		}

	case TokenRename:
		// RENAME TO new_name  OR  RENAME COLUMN old TO new
		p.advance()
		if p.current().Type == TokenColumn {
			// RENAME COLUMN old_name TO new_name
			p.advance()
			oldName := p.current()
			if oldName.Type == TokenIdentifier || (oldName.Literal != "" && oldName.Type != TokenEOF) {
				stmt.OldName = oldName.Literal
				p.advance()
			} else {
				return nil, fmt.Errorf("expected old column name, got %s", oldName.Literal)
			}
			if !strings.EqualFold(p.current().Literal, "TO") {
				return nil, fmt.Errorf("expected TO, got %s", p.current().Literal)
			}
			p.advance()
			newName := p.current()
			if newName.Type == TokenIdentifier || (newName.Literal != "" && newName.Type != TokenEOF) {
				stmt.NewName = newName.Literal
				p.advance()
			} else {
				return nil, fmt.Errorf("expected new column name, got %s", newName.Literal)
			}
			stmt.Action = "RENAME_COLUMN"
		} else if strings.EqualFold(p.current().Literal, "TO") {
			// RENAME TO new_table_name
			p.advance()
			newTableName := p.current()
			if newTableName.Type == TokenIdentifier || (newTableName.Literal != "" && newTableName.Type != TokenEOF) {
				stmt.NewName = newTableName.Literal
				p.advance()
			} else {
				return nil, fmt.Errorf("expected new table name, got %s", newTableName.Literal)
			}
			stmt.Action = "RENAME_TABLE"
		} else {
			return nil, fmt.Errorf("expected TO or COLUMN after RENAME, got %s", p.current().Literal)
		}

	case TokenIdentifier:
		if (strings.EqualFold(p.current().Literal, "ENABLE") || strings.EqualFold(p.current().Literal, "DISABLE")) &&
			isKeywordIdentifier(p.peek(), "KEYS") {
			// MySQL's ALTER TABLE ... DISABLE|ENABLE KEYS (mysqldump wraps
			// every INSERT block in them) only defers non-unique index
			// maintenance; indexes here are always maintained.
			p.advance()
			p.advance()
			stmt.Action = "KEYS_HINT"
			return stmt, nil
		}
		if !strings.EqualFold(p.current().Literal, "ENABLE") {
			return nil, fmt.Errorf("expected ADD, DROP, RENAME, or ENABLE, got %s", p.current().Literal)
		}
		p.advance()
		if !strings.EqualFold(p.current().Literal, "ROW") {
			return nil, fmt.Errorf("expected ROW after ENABLE, got %s", p.current().Literal)
		}
		p.advance()
		if !strings.EqualFold(p.current().Literal, "LEVEL") {
			return nil, fmt.Errorf("expected LEVEL after ENABLE ROW, got %s", p.current().Literal)
		}
		p.advance()
		if !strings.EqualFold(p.current().Literal, "SECURITY") {
			return nil, fmt.Errorf("expected SECURITY after ENABLE ROW LEVEL, got %s", p.current().Literal)
		}
		p.advance()
		stmt.Action = "ENABLE_RLS"

	default:
		return nil, fmt.Errorf("expected ADD, DROP, RENAME, or ENABLE, got %s", p.current().Literal)
	}

	return stmt, nil
}

func (p *Parser) parseAlterTableAddConstraint(stmt *AlterTableStmt) error {
	p.advance() // consume CONSTRAINT
	constraintName := p.current()
	if constraintName.Type != TokenIdentifier && (constraintName.Literal == "" || constraintName.Type == TokenEOF) {
		return fmt.Errorf("expected constraint name, got %s", constraintName.Literal)
	}
	stmt.Action = "ADD_CONSTRAINT"
	stmt.ConstraintName = constraintName.Literal
	p.advance()

	switch p.current().Type {
	case TokenUnique:
		p.advance()
		cols, err := p.parseParenthesizedIdentifierList()
		if err != nil {
			return err
		}
		stmt.ConstraintType = "UNIQUE"
		stmt.ConstraintColumns = cols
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
		stmt.ConstraintType = "CHECK"
		stmt.ConstraintCheck = checkExpr
		return nil
	default:
		return fmt.Errorf("unsupported ALTER TABLE ADD CONSTRAINT type: %s", p.current().Literal)
	}
}

func (p *Parser) parseParenthesizedIdentifierList() ([]string, error) {
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, err
	}
	var cols []string
	for {
		col, err := p.expect(TokenIdentifier)
		if err != nil {
			return nil, err
		}
		cols = append(cols, col.Literal)
		if !p.match(TokenComma) {
			break
		}
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, err
	}
	return cols, nil
}

// parseCall parses CALL procedure statement
func (p *Parser) parseCall() (*CallProcedureStmt, error) {
	p.advance() // consume CALL

	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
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

	expr, err := p.parseExpression()
	if err != nil {
		return CallArg{}, err
	}
	return CallArg{Expr: expr}, nil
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
