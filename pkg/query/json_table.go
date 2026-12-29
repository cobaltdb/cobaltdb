package query

import (
	"fmt"
	"strings"
)

// JSONTable is MySQL's JSON_TABLE(expr, path COLUMNS (...)) in FROM: a
// table with one row per match of Path in the document Expr evaluates to.
// Expr may reference a table earlier in FROM (lateral); the catalog
// materializes it (expandJSONTables).
type JSONTable struct {
	Expr    Expression // nil for NESTED PATH
	Path    string
	Columns []*JSONTableColumn
}

// JSONTableColumn is one entry of a COLUMNS clause.
type JSONTableColumn struct {
	Name       string
	Type       string // declared type text (INT, VARCHAR(10), JSON, ...)
	Ordinality bool   // name FOR ORDINALITY
	Exists     bool   // name type EXISTS PATH 'path'
	Path       string
	OnEmpty    JSONTableOnClause
	OnError    JSONTableOnClause
	Nested     *JSONTable // NESTED [PATH] 'path' COLUMNS (...)
}

// JSONTableOnClause is ON EMPTY / ON ERROR: NULL (the default), ERROR, or
// DEFAULT 'json value'.
type JSONTableOnClause struct {
	Kind    string // "", "NULL", "ERROR" or "DEFAULT"
	Default string
}

// Names lists the table's column names in order, nested ones included.
func (jt *JSONTable) Names() []string {
	var out []string
	for _, c := range jt.Columns {
		if c.Nested != nil {
			out = append(out, c.Nested.Names()...)
			continue
		}
		out = append(out, c.Name)
	}
	return out
}

func (p *Parser) isWord(word string) bool {
	return strings.EqualFold(p.current().Literal, word) && p.current().Type != TokenString
}

// parseJSONTable parses JSON_TABLE( after the name; the current token is (.
func (p *Parser) parseJSONTable() (*JSONTable, error) {
	p.advance() // (
	expr, err := p.parseExpression()
	if err != nil {
		return nil, fmt.Errorf("JSON_TABLE: %w", err)
	}
	if _, err := p.expect(TokenComma); err != nil {
		return nil, fmt.Errorf("JSON_TABLE: expected ',' after the document")
	}
	jt, err := p.parseJSONTableBody()
	if err != nil {
		return nil, err
	}
	jt.Expr = expr
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, fmt.Errorf("JSON_TABLE: expected ')'")
	}
	if name := duplicateJSONTableColumn(jt, map[string]string{}); name != "" {
		return nil, fmt.Errorf("Duplicate column name '%s'", name) //nolint:staticcheck // MySQL's message (1060)
	}
	return jt, nil
}

// duplicateJSONTableColumn is the first column name a JSON_TABLE repeats,
// nested columns included and case ignored, as MySQL refuses it (1060).
func duplicateJSONTableColumn(jt *JSONTable, seen map[string]string) string {
	for _, col := range jt.Columns {
		if col == nil {
			continue
		}
		if col.Nested != nil {
			if name := duplicateJSONTableColumn(col.Nested, seen); name != "" {
				return name
			}
			continue
		}
		key := strings.ToLower(col.Name)
		if first, ok := seen[key]; ok {
			return first // MySQL names the first spelling
		}
		seen[key] = col.Name
	}
	return ""
}

// parseJSONTableBody parses 'path' COLUMNS (...).
func (p *Parser) parseJSONTableBody() (*JSONTable, error) {
	path, err := p.expect(TokenString)
	if err != nil {
		return nil, fmt.Errorf("JSON_TABLE: expected a path string")
	}
	if !p.isWord("COLUMNS") {
		return nil, fmt.Errorf("JSON_TABLE: expected COLUMNS after the path")
	}
	p.advance()
	if _, err := p.expect(TokenLParen); err != nil {
		return nil, fmt.Errorf("JSON_TABLE: expected '(' after COLUMNS")
	}
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > maxParserDepth {
		return nil, fmt.Errorf("JSON_TABLE nesting exceeds maximum depth (%d)", maxParserDepth)
	}
	jt := &JSONTable{Path: path.Literal}
	for {
		col, err := p.parseJSONTableColumn()
		if err != nil {
			return nil, err
		}
		jt.Columns = append(jt.Columns, col)
		if p.current().Type == TokenComma {
			p.advance()
			continue
		}
		break
	}
	if _, err := p.expect(TokenRParen); err != nil {
		return nil, fmt.Errorf("JSON_TABLE: expected ',' or ')' in COLUMNS")
	}
	return jt, nil
}

func (p *Parser) parseJSONTableColumn() (*JSONTableColumn, error) {
	if p.isWord("NESTED") {
		p.advance()
		if p.isWord("PATH") {
			p.advance()
		}
		nested, err := p.parseJSONTableBody()
		if err != nil {
			return nil, err
		}
		return &JSONTableColumn{Nested: nested}, nil
	}
	nameTok := p.current()
	if nameTok.Literal == "" || nameTok.Type == TokenEOF || nameTok.Type == TokenString {
		return nil, fmt.Errorf("JSON_TABLE: expected a column name")
	}
	p.advance()
	col := &JSONTableColumn{Name: nameTok.Literal}
	if p.current().Type == TokenFor || p.isWord("FOR") {
		p.advance()
		if !p.isWord("ORDINALITY") {
			return nil, fmt.Errorf("JSON_TABLE: expected ORDINALITY after FOR")
		}
		p.advance()
		col.Ordinality = true
		return col, nil
	}
	// The type runs up to PATH or EXISTS PATH.
	var typ []string
	depth := 0
	for {
		tok := p.current()
		if tok.Type == TokenEOF {
			return nil, fmt.Errorf("JSON_TABLE: column %s has no PATH", col.Name)
		}
		if depth == 0 && (p.isWord("PATH") || tok.Type == TokenExists || p.isWord("EXISTS")) {
			break
		}
		switch tok.Type {
		case TokenLParen:
			depth++
		case TokenRParen:
			depth--
		}
		if depth < 0 {
			return nil, fmt.Errorf("JSON_TABLE: column %s has no PATH", col.Name)
		}
		if tok.Type == TokenComma && depth == 0 {
			return nil, fmt.Errorf("JSON_TABLE: column %s has no PATH", col.Name)
		}
		typ = append(typ, tok.Literal)
		p.advance()
	}
	if len(typ) == 0 {
		return nil, fmt.Errorf("JSON_TABLE: column %s has no type", col.Name)
	}
	col.Type = strings.Join(typ, " ")
	col.Type = strings.NewReplacer(" ( ", "(", " (", "(", "( ", "(", " )", ")", " , ", ",").Replace(col.Type)
	if p.current().Type == TokenExists || p.isWord("EXISTS") {
		p.advance()
		col.Exists = true
	}
	if !p.isWord("PATH") {
		return nil, fmt.Errorf("JSON_TABLE: expected PATH for column %s", col.Name)
	}
	p.advance()
	path, err := p.expect(TokenString)
	if err != nil {
		return nil, fmt.Errorf("JSON_TABLE: expected a path string for column %s", col.Name)
	}
	col.Path = path.Literal
	for !col.Exists {
		var clause JSONTableOnClause
		switch {
		case p.current().Type == TokenNull:
			clause.Kind = "NULL"
			p.advance()
		case p.isWord("ERROR"):
			clause.Kind = "ERROR"
			p.advance()
		case p.current().Type == TokenDefault || p.isWord("DEFAULT"):
			p.advance()
			v, err := p.expect(TokenString)
			if err != nil {
				return nil, fmt.Errorf("JSON_TABLE: DEFAULT needs a string for column %s", col.Name)
			}
			clause.Kind, clause.Default = "DEFAULT", v.Literal
		default:
			return col, nil
		}
		if p.current().Type != TokenOn {
			return nil, fmt.Errorf("JSON_TABLE: expected ON EMPTY or ON ERROR for column %s", col.Name)
		}
		p.advance()
		switch {
		case p.isWord("EMPTY"):
			col.OnEmpty = clause
		case p.isWord("ERROR"):
			col.OnError = clause
		default:
			return nil, fmt.Errorf("JSON_TABLE: expected EMPTY or ERROR after ON for column %s", col.Name)
		}
		p.advance()
	}
	return col, nil
}
