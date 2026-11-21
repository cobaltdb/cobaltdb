package query

import (
	"fmt"
	"strconv"
)

// LoadDataStmt is MySQL's LOAD DATA [LOCAL] INFILE 'file' [REPLACE |
// IGNORE] INTO TABLE t [CHARACTER SET cs] [FIELDS ...] [LINES ...]
// [IGNORE n LINES] [(col_or_@var, ...)] [SET col = expr, ...].
type LoadDataStmt struct {
	Local      bool
	File       string
	Table      string
	Partitions []string // PARTITION (p, ...): rows routed elsewhere fail (1748)
	Replace    bool
	Ignore     bool
	FileFormat
	IgnoreRows int
	Columns    []string // target columns or @variables; nil = every column
	Set        []*SetClause
}

// FileFormat is the FIELDS and LINES clauses of LOAD DATA and SELECT ...
// INTO OUTFILE.
type FileFormat struct {
	FieldsTerm string // default "\t"
	Enclosed   string // "" or one character
	OptEnclose bool   // OPTIONALLY ENCLOSED BY
	Escaped    string // default "\\"; "" turns escaping off
	LinesStart string
	LinesTerm  string // default "\n"
}

// DefaultFileFormat is MySQL's default FIELDS TERMINATED BY '\t' ESCAPED
// BY '\\' LINES TERMINATED BY '\n'.
func DefaultFileFormat() FileFormat {
	return FileFormat{FieldsTerm: "\t", Escaped: "\\", LinesTerm: "\n"}
}

func (s *LoadDataStmt) nodeType() string { return "LoadDataStmt" }
func (s *LoadDataStmt) statementNode()   {}

func (p *Parser) parseLoadData() (Statement, error) {
	p.advance() // LOAD
	p.advance() // DATA
	stmt := &LoadDataStmt{FileFormat: DefaultFileFormat()}
	for isKeywordIdentifier(p.current(), "LOW_PRIORITY") || isKeywordIdentifier(p.current(), "CONCURRENT") {
		p.advance()
	}
	if isKeywordIdentifier(p.current(), "LOCAL") {
		stmt.Local = true
		p.advance()
	}
	if !isKeywordIdentifier(p.current(), "INFILE") {
		return nil, fmt.Errorf("expected INFILE after LOAD DATA")
	}
	p.advance()
	file := p.current()
	if file.Type != TokenString {
		return nil, fmt.Errorf("expected a file name after INFILE")
	}
	stmt.File = file.Literal
	p.advance()
	switch {
	case p.current().Type == TokenReplace || isKeywordIdentifier(p.current(), "REPLACE"):
		stmt.Replace = true
		p.advance()
	case p.current().Type == TokenIgnore || isKeywordIdentifier(p.current(), "IGNORE"):
		stmt.Ignore = true
		p.advance()
	}
	if p.current().Type != TokenInto {
		return nil, fmt.Errorf("expected INTO TABLE in LOAD DATA")
	}
	p.advance()
	if p.current().Type != TokenTable {
		return nil, fmt.Errorf("expected INTO TABLE in LOAD DATA")
	}
	p.advance()
	table, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = table.Literal
	if stmt.Partitions, err = p.parsePartitionSelection(); err != nil {
		return nil, err
	}
	if isKeywordIdentifier(p.current(), "CHARACTER") {
		p.advance()
		p.advance() // SET
		p.advance() // charset name: data is read as UTF-8
	} else if isKeywordIdentifier(p.current(), "CHARSET") {
		p.advance()
		p.advance()
	}
	if err := p.parseFileFormat(&stmt.FileFormat); err != nil {
		return nil, err
	}
	if p.current().Type == TokenIgnore || isKeywordIdentifier(p.current(), "IGNORE") {
		p.advance()
		n, err := strconv.Atoi(p.current().Literal)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("expected a number after IGNORE")
		}
		stmt.IgnoreRows = n
		p.advance()
		if isKeywordIdentifier(p.current(), "LINES") || isKeywordIdentifier(p.current(), "ROWS") {
			p.advance()
		}
	}
	if p.current().Type == TokenLParen {
		p.advance()
		for p.current().Type != TokenRParen {
			tok := p.current()
			if tok.Type == TokenEOF || tok.Literal == "" {
				return nil, fmt.Errorf("expected a column in LOAD DATA")
			}
			stmt.Columns = append(stmt.Columns, tok.Literal)
			p.advance()
			if !p.match(TokenComma) {
				break
			}
		}
		if _, err := p.expect(TokenRParen); err != nil {
			return nil, err
		}
	}
	if p.current().Type == TokenSet {
		p.advance()
		// @variables here are the row's fields, not session variables:
		// keep them as references (a session's values were substituted).
		saved := p.variables
		p.variables = nil
		defer func() { p.variables = saved }()
		for {
			col := p.current()
			if col.Type == TokenEOF || col.Literal == "" {
				return nil, fmt.Errorf("expected a column after SET")
			}
			p.advance()
			if _, err := p.expect(TokenEq); err != nil {
				return nil, err
			}
			v, err := p.parseExpression()
			if err != nil {
				return nil, err
			}
			stmt.Set = append(stmt.Set, &SetClause{Column: col.Literal, Value: v})
			if !p.match(TokenComma) {
				break
			}
		}
	}
	if stmt.FieldsTerm == "" {
		return nil, fmt.Errorf("FIELDS TERMINATED BY must not be empty")
	}
	return stmt, nil
}

// parseFileFormat parses optional FIELDS|COLUMNS ... and LINES ...
// clauses into f.
func (p *Parser) parseFileFormat(f *FileFormat) error {
	var err error
	str := func() (string, error) {
		tok := p.current()
		if tok.Type != TokenString {
			return "", fmt.Errorf("expected a string in FIELDS/LINES, got %q", tok.Literal)
		}
		p.advance()
		return tok.Literal, nil
	}
	by := func() error {
		if p.current().Type != TokenBy && !isKeywordIdentifier(p.current(), "BY") {
			return fmt.Errorf("expected BY in FIELDS/LINES")
		}
		p.advance()
		return nil
	}
	if isKeywordIdentifier(p.current(), "FIELDS") || p.current().Type == TokenColumn || isKeywordIdentifier(p.current(), "COLUMNS") {
		p.advance()
		for {
			switch {
			case isKeywordIdentifier(p.current(), "TERMINATED"):
				p.advance()
				if err := by(); err != nil {
					return err
				}
				if f.FieldsTerm, err = str(); err != nil {
					return err
				}
				continue
			case isKeywordIdentifier(p.current(), "OPTIONALLY"), isKeywordIdentifier(p.current(), "ENCLOSED"):
				if isKeywordIdentifier(p.current(), "OPTIONALLY") {
					f.OptEnclose = true
					p.advance()
				}
				p.advance() // ENCLOSED
				if err := by(); err != nil {
					return err
				}
				if f.Enclosed, err = str(); err != nil {
					return err
				}
				continue
			case isKeywordIdentifier(p.current(), "ESCAPED"):
				p.advance()
				if err := by(); err != nil {
					return err
				}
				if f.Escaped, err = str(); err != nil {
					return err
				}
				continue
			}
			break
		}
	}
	if isKeywordIdentifier(p.current(), "LINES") {
		p.advance()
		for {
			switch {
			case isKeywordIdentifier(p.current(), "STARTING"):
				p.advance()
				if err := by(); err != nil {
					return err
				}
				if f.LinesStart, err = str(); err != nil {
					return err
				}
				continue
			case isKeywordIdentifier(p.current(), "TERMINATED"):
				p.advance()
				if err := by(); err != nil {
					return err
				}
				if f.LinesTerm, err = str(); err != nil {
					return err
				}
				continue
			}
			break
		}
	}
	return nil
}
