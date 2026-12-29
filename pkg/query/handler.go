package query

import (
	"fmt"
	"strings"
)

// HandlerStmt is MySQL's HANDLER statement, a cursor over a table's rows
// in index order:
//
//	HANDLER t OPEN [[AS] alias]
//	HANDLER t READ index {= | <= | >= | < | >} (value, ...) [WHERE ...] [LIMIT ...]
//	HANDLER t READ index {FIRST | NEXT | PREV | LAST} [WHERE ...] [LIMIT ...]
//	HANDLER t READ {FIRST | NEXT} [WHERE ...] [LIMIT ...]
//	HANDLER t CLOSE
type HandlerStmt struct {
	Table string // the table, or the handler's alias after OPEN
	Op    string // OPEN, READ or CLOSE
	Alias string // OPEN ... AS alias
	// Index is READ's index ("" reads in table order); Mode is FIRST,
	// NEXT, PREV, LAST or the comparison of Values (=, <=, >=, <, >).
	Index  string
	Mode   string
	Values []Expression
	Where  Expression
	Limit  Expression
	Offset Expression
}

func (s *HandlerStmt) nodeType() string { return "HandlerStmt" }
func (s *HandlerStmt) statementNode()   {}

// parseHandler parses a HANDLER statement (the current token is HANDLER).
func (p *Parser) parseHandler() (Statement, error) {
	p.advance() // HANDLER
	stmt := &HandlerStmt{}
	name, err := p.expect(TokenIdentifier)
	if err != nil {
		return nil, err
	}
	stmt.Table = name.Literal
	if p.match(TokenDot) { // db.table
		if name, err = p.expect(TokenIdentifier); err != nil {
			return nil, err
		}
		stmt.Table = name.Literal
	}
	tok := p.current()
	switch {
	case isKeywordIdentifier(tok, "OPEN"):
		p.advance()
		stmt.Op = "OPEN"
		p.match(TokenAs)
		if p.current().Type == TokenIdentifier {
			stmt.Alias = p.current().Literal
			p.advance()
		}
	case isKeywordIdentifier(tok, "CLOSE"):
		p.advance()
		stmt.Op = "CLOSE"
	case isKeywordIdentifier(tok, "READ"):
		p.advance()
		stmt.Op = "READ"
		if err := p.parseHandlerRead(stmt); err != nil {
			return nil, err
		}
	default:
		return nil, syntaxErrorAt(fmt.Errorf("expected OPEN, READ or CLOSE after HANDLER %s", stmt.Table), p.input, tok)
	}
	if t := p.current(); t.Type != TokenEOF && t.Type != TokenSemicolon {
		return nil, syntaxErrorAt(fmt.Errorf("unexpected %s in HANDLER", t.Literal), p.input, t)
	}
	return stmt, nil
}

func handlerMove(tok Token) string {
	if tok.Type != TokenIdentifier || tok.Quoted {
		return ""
	}
	switch m := strings.ToUpper(tok.Literal); m {
	case "FIRST", "NEXT", "PREV", "LAST":
		return m
	}
	return ""
}

func (p *Parser) parseHandlerRead(stmt *HandlerStmt) error {
	if m := handlerMove(p.current()); m == "FIRST" || m == "NEXT" {
		stmt.Mode = m // table order
		p.advance()
	} else {
		idx := p.current()
		if idx.Literal == "" || idx.Type == TokenEOF || (!idx.Quoted && idx.Type != TokenIdentifier && idx.Type != TokenPrimary) {
			return syntaxErrorAt(fmt.Errorf("expected FIRST, NEXT or an index after HANDLER ... READ"), p.input, idx)
		}
		p.advance()
		stmt.Index = idx.Literal
		if m := handlerMove(p.current()); m != "" {
			stmt.Mode = m
			p.advance()
		} else {
			switch p.current().Type {
			case TokenEq:
				stmt.Mode = "="
			case TokenLte:
				stmt.Mode = "<="
			case TokenGte:
				stmt.Mode = ">="
			case TokenLt:
				stmt.Mode = "<"
			case TokenGt:
				stmt.Mode = ">"
			default:
				return syntaxErrorAt(fmt.Errorf("expected FIRST, NEXT, PREV, LAST or a comparison"), p.input, p.current())
			}
			p.advance()
			if _, err := p.expect(TokenLParen); err != nil {
				return err
			}
			for {
				v, err := p.parseExpression()
				if err != nil {
					return err
				}
				stmt.Values = append(stmt.Values, v)
				if !p.match(TokenComma) {
					break
				}
			}
			if _, err := p.expect(TokenRParen); err != nil {
				return err
			}
		}
	}
	if p.match(TokenWhere) {
		w, err := p.parseExpression()
		if err != nil {
			return err
		}
		stmt.Where = w
	}
	if p.match(TokenLimit) {
		n, err := p.parseExpression()
		if err != nil {
			return err
		}
		stmt.Limit = n
		if p.match(TokenComma) {
			m, err := p.parseExpression()
			if err != nil {
				return err
			}
			stmt.Offset, stmt.Limit = n, m
		} else if p.match(TokenOffset) {
			m, err := p.parseExpression()
			if err != nil {
				return err
			}
			stmt.Offset = m
		}
	}
	return nil
}

// HelpStmt is MySQL's HELP 'search string', answered from the help
// tables (the engine has none, so it finds nothing).
type HelpStmt struct {
	Topic string
}

func (s *HelpStmt) nodeType() string { return "HelpStmt" }
func (s *HelpStmt) statementNode()   {}

// parseHelp parses HELP 'search string' (the current token is HELP).
func (p *Parser) parseHelp() (Statement, error) {
	p.advance() // HELP
	tok, err := p.expect(TokenString)
	if err != nil {
		return nil, err
	}
	if t := p.current(); t.Type != TokenEOF && t.Type != TokenSemicolon {
		return nil, syntaxErrorAt(fmt.Errorf("unexpected %s in HELP", t.Literal), p.input, t)
	}
	return &HelpStmt{Topic: tok.Literal}, nil
}
