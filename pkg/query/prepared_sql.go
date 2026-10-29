package query

import "fmt"

// MySQL's DO and SQL-level prepared statements (PREPARE, EXECUTE,
// DEALLOCATE PREPARE), used by migration scripts and stored routines
// (dynamic SQL) and by DO GET_LOCK(...) / DO SLEEP(n).

// DoStmt is DO expr [, expr]: the expressions are evaluated and the result
// discarded.
type DoStmt struct {
	Exprs []Expression
}

func (s *DoStmt) nodeType() string { return "DoStmt" }
func (s *DoStmt) statementNode()   {}

// PrepareStmt is PREPARE name FROM 'text' | @variable.
type PrepareStmt struct {
	Name         string
	SQL          string
	FromVariable string // "@v" when the text comes from a user variable
}

func (s *PrepareStmt) nodeType() string { return "PrepareStmt" }
func (s *PrepareStmt) statementNode()   {}

// ExecutePreparedStmt is EXECUTE name [USING @a, @b, ...].
type ExecutePreparedStmt struct {
	Name  string
	Using []string // user variable names, with their @
}

func (s *ExecutePreparedStmt) nodeType() string { return "ExecutePreparedStmt" }
func (s *ExecutePreparedStmt) statementNode()   {}

// DeallocatePrepareStmt is {DEALLOCATE | DROP} PREPARE name.
type DeallocatePrepareStmt struct {
	Name string
}

func (s *DeallocatePrepareStmt) nodeType() string { return "DeallocatePrepareStmt" }
func (s *DeallocatePrepareStmt) statementNode()   {}

// parsePreparedSQLStatement parses DO, PREPARE, EXECUTE and DEALLOCATE /
// DROP PREPARE; ok is false for other statements.
func (p *Parser) parsePreparedSQLStatement() (stmt Statement, ok bool, err error) {
	cur, next := p.current(), p.peek()
	switch {
	case (cur.Type == TokenDo || isKeywordIdentifier(cur, "DO")) && next.Type != TokenEOF && next.Type != TokenSemicolon:
		p.advance()
		do := &DoStmt{}
		for {
			expr, err := p.parseExpression()
			if err != nil {
				return nil, true, err
			}
			do.Exprs = append(do.Exprs, expr)
			if !p.match(TokenComma) {
				return do, true, nil
			}
		}
	case isKeywordIdentifier(cur, "PREPARE") && next.Type == TokenIdentifier:
		p.advance()
		name := p.current().Literal
		p.advance()
		if _, err := p.expect(TokenFrom); err != nil {
			return nil, true, fmt.Errorf("expected FROM after PREPARE %s", name)
		}
		prep := &PrepareStmt{Name: name}
		switch tok := p.current(); {
		case tok.Type == TokenString:
			prep.SQL = tok.Literal
		case tok.Type == TokenIdentifier && len(tok.Literal) > 1 && tok.Literal[0] == '@' && tok.Literal[1] != '@':
			prep.FromVariable = tok.Literal
		default:
			return nil, true, fmt.Errorf("expected a string or @variable after PREPARE %s FROM", name)
		}
		p.advance()
		return prep, true, nil
	case isKeywordIdentifier(cur, "EXECUTE") && next.Type == TokenIdentifier:
		p.advance()
		exec := &ExecutePreparedStmt{Name: p.current().Literal}
		p.advance()
		if p.match(TokenUsing) {
			for {
				tok := p.current()
				if tok.Type != TokenIdentifier || len(tok.Literal) < 2 || tok.Literal[0] != '@' || tok.Literal[1] == '@' {
					return nil, true, fmt.Errorf("EXECUTE ... USING takes user variables")
				}
				exec.Using = append(exec.Using, tok.Literal)
				p.advance()
				if !p.match(TokenComma) {
					break
				}
			}
		}
		return exec, true, nil
	case (isKeywordIdentifier(cur, "DEALLOCATE") || cur.Type == TokenDrop) && isKeywordIdentifier(next, "PREPARE"):
		p.advance()
		p.advance()
		name := p.current()
		if name.Type != TokenIdentifier {
			return nil, true, fmt.Errorf("expected a statement name after DEALLOCATE PREPARE")
		}
		p.advance()
		return &DeallocatePrepareStmt{Name: name.Literal}, true, nil
	}
	return nil, false, nil
}
