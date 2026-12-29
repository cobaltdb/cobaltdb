package query

import (
	"fmt"
	"strings"
)

// Trigger body statements that only exist inside a trigger: MySQL's
// SET NEW.col = expr, IF ... END IF and SIGNAL. Triggers written for MySQL
// use them constantly (filling or normalizing columns, rejecting rows), and
// such triggers failed to parse, which also stopped a mysqldump import.

// SetNewStmt assigns columns of the row a BEFORE INSERT/UPDATE trigger is
// about to write: SET NEW.col = expr [, NEW.col2 = expr].
type SetNewStmt struct {
	Columns []string
	Values  []Expression
}

func (s *SetNewStmt) nodeType() string { return "SetNewStmt" }
func (s *SetNewStmt) statementNode()   {}

// IfStmt is IF cond THEN ... [ELSEIF cond THEN ...] [ELSE ...] END IF.
type IfStmt struct {
	Conds  []Expression  // IF and ELSEIF conditions
	Bodies [][]Statement // the statements of each condition
	Else   []Statement
}

func (s *IfStmt) nodeType() string { return "IfStmt" }
func (s *IfStmt) statementNode()   {}

// SignalStmt is SIGNAL SQLSTATE 'state' [SET MESSAGE_TEXT = expr
// [, MYSQL_ERRNO = expr]]: it fails the statement with that error.
type SignalStmt struct {
	SQLState string
	Message  Expression // nil: MySQL's default text
	Errno    Expression // nil: 1644
	// Resignal is RESIGNAL [SQLSTATE 'state'] [SET ...]: the handler's
	// condition raised again, changed by the given items (SQLState ""
	// keeps its SQLSTATE).
	Resignal bool
}

func (s *SignalStmt) nodeType() string { return "SignalStmt" }
func (s *SignalStmt) statementNode()   {}

// parseTriggerStatement parses one statement of a trigger body.
func (p *Parser) parseTriggerStatement() (Statement, error) {
	if stmt, ok, err := p.parseRoutineStatement(); ok || err != nil {
		return stmt, err
	}
	switch {
	case p.current().Type == TokenSet && isKeywordIdentifier(p.peek(), "NEW") &&
		p.pos+2 < len(p.tokens) && p.tokens[p.pos+2].Type == TokenDot:
		return p.parseSetNew()
	case p.current().Type == TokenIf:
		return p.parseIfStatement()
	case isKeywordIdentifier(p.current(), "SIGNAL"), isKeywordIdentifier(p.current(), "RESIGNAL"):
		return p.parseSignal()
	case p.isGetDiagnostics():
		return p.parseGetDiagnostics()
	}
	return p.parseStatement()
}

// parseTriggerStatementList parses statements up to END, ELSE or ELSEIF.
func (p *Parser) parseTriggerStatementList() ([]Statement, error) {
	var out []Statement
	for {
		for p.current().Type == TokenSemicolon {
			p.advance()
		}
		switch {
		case p.current().Type == TokenEOF, p.current().Type == TokenEnd, p.current().Type == TokenElse,
			isKeywordIdentifier(p.current(), "ELSEIF"), p.current().Type == TokenWhen,
			routineWord(p.current(), "UNTIL"):
			return out, nil
		}
		stmt, err := p.parseTriggerStatement()
		if err != nil {
			return nil, err
		}
		out = append(out, stmt)
		if len(out) > maxParserListItems {
			return nil, fmt.Errorf("trigger body exceeds maximum statement count (%d)", maxParserListItems)
		}
	}
}

func (p *Parser) parseSetNew() (Statement, error) {
	p.advance() // SET
	stmt := &SetNewStmt{}
	for {
		if !isKeywordIdentifier(p.current(), "NEW") || p.peek().Type != TokenDot {
			return nil, fmt.Errorf("expected NEW.column in SET")
		}
		p.advance()
		p.advance()
		col := p.current()
		if col.Type == TokenEOF {
			return nil, fmt.Errorf("expected a column name after NEW")
		}
		p.advance()
		if p.current().Type != TokenEq && p.current().Type != TokenAssign {
			return nil, fmt.Errorf("expected = after NEW.%s", col.Literal)
		}
		p.advance()
		value, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, col.Literal)
		stmt.Values = append(stmt.Values, value)
		if !p.match(TokenComma) {
			return stmt, nil
		}
	}
}

func (p *Parser) parseIfStatement() (Statement, error) {
	stmt := &IfStmt{}
	for {
		p.advance() // IF or ELSEIF
		cond, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenThen); err != nil {
			return nil, err
		}
		body, err := p.parseTriggerStatementList()
		if err != nil {
			return nil, err
		}
		stmt.Conds = append(stmt.Conds, cond)
		stmt.Bodies = append(stmt.Bodies, body)
		if !isKeywordIdentifier(p.current(), "ELSEIF") {
			break
		}
	}
	if p.match(TokenElse) {
		body, err := p.parseTriggerStatementList()
		if err != nil {
			return nil, err
		}
		stmt.Else = body
	}
	if _, err := p.expect(TokenEnd); err != nil {
		return nil, fmt.Errorf("expected END IF")
	}
	if _, err := p.expect(TokenIf); err != nil {
		return nil, fmt.Errorf("expected END IF")
	}
	return stmt, nil
}

func (p *Parser) parseSignal() (Statement, error) {
	resignal := isKeywordIdentifier(p.current(), "RESIGNAL")
	p.advance() // SIGNAL / RESIGNAL
	if resignal && !isKeywordIdentifier(p.current(), "SQLSTATE") {
		if _, named := p.conditions[strings.ToLower(p.current().Literal)]; !named {
			// RESIGNAL [SET ...]: the handler's own SQLSTATE.
			stmt := &SignalStmt{Resignal: true}
			return stmt, p.parseSignalItems(stmt)
		}
	}
	var state Token
	if cond, ok := p.conditions[strings.ToLower(p.current().Literal)]; ok && !isKeywordIdentifier(p.current(), "SQLSTATE") {
		// SIGNAL name of a DECLARE name CONDITION FOR SQLSTATE '...'.
		if !strings.HasPrefix(cond, "SQLSTATE:") {
			return nil, fmt.Errorf("SIGNAL/RESIGNAL can only use a CONDITION defined with SQLSTATE") //nolint:staticcheck // MySQL's message (1646)
		}
		state = Token{Type: TokenString, Literal: cond[len("SQLSTATE:"):]}
		p.advance()
	} else {
		if !isKeywordIdentifier(p.current(), "SQLSTATE") {
			return nil, fmt.Errorf("expected SQLSTATE after SIGNAL")
		}
		p.advance()
		if isKeywordIdentifier(p.current(), "VALUE") {
			p.advance()
		}
		var err error
		state, err = p.expect(TokenString)
		if err != nil {
			return nil, fmt.Errorf("expected an SQLSTATE string after SIGNAL SQLSTATE")
		}
	}
	if len(state.Literal) != 5 || strings.HasPrefix(state.Literal, "00") {
		return nil, fmt.Errorf("Bad SQLSTATE: '%s'", state.Literal) //nolint:staticcheck // MySQL's message (1407)
	}
	stmt := &SignalStmt{SQLState: state.Literal, Resignal: resignal}
	return stmt, p.parseSignalItems(stmt)
}

// signalItemNames are SIGNAL's condition information items.
var signalItemNames = map[string]bool{
	"CLASS_ORIGIN": true, "SUBCLASS_ORIGIN": true, "MESSAGE_TEXT": true, "MYSQL_ERRNO": true,
	"CONSTRAINT_CATALOG": true, "CONSTRAINT_SCHEMA": true, "CONSTRAINT_NAME": true,
	"CATALOG_NAME": true, "SCHEMA_NAME": true, "TABLE_NAME": true, "COLUMN_NAME": true, "CURSOR_NAME": true,
}

// parseSignalItems parses SIGNAL's [SET item = expr, ...].
func (p *Parser) parseSignalItems(stmt *SignalStmt) error {
	if p.match(TokenSet) {
		seen := map[string]bool{}
		for {
			nameTok := p.current()
			name := strings.ToUpper(nameTok.Literal)
			if !signalItemNames[name] {
				return syntaxErrorAt(fmt.Errorf("unknown condition information item %s", nameTok.Literal), p.input, nameTok)
			}
			if seen[name] {
				return fmt.Errorf("Duplicate condition information item '%s'", name) //nolint:staticcheck // MySQL's message (1641)
			}
			seen[name] = true
			p.advance()
			if _, err := p.expect(TokenEq); err != nil {
				return err
			}
			valueTok, start := p.current(), p.pos
			value, err := p.parseExpression()
			if err != nil {
				return err
			}
			if p.pos-start != 1 {
				// A literal, a variable or a parameter: MySQL's
				// signal_allowed_expr takes no other expression.
				return syntaxErrorAt(fmt.Errorf("SIGNAL takes a literal or a variable"), p.input, valueTok)
			}
			switch name {
			case "MESSAGE_TEXT":
				stmt.Message = value
			case "MYSQL_ERRNO":
				stmt.Errno = value
			default: // CLASS_ORIGIN, CONSTRAINT_NAME, ...: accepted, not reported
			}
			if !p.match(TokenComma) {
				break
			}
		}
	}
	return nil
}
