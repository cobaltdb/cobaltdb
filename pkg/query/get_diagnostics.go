package query

import (
	"fmt"
	"strings"
)

// GetDiagnosticsStmt is GET [CURRENT | STACKED] DIAGNOSTICS: statement
// information (target = NUMBER | ROW_COUNT, ...) or, with Condition set,
// one condition's information (target = MESSAGE_TEXT | MYSQL_ERRNO |
// RETURNED_SQLSTATE | ..., ...). Targets are @user variables or stored
// program variables.
type GetDiagnosticsStmt struct {
	Stacked   bool
	Condition Expression // nil: statement information
	Items     []GetDiagnosticsItem
}

// GetDiagnosticsItem assigns one information item to Target.
type GetDiagnosticsItem struct {
	Target string // "@name" or a variable name
	Item   string // upper case
}

func (s *GetDiagnosticsStmt) nodeType() string { return "GetDiagnosticsStmt" }
func (s *GetDiagnosticsStmt) statementNode()   {}

var getDiagnosticsStatementItems = map[string]bool{"NUMBER": true, "ROW_COUNT": true}

var getDiagnosticsConditionItems = map[string]bool{
	"CLASS_ORIGIN": true, "SUBCLASS_ORIGIN": true, "RETURNED_SQLSTATE": true, "MESSAGE_TEXT": true,
	"MYSQL_ERRNO": true, "CONSTRAINT_CATALOG": true, "CONSTRAINT_SCHEMA": true, "CONSTRAINT_NAME": true,
	"CATALOG_NAME": true, "SCHEMA_NAME": true, "TABLE_NAME": true, "COLUMN_NAME": true, "CURSOR_NAME": true,
}

// isGetDiagnostics reports a GET [CURRENT | STACKED] DIAGNOSTICS start.
func (p *Parser) isGetDiagnostics() bool {
	if !isKeywordIdentifier(p.current(), "GET") {
		return false
	}
	next := p.peek()
	return isKeywordIdentifier(next, "DIAGNOSTICS") || isKeywordIdentifier(next, "CURRENT") || isKeywordIdentifier(next, "STACKED") ||
		strings.EqualFold(next.Literal, "DIAGNOSTICS") || strings.EqualFold(next.Literal, "CURRENT") || strings.EqualFold(next.Literal, "STACKED")
}

func (p *Parser) parseGetDiagnostics() (Statement, error) {
	p.advance() // GET
	stmt := &GetDiagnosticsStmt{}
	switch strings.ToUpper(p.current().Literal) {
	case "STACKED":
		stmt.Stacked = true
		p.advance()
	case "CURRENT":
		p.advance()
	}
	if !strings.EqualFold(p.current().Literal, "DIAGNOSTICS") {
		return nil, fmt.Errorf("expected DIAGNOSTICS after GET")
	}
	p.advance()
	items := getDiagnosticsStatementItems
	if strings.EqualFold(p.current().Literal, "CONDITION") {
		p.advance()
		cond, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Condition = cond
		items = getDiagnosticsConditionItems
	}
	for {
		target := p.current().Literal
		if target == "" || p.current().Type == TokenEOF {
			return nil, fmt.Errorf("expected a variable in GET DIAGNOSTICS")
		}
		p.advance()
		if p.current().Type != TokenEq && p.current().Type != TokenAssign {
			return nil, fmt.Errorf("expected = after %s in GET DIAGNOSTICS", target)
		}
		p.advance()
		item := strings.ToUpper(p.current().Literal)
		if !items[item] {
			return nil, fmt.Errorf("unknown GET DIAGNOSTICS item %s", p.current().Literal)
		}
		p.advance()
		stmt.Items = append(stmt.Items, GetDiagnosticsItem{Target: target, Item: item})
		if !p.match(TokenComma) {
			break
		}
	}
	return stmt, nil
}
