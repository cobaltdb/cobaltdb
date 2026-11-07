package query

import (
	"fmt"
	"strings"
)

// Scheduled events (MySQL's event scheduler).

// EventSchedule is ON SCHEDULE AT ... or EVERY n unit [STARTS ...]
// [ENDS ...]. Expressions are evaluated when the event is created.
type EventSchedule struct {
	At        Expression // one-time event
	Every     Expression // recurring: interval value
	EveryUnit string     // SECOND, MINUTE, HOUR, DAY, WEEK, MONTH, YEAR, ...
	Starts    Expression
	Ends      Expression
}

// CreateEventStmt is CREATE EVENT [IF NOT EXISTS] name ON SCHEDULE
// schedule [ON COMPLETION [NOT] PRESERVE] [ENABLE | DISABLE] [COMMENT 's']
// DO body.
type CreateEventStmt struct {
	Name        string
	IfNotExists bool
	Schedule    *EventSchedule
	Preserve    bool
	Disabled    bool
	Comment     string
	Body        []Statement
	BodyText    string // the body as written, after DO
}

func (s *CreateEventStmt) nodeType() string { return "CreateEventStmt" }
func (s *CreateEventStmt) statementNode()   {}

// AlterEventStmt is ALTER EVENT name [ON SCHEDULE ...] [ON COMPLETION
// [NOT] PRESERVE] [RENAME TO new] [ENABLE | DISABLE] [COMMENT 's'] [DO
// body]; nil/empty fields leave the event's setting.
type AlterEventStmt struct {
	Name     string
	Schedule *EventSchedule
	Preserve *bool
	NewName  string
	Disabled *bool
	Comment  *string
	Body     []Statement
	BodyText string
}

func (s *AlterEventStmt) nodeType() string { return "AlterEventStmt" }
func (s *AlterEventStmt) statementNode()   {}

// DropEventStmt is DROP EVENT [IF EXISTS] name.
type DropEventStmt struct {
	Name     string
	IfExists bool
}

func (s *DropEventStmt) nodeType() string { return "DropEventStmt" }
func (s *DropEventStmt) statementNode()   {}

func (p *Parser) eventName() (string, error) {
	tok := p.current()
	if tok.Type == TokenEOF || tok.Literal == "" {
		return "", fmt.Errorf("expected an event name")
	}
	p.advance()
	return tok.Literal, nil
}

// parseCreateEvent parses CREATE EVENT (after CREATE and DEFINER).
func (p *Parser) parseCreateEvent() (Statement, error) {
	p.advance() // EVENT
	stmt := &CreateEventStmt{IfNotExists: p.parseIfNotExists()}
	name, err := p.eventName()
	if err != nil {
		return nil, err
	}
	stmt.Name = name
	if p.current().Type != TokenOn || !routineWord(p.peek(), "SCHEDULE") {
		return nil, fmt.Errorf("expected ON SCHEDULE in CREATE EVENT")
	}
	p.advance()
	p.advance()
	if stmt.Schedule, err = p.parseEventSchedule(); err != nil {
		return nil, err
	}
	for {
		switch {
		case p.current().Type == TokenOn && routineWord(p.peek(), "COMPLETION"):
			preserve, err := p.parseEventCompletion()
			if err != nil {
				return nil, err
			}
			stmt.Preserve = preserve
			continue
		case routineWord(p.current(), "ENABLE"):
			p.advance()
			continue
		case routineWord(p.current(), "DISABLE"):
			stmt.Disabled = true
			p.advance()
			if p.current().Type == TokenOn { // DISABLE ON SLAVE / REPLICA
				p.advance()
				p.advance()
			}
			continue
		case routineWord(p.current(), "COMMENT"):
			p.advance()
			tok, err := p.expect(TokenString)
			if err != nil {
				return nil, err
			}
			stmt.Comment = tok.Literal
			continue
		}
		break
	}
	if !routineWord(p.current(), "DO") {
		return nil, fmt.Errorf("expected DO in CREATE EVENT")
	}
	p.advance()
	stmt.Body, stmt.BodyText, err = p.parseEventBody()
	if err != nil {
		return nil, err
	}
	return stmt, nil
}

func (p *Parser) parseEventCompletion() (bool, error) {
	p.advance() // ON
	p.advance() // COMPLETION
	preserve := true
	if p.current().Type == TokenNot || routineWord(p.current(), "NOT") {
		preserve = false
		p.advance()
	}
	if !routineWord(p.current(), "PRESERVE") {
		return false, fmt.Errorf("expected PRESERVE after ON COMPLETION")
	}
	p.advance()
	return preserve, nil
}

func (p *Parser) parseEventSchedule() (*EventSchedule, error) {
	sched := &EventSchedule{}
	switch {
	case routineWord(p.current(), "AT"):
		p.advance()
		at, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		sched.At = at
	case routineWord(p.current(), "EVERY"):
		p.advance()
		n, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		sched.Every = n
		unit := strings.ToUpper(p.current().Literal)
		if !eventIntervalUnits[unit] {
			return nil, fmt.Errorf("unsupported event interval unit %q", p.current().Literal)
		}
		sched.EveryUnit = unit
		p.advance()
		if routineWord(p.current(), "STARTS") {
			p.advance()
			if sched.Starts, err = p.parseExpression(); err != nil {
				return nil, err
			}
		}
		if routineWord(p.current(), "ENDS") {
			p.advance()
			if sched.Ends, err = p.parseExpression(); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("expected AT or EVERY after ON SCHEDULE")
	}
	return sched, nil
}

var eventIntervalUnits = map[string]bool{
	"SECOND": true, "MINUTE": true, "HOUR": true, "DAY": true, "WEEK": true,
	"MONTH": true, "QUARTER": true, "YEAR": true,
}

// parseEventBody reads the body after DO: BEGIN ... END or one statement,
// and its text.
func (p *Parser) parseEventBody() ([]Statement, string, error) {
	start := p.pos
	var body []Statement
	if p.current().Type == TokenBegin || p.isRoutineLabel() {
		b, err := p.parseProcedureBody()
		if err != nil {
			return nil, "", err
		}
		body = b
	} else {
		stmt, err := p.parseTriggerStatement()
		if err != nil {
			return nil, "", err
		}
		body = []Statement{stmt}
	}
	end := p.pos
	if p.input == "" || end <= start || end > len(p.tokens) {
		return nil, "", fmt.Errorf("event body needs the statement text")
	}
	text := strings.TrimSpace(p.input[p.tokens[start].Pos:p.tokens[end-1].End])
	return body, text, nil
}

// parseAlterEvent parses ALTER EVENT.
func (p *Parser) parseAlterEvent() (Statement, error) {
	p.advance() // EVENT
	name, err := p.eventName()
	if err != nil {
		return nil, err
	}
	stmt := &AlterEventStmt{Name: name}
	for p.current().Type != TokenEOF && p.current().Type != TokenSemicolon {
		switch {
		case p.current().Type == TokenOn && routineWord(p.peek(), "SCHEDULE"):
			p.advance()
			p.advance()
			if stmt.Schedule, err = p.parseEventSchedule(); err != nil {
				return nil, err
			}
		case p.current().Type == TokenOn && routineWord(p.peek(), "COMPLETION"):
			preserve, err := p.parseEventCompletion()
			if err != nil {
				return nil, err
			}
			stmt.Preserve = &preserve
		case p.current().Type == TokenRename:
			p.advance()
			if p.current().Type == TokenTo || routineWord(p.current(), "TO") {
				p.advance()
			}
			if stmt.NewName, err = p.eventName(); err != nil {
				return nil, err
			}
		case routineWord(p.current(), "ENABLE"), routineWord(p.current(), "DISABLE"):
			disabled := routineWord(p.current(), "DISABLE")
			stmt.Disabled = &disabled
			p.advance()
			if disabled && p.current().Type == TokenOn {
				p.advance()
				p.advance()
			}
		case routineWord(p.current(), "COMMENT"):
			p.advance()
			tok, err := p.expect(TokenString)
			if err != nil {
				return nil, err
			}
			comment := tok.Literal
			stmt.Comment = &comment
		case routineWord(p.current(), "DO"):
			p.advance()
			if stmt.Body, stmt.BodyText, err = p.parseEventBody(); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unexpected %q in ALTER EVENT", p.current().Literal)
		}
	}
	return stmt, nil
}

// parseDropEvent parses DROP EVENT [IF EXISTS] name.
func (p *Parser) parseDropEvent() (Statement, error) {
	p.advance() // EVENT
	stmt := &DropEventStmt{}
	if p.match(TokenIf) {
		if _, err := p.expect(TokenExists); err != nil {
			return nil, err
		}
		stmt.IfExists = true
	}
	name, err := p.eventName()
	if err != nil {
		return nil, err
	}
	stmt.Name = name
	return stmt, nil
}
