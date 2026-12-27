package query

import (
	"fmt"
	"strings"
)

// Stored program statements (MySQL compound statements): the bodies of
// procedures, and of triggers, may declare local variables, cursors and
// handlers and use IF, CASE, WHILE, REPEAT, LOOP with LEAVE/ITERATE,
// nested BEGIN ... END blocks, SELECT ... INTO and RETURN.

// DeclareVarStmt is DECLARE name[, name] type [DEFAULT expr].
type DeclareVarStmt struct {
	Names   []string
	Type    string // the declared type's text, e.g. INT, VARCHAR(20)
	Default Expression
}

func (s *DeclareVarStmt) nodeType() string { return "DeclareVarStmt" }
func (s *DeclareVarStmt) statementNode()   {}

// DeclareCursorStmt is DECLARE name CURSOR FOR select.
type DeclareCursorStmt struct {
	Name  string
	Query Statement
}

func (s *DeclareCursorStmt) nodeType() string { return "DeclareCursorStmt" }
func (s *DeclareCursorStmt) statementNode()   {}

// DeclareHandlerStmt is DECLARE CONTINUE|EXIT HANDLER FOR condition[, ...]
// statement. Conditions are NOT FOUND, SQLEXCEPTION, SQLWARNING,
// SQLSTATE [VALUE] 'xxxxx' (as "SQLSTATE:xxxxx") or an error number.
type DeclareHandlerStmt struct {
	Exit       bool
	Conditions []string
	Body       Statement
}

func (s *DeclareHandlerStmt) nodeType() string { return "DeclareHandlerStmt" }
func (s *DeclareHandlerStmt) statementNode()   {}

// OpenCursorStmt, FetchCursorStmt and CloseCursorStmt use a declared
// cursor.
type OpenCursorStmt struct{ Name string }

func (s *OpenCursorStmt) nodeType() string { return "OpenCursorStmt" }
func (s *OpenCursorStmt) statementNode()   {}

type FetchCursorStmt struct {
	Name string
	Into []string
	// IntoError is the syntax error of an INTO naming a user variable
	// (FETCH assigns local variables only), reported by
	// RoutineDefinitionError after the cursor is checked (MySQL's 1324
	// comes first, as its parser resolves the cursor before INTO).
	IntoError error
}

func (s *FetchCursorStmt) nodeType() string { return "FetchCursorStmt" }
func (s *FetchCursorStmt) statementNode()   {}

type CloseCursorStmt struct{ Name string }

func (s *CloseCursorStmt) nodeType() string { return "CloseCursorStmt" }
func (s *CloseCursorStmt) statementNode()   {}

// BlockStmt is a nested [label:] BEGIN ... END [label].
type BlockStmt struct {
	Label string
	Body  []Statement
	// Condition names a DECLARE ... CONDITION, which parses to an empty
	// block (it runs nothing) that keeps its place among the
	// declarations (RoutineDefinitionError checks their order).
	Condition string
}

func (s *BlockStmt) nodeType() string { return "BlockStmt" }
func (s *BlockStmt) statementNode()   {}

// WhileStmt is [label:] WHILE cond DO ... END WHILE [label].
type WhileStmt struct {
	Label string
	Cond  Expression
	Body  []Statement
}

func (s *WhileStmt) nodeType() string { return "WhileStmt" }
func (s *WhileStmt) statementNode()   {}

// RepeatStmt is [label:] REPEAT ... UNTIL cond END REPEAT [label].
type RepeatStmt struct {
	Label string
	Body  []Statement
	Until Expression
}

func (s *RepeatStmt) nodeType() string { return "RepeatStmt" }
func (s *RepeatStmt) statementNode()   {}

// LoopStmt is [label:] LOOP ... END LOOP [label].
type LoopStmt struct {
	Label string
	Body  []Statement
}

func (s *LoopStmt) nodeType() string { return "LoopStmt" }
func (s *LoopStmt) statementNode()   {}

// LeaveStmt is LEAVE label; IterateStmt is ITERATE label.
type LeaveStmt struct{ Label string }

func (s *LeaveStmt) nodeType() string { return "LeaveStmt" }
func (s *LeaveStmt) statementNode()   {}

type IterateStmt struct{ Label string }

func (s *IterateStmt) nodeType() string { return "IterateStmt" }
func (s *IterateStmt) statementNode()   {}

// ReturnStmt is RETURN expr (stored functions).
type ReturnStmt struct{ Value Expression }

func (s *ReturnStmt) nodeType() string { return "ReturnStmt" }
func (s *ReturnStmt) statementNode()   {}

// CaseStmt is the CASE statement: CASE [value] WHEN x THEN ... [ELSE ...]
// END CASE. Without a value each WHEN is a condition.
type CaseStmt struct {
	Value  Expression
	Whens  []Expression
	Bodies [][]Statement
	Else   []Statement
	// HasElse distinguishes an empty ELSE from none: without ELSE and with
	// no matching WHEN, MySQL fails with 1339.
	HasElse bool
}

func (s *CaseStmt) nodeType() string { return "CaseStmt" }
func (s *CaseStmt) statementNode()   {}

// isRoutineLabel reports whether the parser is at `label:`.
func (p *Parser) isRoutineLabel() bool {
	if p.current().Type != TokenIdentifier || p.pos+1 >= len(p.tokens) {
		return false
	}
	return p.tokens[p.pos+1].Type == TokenColon
}

// parseRoutineStatement parses the compound statements; ok false when the
// current token starts none of them.
func (p *Parser) parseRoutineStatement() (Statement, bool, error) {
	label := ""
	if p.isRoutineLabel() {
		label = p.current().Literal
		p.advance()
		p.advance()
	}
	cur := p.current()
	switch {
	case cur.Type == TokenBegin && (label != "" || p.blockBeginAhead()):
		p.advance()
		body, err := p.parseRoutineList()
		if err != nil {
			return nil, true, err
		}
		if err := p.expectEnd("", label); err != nil {
			return nil, true, err
		}
		return &BlockStmt{Label: label, Body: body}, true, nil
	case routineWord(cur, "WHILE"):
		p.advance()
		cond, err := p.parseExpression()
		if err != nil {
			return nil, true, err
		}
		if !routineWord(p.current(), "DO") {
			return nil, true, fmt.Errorf("expected DO after WHILE condition")
		}
		p.advance()
		body, err := p.parseRoutineList()
		if err != nil {
			return nil, true, err
		}
		if err := p.expectEnd("WHILE", label); err != nil {
			return nil, true, err
		}
		return &WhileStmt{Label: label, Cond: cond, Body: body}, true, nil
	case routineWord(cur, "REPEAT"):
		p.advance()
		body, err := p.parseRoutineList()
		if err != nil {
			return nil, true, err
		}
		if !routineWord(p.current(), "UNTIL") {
			return nil, true, fmt.Errorf("expected UNTIL in REPEAT")
		}
		p.advance()
		until, err := p.parseExpression()
		if err != nil {
			return nil, true, err
		}
		if err := p.expectEnd("REPEAT", label); err != nil {
			return nil, true, err
		}
		return &RepeatStmt{Label: label, Body: body, Until: until}, true, nil
	case routineWord(cur, "LOOP"):
		p.advance()
		body, err := p.parseRoutineList()
		if err != nil {
			return nil, true, err
		}
		if err := p.expectEnd("LOOP", label); err != nil {
			return nil, true, err
		}
		return &LoopStmt{Label: label, Body: body}, true, nil
	case label != "":
		return nil, true, fmt.Errorf("a label must precede BEGIN, WHILE, REPEAT or LOOP")
	case routineWord(cur, "LEAVE"), routineWord(cur, "ITERATE"):
		p.advance()
		name := p.current().Literal
		if name == "" || p.current().Type == TokenSemicolon {
			return nil, true, fmt.Errorf("expected a label after %s", strings.ToUpper(cur.Literal))
		}
		p.advance()
		if routineWord(cur, "LEAVE") {
			return &LeaveStmt{Label: name}, true, nil
		}
		return &IterateStmt{Label: name}, true, nil
	case routineWord(cur, "RETURN"):
		p.advance()
		v, err := p.parseExpression()
		if err != nil {
			return nil, true, err
		}
		return &ReturnStmt{Value: v}, true, nil
	case routineWord(cur, "DECLARE"):
		stmt, err := p.parseDeclare()
		return stmt, true, err
	case routineWord(cur, "OPEN"), routineWord(cur, "CLOSE"):
		p.advance()
		name := p.current().Literal
		p.advance()
		if routineWord(cur, "OPEN") {
			return &OpenCursorStmt{Name: name}, true, nil
		}
		return &CloseCursorStmt{Name: name}, true, nil
	case routineWord(cur, "FETCH"):
		p.advance()
		if routineWord(p.current(), "NEXT") {
			p.advance()
		}
		if p.current().Type == TokenFrom {
			p.advance()
		}
		name := p.current().Literal
		p.advance()
		if _, err := p.expect(TokenInto); err != nil {
			return nil, true, err
		}
		start := p.pos
		into, err := p.parseIntoTargets()
		if err != nil {
			return nil, true, err
		}
		fetch := &FetchCursorStmt{Name: name, Into: into}
		for i := start; i < p.pos; i++ {
			if strings.HasPrefix(p.tokens[i].Literal, "@") {
				// FETCH assigns local variables only (MySQL's grammar).
				fetch.IntoError = syntaxErrorAt(fmt.Errorf("FETCH INTO a user variable"), p.input, p.tokens[i])
				break
			}
		}
		return fetch, true, nil
	case cur.Type == TokenCase:
		stmt, err := p.parseCaseStatement()
		return stmt, true, err
	}
	return nil, false, nil
}

// blockBeginAhead reports whether BEGIN starts a block rather than a
// transaction (BEGIN; BEGIN WORK; BEGIN TRANSACTION).
func (p *Parser) blockBeginAhead() bool {
	next := p.peek()
	return next.Type != TokenSemicolon && next.Type != TokenEOF && next.Type != TokenTransaction &&
		!isKeywordIdentifier(next, "WORK")
}

// parseRoutineList parses statements up to END, ELSE, ELSEIF, WHEN or
// UNTIL.
func (p *Parser) parseRoutineList() ([]Statement, error) {
	return p.parseTriggerStatementList()
}

// expectEnd consumes END [kind] [label].
func (p *Parser) expectEnd(kind, label string) error {
	if _, err := p.expect(TokenEnd); err != nil {
		if kind == "" {
			return fmt.Errorf("expected END")
		}
		return fmt.Errorf("expected END %s", kind)
	}
	if kind != "" {
		if !routineWord(p.current(), kind) && !(kind == "CASE" && p.current().Type == TokenCase) {
			return fmt.Errorf("expected END %s", kind)
		}
		p.advance()
	}
	if label != "" && p.current().Type == TokenIdentifier {
		if !strings.EqualFold(p.current().Literal, label) {
			return fmt.Errorf("End-label %s without match", p.current().Literal) //nolint:staticcheck // MySQL's message (1310)
		}
		p.advance()
	}
	return nil
}

// parseIntoTargets reads INTO's variable list (local variables, parameters
// or @user variables).
func (p *Parser) parseIntoTargets() ([]string, error) {
	var out []string
	for {
		tok := p.current()
		if tok.Type != TokenIdentifier && !isKeywordToken(tok) {
			return nil, fmt.Errorf("expected a variable after INTO")
		}
		out = append(out, tok.Literal)
		p.advance()
		if !p.match(TokenComma) {
			return out, nil
		}
	}
}

// isKeywordToken reports whether tok is a keyword that may name a
// variable (a word, not punctuation).
func isKeywordToken(tok Token) bool {
	if tok.Literal == "" {
		return false
	}
	c := tok.Literal[0]
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// parseDeclare parses DECLARE variables, cursors and handlers.
func (p *Parser) parseDeclare() (Statement, error) {
	p.advance() // DECLARE
	if routineWord(p.current(), "CONTINUE") || routineWord(p.current(), "EXIT") || routineWord(p.current(), "UNDO") {
		stmt := &DeclareHandlerStmt{Exit: !routineWord(p.current(), "CONTINUE")}
		p.advance()
		if !routineWord(p.current(), "HANDLER") {
			return nil, fmt.Errorf("expected HANDLER")
		}
		p.advance()
		if p.current().Type != TokenFor {
			return nil, fmt.Errorf("expected FOR after HANDLER")
		}
		p.advance()
		for {
			cond, err := p.parseHandlerCondition()
			if err != nil {
				return nil, err
			}
			stmt.Conditions = append(stmt.Conditions, cond)
			if !p.match(TokenComma) {
				break
			}
		}
		body, err := p.parseTriggerStatement()
		if err != nil {
			return nil, err
		}
		stmt.Body = body
		return stmt, nil
	}
	var names []string
	for {
		tok := p.current()
		if tok.Type == TokenEOF || tok.Literal == "" {
			return nil, fmt.Errorf("expected a name after DECLARE")
		}
		names = append(names, tok.Literal)
		p.advance()
		if !p.match(TokenComma) {
			break
		}
	}
	if routineWord(p.current(), "CURSOR") {
		if len(names) != 1 {
			return nil, fmt.Errorf("a cursor declaration names one cursor")
		}
		p.advance()
		if p.current().Type != TokenFor {
			return nil, fmt.Errorf("expected FOR after CURSOR")
		}
		p.advance()
		q, err := p.parseSubquerySelect()
		if err != nil {
			return nil, err
		}
		return &DeclareCursorStmt{Name: names[0], Query: q}, nil
	}
	if routineWord(p.current(), "CONDITION") {
		// DECLARE name CONDITION FOR {errno | SQLSTATE [VALUE] 'state'}:
		// a name handlers may use for the condition. It declares nothing
		// that runs, so it parses to an empty block.
		if len(names) != 1 {
			return nil, fmt.Errorf("a condition declaration names one condition")
		}
		p.advance()
		if p.current().Type != TokenFor {
			return nil, fmt.Errorf("expected FOR after CONDITION")
		}
		p.advance()
		var cond string
		switch tok := p.current(); {
		case tok.Type == TokenNumber:
			cond = "ERRNO:" + tok.Literal
			p.advance()
		case routineWord(tok, "SQLSTATE"):
			p.advance()
			if routineWord(p.current(), "VALUE") {
				p.advance()
			}
			if p.current().Type != TokenString {
				return nil, fmt.Errorf("expected an SQLSTATE string")
			}
			cond = "SQLSTATE:" + p.current().Literal
			p.advance()
		default:
			return nil, fmt.Errorf("expected an error number or SQLSTATE after CONDITION FOR")
		}
		if p.conditions == nil {
			p.conditions = map[string]string{}
		}
		p.conditions[strings.ToLower(names[0])] = cond
		return &BlockStmt{Condition: names[0]}, nil
	}
	stmt := &DeclareVarStmt{Names: names, Type: p.declaredTypeText()}
	if stmt.Type == "" {
		return nil, fmt.Errorf("expected a type in DECLARE %s", names[0])
	}
	if p.match(TokenDefault) {
		def, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Default = def
	}
	return stmt, nil
}

// declaredTypeText reads a variable's type up to DEFAULT or the end of
// the statement.
func (p *Parser) declaredTypeText() string {
	var parts []string
	depth := 0
	for {
		tok := p.current()
		if tok.Type == TokenEOF || (depth == 0 && (tok.Type == TokenSemicolon || tok.Type == TokenDefault)) {
			break
		}
		if tok.Type == TokenLParen {
			depth++
		} else if tok.Type == TokenRParen {
			if depth == 0 {
				break
			}
			depth--
		}
		parts = append(parts, typeTokenText(tok))
		p.advance()
	}
	text := strings.Join(parts, " ")
	text = strings.ReplaceAll(strings.ReplaceAll(text, "( ", "("), " )", ")")
	return strings.ReplaceAll(text, " , ", ",")
}

// parseHandlerCondition reads one handler condition.
func (p *Parser) parseHandlerCondition() (string, error) {
	tok := p.current()
	switch {
	case tok.Type == TokenNot || routineWord(tok, "NOT"):
		p.advance()
		if !routineWord(p.current(), "FOUND") {
			return "", fmt.Errorf("expected NOT FOUND")
		}
		p.advance()
		return "NOT FOUND", nil
	case routineWord(tok, "SQLEXCEPTION"), routineWord(tok, "SQLWARNING"):
		p.advance()
		return strings.ToUpper(tok.Literal), nil
	case routineWord(tok, "SQLSTATE"):
		p.advance()
		if routineWord(p.current(), "VALUE") {
			p.advance()
		}
		state := p.current()
		if state.Type != TokenString {
			return "", fmt.Errorf("expected an SQLSTATE string")
		}
		p.advance()
		return "SQLSTATE:" + state.Literal, nil
	case tok.Type == TokenNumber:
		p.advance()
		return "ERRNO:" + tok.Literal, nil
	}
	if cond, ok := p.conditions[strings.ToLower(tok.Literal)]; ok {
		p.advance() // a name from DECLARE ... CONDITION
		return cond, nil
	}
	return "", fmt.Errorf("Undefined CONDITION: %s", tok.Literal) //nolint:staticcheck // MySQL's message (1319)
}

// parseCaseStatement parses the CASE statement.
func (p *Parser) parseCaseStatement() (Statement, error) {
	p.advance() // CASE
	stmt := &CaseStmt{}
	if p.current().Type != TokenWhen {
		v, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Value = v
	}
	for p.current().Type == TokenWhen {
		p.advance()
		w, err := p.parseExpression()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(TokenThen); err != nil {
			return nil, err
		}
		body, err := p.parseRoutineList()
		if err != nil {
			return nil, err
		}
		stmt.Whens = append(stmt.Whens, w)
		stmt.Bodies = append(stmt.Bodies, body)
	}
	if len(stmt.Whens) == 0 {
		return nil, fmt.Errorf("expected WHEN in CASE")
	}
	if p.match(TokenElse) {
		body, err := p.parseRoutineList()
		if err != nil {
			return nil, err
		}
		stmt.Else, stmt.HasElse = body, true
	}
	if err := p.expectEnd("CASE", ""); err != nil {
		return nil, err
	}
	return stmt, nil
}
