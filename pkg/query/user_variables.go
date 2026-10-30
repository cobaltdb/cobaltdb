package query

import (
	"strings"
	"sync"
)

// User variable assignment inside expressions (SELECT @n := @n + 1, ...).
//
// Elsewhere a statement's @variables are replaced by their values when it
// is parsed (ParseWithVariables). That cannot work once the statement
// assigns them: MySQL evaluates the assignment row by row and later reads
// in the same statement see the new value (the classic row-number idiom
// SELECT @r := @r + 1 FROM t, (SELECT @r := 0) init). A statement with
// `:=` outside SET is therefore parsed with a UserVariables store: every
// @name becomes a UserVariable read at evaluation time and @name := expr a
// UserVarAssign that writes the store.

// UserVariables holds user variables for evaluation. Names are given
// without the @ and compared case-insensitively.
type UserVariables interface {
	UserVariable(name string) interface{}
	SetUserVariable(name string, v interface{})
}

// LocalUserVariables is a UserVariables kept for one statement, used when
// the caller has no session.
type LocalUserVariables struct {
	mu   sync.Mutex
	vars map[string]interface{}
}

// UserVariable returns the value of name (NULL when unset).
func (l *LocalUserVariables) UserVariable(name string) interface{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.vars[strings.ToUpper(name)]
}

// SetUserVariable sets name to v.
func (l *LocalUserVariables) SetUserVariable(name string, v interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.vars == nil {
		l.vars = make(map[string]interface{})
	}
	l.vars[strings.ToUpper(name)] = v
}

// UserVariable reads a user variable when it is evaluated.
type UserVariable struct {
	Name  string // without the @
	Store UserVariables
}

func (e *UserVariable) nodeType() string { return "UserVariable" }
func (e *UserVariable) expressionNode()  {}
func (e *UserVariable) Evaluate(Evaluator) (interface{}, error) {
	return e.Store.UserVariable(e.Name), nil
}
func (e *UserVariable) AcceptVisitor(ExpressionVisitor, interface{}) interface{} { return e }

// UserVarAssign is @name := Value: it stores the value and returns it.
type UserVarAssign struct {
	Name  string // without the @
	Value Expression
	Store UserVariables
}

func (e *UserVarAssign) nodeType() string { return "UserVarAssign" }
func (e *UserVarAssign) expressionNode()  {}
func (e *UserVarAssign) Evaluate(ev Evaluator) (interface{}, error) {
	v, err := e.Value.Evaluate(ev)
	if err != nil {
		return nil, err
	}
	e.Store.SetUserVariable(e.Name, v)
	return v, nil
}
func (e *UserVarAssign) AcceptVisitor(ExpressionVisitor, interface{}) interface{} { return e }

// AssignsUserVariables reports whether a statement assigns user variables
// in an expression (`:=` other than in SET), so that it must be parsed with
// a UserVariables store and not cached.
func AssignsUserVariables(sql string) bool {
	if !strings.Contains(sql, ":=") {
		return false
	}
	tokens, err := Tokenize(sql)
	if err != nil {
		return false
	}
	return tokensAssignInExpression(tokens)
}

// newUserVariablesFor gives a statement assigning user variables a store
// of its own (ParseOptions.UserVariables replaces it).
func newUserVariablesFor(tokens []Token) UserVariables {
	if tokensAssignInExpression(tokens) {
		return &LocalUserVariables{}
	}
	return nil
}

func tokensAssignInExpression(tokens []Token) bool {
	// SET reads := as =, and stored bodies (CREATE TRIGGER/PROCEDURE with
	// SET x := ...) keep their variables for when they run.
	if len(tokens) > 0 && (tokens[0].Type == TokenSet || tokens[0].Type == TokenCreate) {
		return false
	}
	for _, t := range tokens {
		if t.Type == TokenAssign {
			return true
		}
	}
	return false
}

// userVariableExpr parses what follows a user variable name: `:= expr`
// (when the statement assigns variables) or nothing.
func (p *Parser) userVariableExpr(name string) (Expression, error) {
	if p.userVars == nil || !strings.HasPrefix(name, "@") || strings.HasPrefix(name, "@@") {
		return p.identifierExpr(name), nil
	}
	if p.current().Type != TokenAssign {
		return &UserVariable{Name: name[1:], Store: p.userVars}, nil
	}
	p.advance() // :=
	value, err := p.parseExpression()
	if err != nil {
		return nil, err
	}
	return &UserVarAssign{Name: name[1:], Value: value, Store: p.userVars}, nil
}
