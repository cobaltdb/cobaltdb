package query

import (
	"reflect"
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
// of its own (ParseOptions.UserVariables replaces it). A stored program
// body that assigns them (CREATE PROCEDURE ... SELECT @n := COUNT(*) ...)
// gets a DeferredUserVariables, bound to the caller's store when it runs.
func newUserVariablesFor(tokens []Token) UserVariables {
	if tokensAssignInExpression(tokens) {
		return &LocalUserVariables{}
	}
	if len(tokens) > 0 && tokens[0].Type == TokenCreate {
		for _, t := range tokens {
			if t.Type == TokenAssign {
				return &DeferredUserVariables{}
			}
		}
	}
	return nil
}

// DeferredUserVariables stands for the user variables of whoever runs a
// stored program body: its UserVariable and UserVarAssign nodes are bound
// to the caller's store by BindUserVariables before a statement runs.
// Unbound it reads NULL and drops assignments.
type DeferredUserVariables struct{}

// UserVariable implements UserVariables (unbound: NULL).
func (*DeferredUserVariables) UserVariable(string) interface{} { return nil }

// SetUserVariable implements UserVariables (unbound: dropped).
func (*DeferredUserVariables) SetUserVariable(string, interface{}) {}

// BindUserVariables returns stmt with its deferred user variables bound to
// store (a copy when it has any; stmt itself otherwise).
func BindUserVariables(stmt Statement, store UserVariables) Statement {
	if stmt == nil || store == nil || !hasDeferredUserVariables(reflect.ValueOf(stmt)) {
		return stmt
	}
	cloned := CloneStatement(stmt)
	bindDeferredUserVariables(reflect.ValueOf(cloned), store)
	return cloned
}

// BindUserVariablesExpr is BindUserVariables for an expression.
func BindUserVariablesExpr(expr Expression, store UserVariables) Expression {
	if expr == nil || store == nil || !hasDeferredUserVariables(reflect.ValueOf(expr)) {
		return expr
	}
	holder := struct{ E Expression }{CloneExpression(expr)}
	bindDeferredUserVariables(reflect.ValueOf(&holder).Elem(), store)
	return holder.E
}

func hasDeferredUserVariables(v reflect.Value) bool {
	found := false
	walkUserVariableNodes(v, func(store *UserVariables) {
		if _, ok := (*store).(*DeferredUserVariables); ok {
			found = true
		}
	})
	return found
}

func bindDeferredUserVariables(v reflect.Value, store UserVariables) {
	walkUserVariableNodes(v, func(s *UserVariables) {
		if _, ok := (*s).(*DeferredUserVariables); ok {
			*s = store
		}
	})
}

// walkUserVariableNodes calls f with the Store of every UserVariable and
// UserVarAssign reachable from v (exported fields only).
func walkUserVariableNodes(v reflect.Value, f func(*UserVariables)) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			walkUserVariableNodes(v.Elem(), f)
		}
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		switch n := v.Interface().(type) {
		case *UserVariable:
			f(&n.Store)
			return
		case *UserVarAssign:
			f(&n.Store)
			walkUserVariableNodes(reflect.ValueOf(n.Value), f)
			return
		case *DeferredUserVariables, *LocalUserVariables:
			return
		}
		walkUserVariableNodes(v.Elem(), f)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				walkUserVariableNodes(v.Field(i), f)
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			walkUserVariableNodes(v.Index(i), f)
		}
	}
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

// DefinesStoredProgram reports whether sql is a CREATE (or ALTER EVENT) of
// a trigger, procedure, function or event. Its body runs later, in the
// session that fires or calls it, so its @variables must not be replaced
// by the defining session's values when it is parsed.
func DefinesStoredProgram(sql string) bool {
	tokens, err := Tokenize(sql)
	if err != nil || len(tokens) == 0 {
		return false
	}
	if tokens[0].Type != TokenCreate && !(tokens[0].Type == TokenAlter && len(tokens) > 1 && strings.EqualFold(tokens[1].Literal, "EVENT")) {
		return false
	}
	for i, t := range tokens {
		if i > 12 || t.Type == TokenLParen {
			break
		}
		switch strings.ToUpper(t.Literal) {
		case "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT":
			return true
		}
	}
	return false
}

// ExprAssignsUserVariables reports whether evaluating e assigns a user
// variable (`@v := ...` anywhere inside it), so the order in which rows
// evaluate it is observable.
func ExprAssignsUserVariables(e Expression) bool {
	found := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch v.Interface().(type) {
			case *UserVarAssign:
				found = true
				return
			case *UserVariable, *DeferredUserVariables, *LocalUserVariables:
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(e))
	return found
}

// ReadsVariables reports whether node (a statement or expression) names a
// user or system variable (@v, @@v, @v := ...) or a placeholder, which a
// view's SELECT may not hold (MySQL's 1351).
func ReadsVariables(node interface{}) bool {
	found := false
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			switch x := v.Interface().(type) {
			case *UserVarAssign, *UserVariable, *PlaceholderExpr:
				found = true
				return
			case *Identifier:
				found = strings.HasPrefix(x.Name, "@")
				return
			case *DeferredUserVariables, *LocalUserVariables:
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		case reflect.Map:
			for _, k := range v.MapKeys() {
				walk(v.MapIndex(k))
			}
		}
	}
	walk(reflect.ValueOf(node))
	return found
}
