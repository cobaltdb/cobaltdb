package query

import (
	"fmt"
	"strings"
)

// ServerAdminStmt is one of MySQL's server administration statements the
// engine answers as a MySQL 8.4 server without a binary log, keyring,
// clone plugin or loadable plugins does: RESET PERSIST, PURGE BINARY
// LOGS, RESET BINARY LOGS AND GTIDS, ALTER INSTANCE, INSTALL/UNINSTALL
// PLUGIN|COMPONENT and CLONE.
type ServerAdminStmt struct {
	// Action: RESET PERSIST, PURGE BINARY LOGS, RESET BINARY LOGS,
	// ALTER INSTANCE, INSTALL PLUGIN, INSTALL COMPONENT, UNINSTALL PLUGIN,
	// UNINSTALL COMPONENT or CLONE.
	Action string
	// Detail: ALTER INSTANCE's action (ROTATE INNODB MASTER KEY, ROTATE
	// BINLOG MASTER KEY, RELOAD TLS, RELOAD KEYRING, ENABLE INNODB
	// REDO_LOG, DISABLE INNODB REDO_LOG).
	Detail string
	// Name: RESET PERSIST's variable, a plugin's name or library, a
	// component's URN.
	Name     string
	Library  string // INSTALL PLUGIN ... SONAME 'library'
	IfExists bool   // RESET PERSIST IF EXISTS name
}

func (s *ServerAdminStmt) nodeType() string { return "ServerAdminStmt" }
func (s *ServerAdminStmt) statementNode()   {}

// serverAdminAhead reports whether the statement at the current token is
// a ServerAdminStmt.
func (p *Parser) serverAdminAhead() bool {
	cur, next := p.current(), p.peek()
	switch {
	case isKeywordIdentifier(cur, "RESET"):
		return isKeywordIdentifier(next, "PERSIST") || isKeywordIdentifier(next, "BINARY")
	case isKeywordIdentifier(cur, "PURGE"):
		return isKeywordIdentifier(next, "BINARY")
	case cur.Type == TokenAlter:
		return isKeywordIdentifier(next, "INSTANCE")
	case isKeywordIdentifier(cur, "INSTALL"), isKeywordIdentifier(cur, "UNINSTALL"):
		return isKeywordIdentifier(next, "PLUGIN") || isKeywordIdentifier(next, "COMPONENT")
	case isKeywordIdentifier(cur, "CLONE"):
		return isKeywordIdentifier(next, "LOCAL") || isKeywordIdentifier(next, "INSTANCE")
	}
	return false
}

// words consumes the given words in order; false, with nothing consumed,
// when one is missing.
func (p *Parser) words(ws ...string) bool {
	start := p.pos
	for _, w := range ws {
		if !strings.EqualFold(p.current().Literal, w) {
			p.pos = start
			return false
		}
		p.advance()
	}
	return true
}

func (p *Parser) atStatementEnd() bool {
	t := p.current().Type
	return t == TokenEOF || t == TokenSemicolon
}

func (p *Parser) parseServerAdmin() (Statement, error) {
	bad := func() error {
		return syntaxErrorAt(fmt.Errorf("unexpected token: %s", p.current().Literal), p.input, p.current())
	}
	first := strings.ToUpper(p.current().Literal)
	p.advance()
	switch first {
	case "RESET":
		if p.words("PERSIST") {
			stmt := &ServerAdminStmt{Action: "RESET PERSIST"}
			if p.atStatementEnd() {
				return stmt, nil
			}
			if p.current().Type == TokenIf {
				p.advance()
				if p.current().Type != TokenExists {
					return nil, bad()
				}
				p.advance()
				stmt.IfExists = true
			}
			name := p.current()
			if name.Type == TokenEOF || name.Type == TokenSemicolon || name.Type == TokenString {
				return nil, bad()
			}
			p.advance()
			stmt.Name = name.Literal
			return stmt, nil
		}
		if p.words("BINARY", "LOGS", "AND", "GTIDS") {
			return &ServerAdminStmt{Action: "RESET BINARY LOGS"}, nil
		}
		return nil, bad()
	case "PURGE":
		if !p.words("BINARY", "LOGS") {
			return nil, bad()
		}
		switch {
		case p.current().Type == TokenTo:
			p.advance()
			if _, err := p.expect(TokenString); err != nil {
				return nil, bad()
			}
		case strings.EqualFold(p.current().Literal, "BEFORE"):
			p.advance()
			if _, err := p.parseExpression(); err != nil {
				return nil, err
			}
		default:
			return nil, bad()
		}
		return &ServerAdminStmt{Action: "PURGE BINARY LOGS"}, nil
	case "ALTER":
		p.advance() // INSTANCE
		stmt := &ServerAdminStmt{Action: "ALTER INSTANCE"}
		switch {
		case p.words("ROTATE", "INNODB", "MASTER", "KEY"):
			stmt.Detail = "ROTATE INNODB MASTER KEY"
		case p.words("ROTATE", "BINLOG", "MASTER", "KEY"):
			stmt.Detail = "ROTATE BINLOG MASTER KEY"
		case p.words("RELOAD", "KEYRING"):
			stmt.Detail = "RELOAD KEYRING"
		case p.words("ENABLE", "INNODB", "REDO_LOG"):
			stmt.Detail = "ENABLE INNODB REDO_LOG"
		case p.words("DISABLE", "INNODB", "REDO_LOG"):
			stmt.Detail = "DISABLE INNODB REDO_LOG"
		case p.words("RELOAD", "TLS"):
			stmt.Detail = "RELOAD TLS"
			if p.current().Type == TokenFor {
				p.advance()
				if !p.words("CHANNEL") {
					return nil, bad()
				}
				p.advance()
			}
			if !p.atStatementEnd() && !p.words("NO", "ROLLBACK", "ON", "ERROR") {
				return nil, bad()
			}
		default:
			return nil, bad()
		}
		return stmt, nil
	case "INSTALL", "UNINSTALL":
		// INSTALL/UNINSTALL PLUGIN | COMPONENT
		kind := strings.ToUpper(p.current().Literal)
		p.advance()
		stmt := &ServerAdminStmt{Action: first + " " + kind}
		if kind == "COMPONENT" {
			urn, err := p.expect(TokenString)
			if err != nil {
				return nil, bad()
			}
			stmt.Name = urn.Literal
			for p.current().Type == TokenComma {
				p.advance()
				if _, err := p.expect(TokenString); err != nil {
					return nil, bad()
				}
			}
			if first == "INSTALL" && p.current().Type == TokenSet {
				// INSTALL COMPONENT ... SET var = value, ...: the library
				// fails to load first.
				for !p.atStatementEnd() {
					p.advance()
				}
			}
			return stmt, nil
		}
		name := p.current()
		if name.Type == TokenEOF || name.Type == TokenSemicolon || name.Type == TokenString {
			return nil, bad()
		}
		p.advance()
		stmt.Name = name.Literal
		if first == "INSTALL" {
			if !p.words("SONAME") {
				return nil, bad()
			}
			lib, err := p.expect(TokenString)
			if err != nil {
				return nil, bad()
			}
			stmt.Library = lib.Literal
		}
		return stmt, nil
	case "CLONE":
		// CLONE LOCAL DATA DIRECTORY [=] 'dir' | CLONE INSTANCE FROM ...:
		// the clone plugin is not loaded (1524) whatever the rest says.
		for !p.atStatementEnd() {
			p.advance()
		}
		return &ServerAdminStmt{Action: "CLONE"}, nil
	}
	return nil, bad()
}
