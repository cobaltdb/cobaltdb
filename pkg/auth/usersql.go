package auth

import (
	"errors"
	"fmt"
	"strings"
)

// SQL user management.
//
// The server had no way to manage accounts over SQL (S4). These statements
// are recognized before the SQL engine sees them; they are admin-only and
// change the authenticator (and its store), not database tables:
//
//	CREATE USER [IF NOT EXISTS] name IDENTIFIED BY 'password' [ADMIN]
//	DROP USER [IF EXISTS] name
//	ALTER USER name IDENTIFIED BY 'password'
//	GRANT priv [, priv ...] | ALL [PRIVILEGES] ON target TO name
//	REVOKE priv [, priv ...] | ALL [PRIVILEGES] ON target FROM name
//
// name may be bare, quoted, or MySQL's 'user'@'host' (the host is ignored).
// target is *, *.*, db.* (all tables) or table / db.table (one table).
// Privileges are SELECT, INSERT, UPDATE, DELETE, CREATE, DROP and ALTER.

// UserStatement is a parsed user-management statement.
type UserStatement struct {
	Kind        string // CREATE USER, DROP USER, ALTER USER, GRANT, REVOKE
	Username    string
	Password    string
	Admin       bool
	IfExists    bool
	IfNotExists bool
	Database    string // "" = all databases
	Table       string // "" = all tables
	Actions     []string
}

// ErrNotUserStatement reports SQL that is not a user-management statement.
var ErrNotUserStatement = errors.New("not a user management statement")

var grantablePrivileges = map[string]bool{
	"SELECT": true, "INSERT": true, "UPDATE": true, "DELETE": true,
	"CREATE": true, "DROP": true, "ALTER": true,
}

// IsUserStatement reports whether sql starts like a user-management
// statement (CREATE/DROP/ALTER USER, GRANT, REVOKE).
func IsUserStatement(sql string) bool {
	toks, err := tokenizeUserSQL(sql)
	if err != nil || len(toks) == 0 {
		return false
	}
	switch toks[0].upper() {
	case "GRANT", "REVOKE":
		return true
	case "CREATE", "DROP", "ALTER":
		return len(toks) > 1 && toks[1].upper() == "USER"
	}
	return false
}

// ParseUserStatement parses a user-management statement.
func ParseUserStatement(sql string) (*UserStatement, error) {
	toks, err := tokenizeUserSQL(sql)
	if err != nil {
		return nil, err
	}
	if !IsUserStatement(sql) {
		return nil, ErrNotUserStatement
	}
	p := &userSQLParser{toks: toks}
	st := &UserStatement{}
	switch p.next().upper() {
	case "CREATE":
		p.next() // USER
		st.Kind = "CREATE USER"
		if p.acceptWords("IF", "NOT", "EXISTS") {
			st.IfNotExists = true
		}
		if st.Username, err = p.userName(); err != nil {
			return nil, err
		}
		if !p.acceptWords("IDENTIFIED", "BY") {
			return nil, errors.New("CREATE USER requires IDENTIFIED BY 'password'")
		}
		if st.Password, err = p.stringLiteral(); err != nil {
			return nil, err
		}
		if p.acceptWords("ADMIN") {
			st.Admin = true
		}
	case "DROP":
		p.next() // USER
		st.Kind = "DROP USER"
		if p.acceptWords("IF", "EXISTS") {
			st.IfExists = true
		}
		if st.Username, err = p.userName(); err != nil {
			return nil, err
		}
	case "ALTER":
		p.next() // USER
		st.Kind = "ALTER USER"
		if st.Username, err = p.userName(); err != nil {
			return nil, err
		}
		if !p.acceptWords("IDENTIFIED", "BY") {
			return nil, errors.New("ALTER USER supports only IDENTIFIED BY 'password'")
		}
		if st.Password, err = p.stringLiteral(); err != nil {
			return nil, err
		}
	case "GRANT", "REVOKE":
		st.Kind = p.toks[0].upper()
		if st.Actions, err = p.privileges(); err != nil {
			return nil, err
		}
		if !p.acceptWords("ON") {
			return nil, fmt.Errorf("%s requires ON <table>", st.Kind)
		}
		if st.Database, st.Table, err = p.target(); err != nil {
			return nil, err
		}
		dir := "TO"
		if st.Kind == "REVOKE" {
			dir = "FROM"
		}
		if !p.acceptWords(dir) {
			return nil, fmt.Errorf("%s requires %s <user>", st.Kind, dir)
		}
		if st.Username, err = p.userName(); err != nil {
			return nil, err
		}
	}
	p.acceptPunct(";")
	if !p.done() {
		return nil, fmt.Errorf("unexpected %q in %s", p.peek().text, st.Kind)
	}
	return st, nil
}

// ExecUserStatement applies a parsed user-management statement.
func (a *Authenticator) ExecUserStatement(st *UserStatement) error {
	switch st.Kind {
	case "CREATE USER":
		err := a.CreateUser(st.Username, st.Password, st.Admin)
		if errors.Is(err, ErrUserExists) && st.IfNotExists {
			return nil
		}
		return err
	case "DROP USER":
		err := a.DeleteUser(st.Username)
		if errors.Is(err, ErrUserNotFound) && st.IfExists {
			return nil
		}
		return err
	case "ALTER USER":
		return a.SetUserPassword(st.Username, st.Password)
	case "GRANT":
		return a.GrantPermission(st.Username, st.Database, st.Table, st.Actions)
	case "REVOKE":
		return a.RevokePermission(st.Username, st.Database, st.Table, st.Actions)
	}
	return fmt.Errorf("unsupported user statement %q", st.Kind)
}

type userToken struct {
	text   string
	quoted bool
}

func (t userToken) upper() string {
	if t.quoted {
		return ""
	}
	return strings.ToUpper(t.text)
}

func tokenizeUserSQL(sql string) ([]userToken, error) {
	var toks []userToken
	for i := 0; i < len(sql); {
		c := sql[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '\'' || c == '"' || c == '`':
			var b strings.Builder
			j := i + 1
			for ; j < len(sql); j++ {
				if sql[j] == c {
					if j+1 < len(sql) && sql[j+1] == c {
						b.WriteByte(c)
						j++
						continue
					}
					break
				}
				if sql[j] == '\\' && c != '`' && j+1 < len(sql) {
					j++
				}
				b.WriteByte(sql[j])
			}
			if j >= len(sql) {
				return nil, errors.New("unterminated quoted string")
			}
			toks = append(toks, userToken{text: b.String(), quoted: true})
			i = j + 1
		case c == ',' || c == '.' || c == '*' || c == '@' || c == ';':
			toks = append(toks, userToken{text: string(c)})
			i++
		default:
			j := i
			for j < len(sql) && !strings.ContainsRune(" \t\n\r'\"`,.*@;", rune(sql[j])) {
				j++
			}
			toks = append(toks, userToken{text: sql[i:j]})
			i = j
		}
	}
	return toks, nil
}

type userSQLParser struct {
	toks []userToken
	pos  int
}

func (p *userSQLParser) done() bool { return p.pos >= len(p.toks) }

func (p *userSQLParser) peek() userToken {
	if p.done() {
		return userToken{}
	}
	return p.toks[p.pos]
}

func (p *userSQLParser) next() userToken {
	t := p.peek()
	if !p.done() {
		p.pos++
	}
	return t
}

func (p *userSQLParser) acceptWords(words ...string) bool {
	if p.pos+len(words) > len(p.toks) {
		return false
	}
	for i, w := range words {
		if p.toks[p.pos+i].upper() != w {
			return false
		}
	}
	p.pos += len(words)
	return true
}

func (p *userSQLParser) acceptPunct(s string) bool {
	if t := p.peek(); !t.quoted && t.text == s {
		p.pos++
		return true
	}
	return false
}

func (p *userSQLParser) userName() (string, error) {
	t := p.next()
	if t.text == "" || (!t.quoted && strings.ContainsAny(t.text, ",.*@;")) {
		return "", errors.New("expected a user name")
	}
	if p.acceptPunct("@") {
		p.next() // host part: accounts are not host-scoped here
	}
	if err := validateUsername(t.text); err != nil {
		return "", err
	}
	return t.text, nil
}

func (p *userSQLParser) stringLiteral() (string, error) {
	t := p.next()
	if !t.quoted {
		return "", errors.New("expected a quoted password")
	}
	return t.text, nil
}

func (p *userSQLParser) privileges() ([]string, error) {
	if p.acceptWords("ALL") {
		p.acceptWords("PRIVILEGES")
		return []string{"*"}, nil
	}
	var actions []string
	for {
		t := p.next()
		priv := t.upper()
		if !grantablePrivileges[priv] {
			return nil, fmt.Errorf("unsupported privilege %q", t.text)
		}
		actions = append(actions, priv)
		if !p.acceptPunct(",") {
			return actions, nil
		}
	}
}

// target parses *, *.*, db.*, table or db.table and returns (database, table),
// where "" means wildcard (all databases / all tables).
func (p *userSQLParser) target() (string, string, error) {
	if p.acceptPunct("*") {
		if p.acceptPunct(".") && !p.acceptPunct("*") {
			return "", "", errors.New("expected *.* or a table name")
		}
		return "", "", nil
	}
	first := p.next()
	if first.text == "" {
		return "", "", errors.New("expected a table name")
	}
	if p.acceptPunct(".") {
		if p.acceptPunct("*") {
			return first.text, "", nil
		}
		second := p.next()
		if second.text == "" {
			return "", "", errors.New("expected a table name")
		}
		return first.text, second.text, nil
	}
	return "", first.text, nil
}
