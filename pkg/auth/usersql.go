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
//	DROP USER [IF EXISTS] name [, name ...]
//	RENAME USER name TO new_name [, name TO new_name ...]
//	ALTER USER name IDENTIFIED BY 'password'
//	GRANT priv [, priv ...] | ALL [PRIVILEGES] ON target TO name
//	REVOKE priv [, priv ...] | ALL [PRIVILEGES] ON target FROM name
//
// name may be bare, quoted, or MySQL's 'user'@'host' (the host is ignored).
// target is *, *.*, db.* (all tables) or table / db.table (one table).
// Privileges are SELECT, INSERT, UPDATE, DELETE, CREATE, DROP and ALTER.

// UserStatement is a parsed user-management statement.
type UserStatement struct {
	Kind     string // CREATE USER, DROP USER, RENAME USER, ALTER USER, GRANT, REVOKE
	Username string
	// Usernames are every account a DROP USER names (Username is the
	// first), and RENAME USER's old names; NewUsernames are RENAME USER's
	// new names. Hosts holds each name's host as written ("%" when
	// none), for MySQL's messages.
	Usernames    []string
	Hosts        []string
	NewUsernames []string
	// Notes are MySQL's notes the statement left (IF [NOT] EXISTS of an
	// account that exists or does not: 3163, 3162), set by
	// ExecUserStatement as code and message.
	Notes              []UserNote
	Password           string
	ReplacePassword    string
	HasReplacePassword bool
	Admin              bool
	IfExists           bool
	IfNotExists        bool
	Database           string // "" = all databases
	Table              string // "" = all tables
	Actions            []string
}

// UserNote is a note a user-management statement leaves.
type UserNote struct {
	Code    int
	Message string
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
	case "CREATE", "DROP", "ALTER", "RENAME":
		return len(toks) > 1 && toks[1].upper() == "USER"
	case "SET":
		return len(toks) > 1 && toks[1].upper() == "PASSWORD"
	}
	return false
}

// ErrNoMatchingUser is MySQL's 1133, SET PASSWORD FOR an unknown account.
var ErrNoMatchingUser = errors.New("Can't find any matching row in the user table") //nolint:staticcheck // MySQL's message (1133)

// BindCurrentUser names the session's account in a SET PASSWORD without
// FOR, and reports whether the statement changes only that account's
// password, which MySQL lets any user do.
func (st *UserStatement) BindCurrentUser(name string) bool {
	if st.Kind != "SET PASSWORD" {
		return false
	}
	if st.Username == "" {
		st.Username = name
		st.Usernames = []string{name}
		st.Hosts = []string{"%"}
	}
	// Authenticator usernames are case-sensitive, so self-service password
	// changes must match the authenticated username exactly.
	return st.Username == name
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
		if err = p.account(st); err != nil {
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
		for {
			if err = p.account(st); err != nil {
				return nil, err
			}
			if !p.acceptPunct(",") {
				break
			}
		}
	case "RENAME":
		p.next() // USER
		st.Kind = "RENAME USER"
		for {
			if err = p.account(st); err != nil {
				return nil, err
			}
			if !p.acceptWords("TO") {
				return nil, errors.New("RENAME USER requires TO <user>")
			}
			name, _, err := p.userNameHost()
			if err != nil {
				return nil, err
			}
			st.NewUsernames = append(st.NewUsernames, name)
			if !p.acceptPunct(",") {
				break
			}
		}
	case "ALTER":
		p.next() // USER
		st.Kind = "ALTER USER"
		if err = p.account(st); err != nil {
			return nil, err
		}
		if !p.acceptWords("IDENTIFIED", "BY") {
			return nil, errors.New("ALTER USER supports only IDENTIFIED BY 'password'")
		}
		if st.Password, err = p.stringLiteral(); err != nil {
			return nil, err
		}
	case "SET":
		// SET PASSWORD [FOR user] = 'password' [REPLACE 'current']
		// [RETAIN CURRENT PASSWORD]
		p.next() // PASSWORD
		st.Kind = "SET PASSWORD"
		if p.acceptWords("FOR") {
			if err = p.account(st); err != nil {
				return nil, err
			}
		}
		if p.acceptWords("TO", "RANDOM") {
			return nil, errors.New("SET PASSWORD ... TO RANDOM is not supported")
		}
		if !p.acceptPunct("=") {
			return nil, errors.New("SET PASSWORD requires = 'password'")
		}
		if st.Password, err = p.stringLiteral(); err != nil {
			return nil, err
		}
		if p.acceptWords("REPLACE") {
			if st.ReplacePassword, err = p.stringLiteral(); err != nil {
				return nil, err
			}
			st.HasReplacePassword = true
		}
		p.acceptWords("RETAIN", "CURRENT", "PASSWORD")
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
		if err = p.account(st); err != nil {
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
	st.Notes = nil
	switch st.Kind {
	case "CREATE USER":
		err := a.CreateUser(st.Username, st.Password, st.Admin)
		if errors.Is(err, ErrUserExists) {
			if st.IfNotExists {
				st.Notes = append(st.Notes, UserNote{3163, "Authorization ID " + st.accountText(0) + " already exists."})
				return nil
			}
			return st.operationFailed([]int{0})
		}
		return err
	case "DROP USER":
		// Atomic, as in MySQL: every account must exist (IF EXISTS skips
		// the missing ones with a note).
		var missing []int
		for i, name := range st.Usernames {
			if _, err := a.GetUser(name); err != nil {
				missing = append(missing, i)
			}
		}
		if len(missing) > 0 && !st.IfExists {
			return st.operationFailed(missing)
		}
		for _, i := range missing {
			st.Notes = append(st.Notes, UserNote{3162, "Authorization ID " + st.accountText(i) + " does not exist."})
		}
		for i, name := range st.Usernames {
			if containsInt(missing, i) {
				continue
			}
			if err := a.DeleteUser(name); err != nil && !errors.Is(err, ErrUserNotFound) {
				return err
			}
		}
		return nil
	case "RENAME USER":
		var failed []int
		for i, name := range st.Usernames {
			if _, err := a.GetUser(name); err != nil {
				failed = append(failed, i)
			} else if _, err := a.GetUser(st.NewUsernames[i]); err == nil && !strings.EqualFold(name, st.NewUsernames[i]) {
				failed = append(failed, i)
			}
		}
		if len(failed) > 0 {
			return st.operationFailed(failed)
		}
		for i, name := range st.Usernames {
			if err := a.RenameUser(name, st.NewUsernames[i]); err != nil {
				return err
			}
		}
		return nil
	case "ALTER USER":
		err := a.SetUserPassword(st.Username, st.Password)
		if errors.Is(err, ErrUserNotFound) {
			return st.operationFailed([]int{0})
		}
		return err
	case "SET PASSWORD":
		var err error
		if st.HasReplacePassword {
			err = a.ChangePassword(st.Username, st.ReplacePassword, st.Password)
		} else {
			err = a.SetUserPassword(st.Username, st.Password)
		}
		if errors.Is(err, ErrUserNotFound) {
			return ErrNoMatchingUser
		}
		return err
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
		case c == ',' || c == '.' || c == '*' || c == '@' || c == ';' || c == '=':
			toks = append(toks, userToken{text: string(c)})
			i++
		default:
			j := i
			for j < len(sql) && !strings.ContainsRune(" \t\n\r'\"`,.*@;=", rune(sql[j])) {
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

// userNameHost reads name[@host]; host is "%" when not given (accounts
// are not host-scoped here: it only words messages).
func (p *userSQLParser) userNameHost() (string, string, error) {
	t := p.next()
	if t.text == "" || (!t.quoted && strings.ContainsAny(t.text, ",.*@;")) {
		return "", "", errors.New("expected a user name")
	}
	host := "%"
	if p.acceptPunct("@") {
		host = p.next().text
	}
	if err := validateUsername(t.text); err != nil {
		return "", "", err
	}
	return t.text, host, nil
}

// account reads an account into st: Username (the first), Usernames and
// Hosts.
func (p *userSQLParser) account(st *UserStatement) error {
	name, host, err := p.userNameHost()
	if err != nil {
		return err
	}
	if st.Username == "" {
		st.Username = name
	}
	st.Usernames = append(st.Usernames, name)
	st.Hosts = append(st.Hosts, host)
	return nil
}

// AuditTarget names the accounts a statement changes, for the audit log
// (RENAME USER as old->new).
func (st *UserStatement) AuditTarget() string {
	if len(st.Usernames) <= 1 && len(st.NewUsernames) == 0 {
		return st.Username
	}
	parts := make([]string, len(st.Usernames))
	for i, name := range st.Usernames {
		parts[i] = name
		if i < len(st.NewUsernames) {
			parts[i] += "->" + st.NewUsernames[i]
		}
	}
	return strings.Join(parts, ",")
}

// accountText is account i as MySQL quotes it: 'name'@'host'.
func (st *UserStatement) accountText(i int) string {
	host := "%"
	if i < len(st.Hosts) {
		host = st.Hosts[i]
	}
	name := st.Username
	if i < len(st.Usernames) {
		name = st.Usernames[i]
	}
	return "'" + name + "'@'" + host + "'"
}

// operationFailed is MySQL's 1396 naming the accounts failed.
func (st *UserStatement) operationFailed(failed []int) error {
	names := make([]string, len(failed))
	for i, f := range failed {
		names[i] = st.accountText(f)
	}
	return fmt.Errorf("Operation %s failed for %s", st.Kind, strings.Join(names, ",")) //nolint:staticcheck // MySQL's message (1396)
}

func containsInt(list []int, v int) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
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
