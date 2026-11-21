package protocol

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

var showGrantsStatement = regexp.MustCompile(`(?is)^\s*SHOW\s+GRANTS(?:\s+FOR\s+(.+?))?\s*;?\s*$`)

var showCreateUserStatement = regexp.MustCompile(`(?is)^\s*SHOW\s+CREATE\s+USER\s+(.+?)\s*;?\s*$`)

// handleShowCreateUser answers SHOW CREATE USER from the server's
// accounts with MySQL's statement shape (admin tools and MySQL Shell's
// dump utilities ask for it; it was a parse error). The password hash is
// left out: accounts keep Argon2id hashes, which MySQL cannot load, and
// CobaltDB's CREATE USER takes IDENTIFIED BY 'password'. The rules are
// SHOW GRANTS': another account needs an administrator (1044), an unknown
// one is 1396. It reports false when the statement is not SHOW CREATE
// USER or the server runs without authentication.
func (c *MySQLClient) handleShowCreateUser(sql string) (bool, error) {
	m := showCreateUserStatement.FindStringSubmatch(sql)
	if m == nil {
		return false, nil
	}
	authenticator, enabled := c.server.authSnapshot()
	if !enabled || authenticator == nil {
		return false, nil
	}
	target := c.username
	if spec := strings.TrimSpace(m[1]); !currentUserSpec(spec) {
		target = grantAccountName(spec)
	}
	if !strings.EqualFold(target, c.username) {
		if me, err := authenticator.GetUser(c.username); err != nil || !me.IsAdmin {
			return true, c.sendErrorPacket(1044, fmt.Sprintf("Access denied for user '%s'@'%%' to database 'mysql'", c.username))
		}
	}
	user, err := authenticator.GetUser(target)
	if err != nil {
		return true, c.sendErrorPacket(1396, fmt.Sprintf("Operation SHOW CREATE USER failed for '%s'@'%%'", target))
	}
	plugin := c.server.authPlugin
	if plugin == "" {
		plugin = mysqlNativePassword
	}
	stmt := "CREATE USER `" + user.Username + "`@`%` IDENTIFIED WITH '" + plugin + "' REQUIRE NONE PASSWORD EXPIRE DEFAULT ACCOUNT UNLOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT PASSWORD REQUIRE CURRENT DEFAULT"
	return true, c.sendResultSetFromRows(engine.NewRows([]string{"CREATE USER for " + user.Username + "@%"}, [][]interface{}{{stmt}}))
}

// handleShowGrants answers SHOW GRANTS [FOR user] from the server's
// accounts, as MySQL does: the engine, which knows no accounts, answered
// every user with root's full privileges. Another account's grants need an
// administrator (MySQL: SELECT on the mysql schema, 1044); an unknown one is
// 1141. It reports false when the statement is not SHOW GRANTS or the
// server runs without authentication.
func (c *MySQLClient) handleShowGrants(sql string) (bool, error) {
	m := showGrantsStatement.FindStringSubmatch(sql)
	if m == nil {
		return false, nil
	}
	authenticator, enabled := c.server.authSnapshot()
	if !enabled || authenticator == nil {
		return false, nil
	}
	target := c.username
	if spec := strings.TrimSpace(m[1]); spec != "" && !currentUserSpec(spec) {
		target = grantAccountName(spec)
	}
	if !strings.EqualFold(target, c.username) {
		if me, err := authenticator.GetUser(c.username); err != nil || !me.IsAdmin {
			return true, c.sendErrorPacket(1044, fmt.Sprintf("Access denied for user '%s'@'%%' to database 'mysql'", c.username))
		}
	}
	user, err := authenticator.GetUser(target)
	if err != nil {
		return true, c.sendErrorPacket(1141, fmt.Sprintf("There is no such grant defined for user '%s' on host '%%'", target))
	}
	rows := make([][]interface{}, 0, 1+len(user.Permissions))
	for _, line := range grantLines(user, c.database) {
		rows = append(rows, []interface{}{line})
	}
	return true, c.sendResultSetFromRows(engine.NewRows([]string{"Grants for " + user.Username + "@%"}, rows))
}

// currentUserSpec reports FOR CURRENT_USER / CURRENT_USER().
func currentUserSpec(spec string) bool {
	s := strings.ToUpper(strings.ReplaceAll(spec, " ", ""))
	return s == "CURRENT_USER" || s == "CURRENT_USER()"
}

// grantAccountName is the user of 'name'@'host' (quotes and host dropped).
func grantAccountName(spec string) string {
	name := spec
	if i := strings.LastIndexByte(spec, '@'); i > 0 {
		name = spec[:i]
	}
	return strings.Trim(strings.TrimSpace(name), "'`\"")
}

// grantLines are MySQL's GRANT statements for user's privileges.
func grantLines(user *auth.User, database string) []string {
	account := "`" + user.Username + "`@`%`"
	if user.IsAdmin {
		return []string{"GRANT ALL PRIVILEGES ON *.* TO " + account + " WITH GRANT OPTION"}
	}
	lines := []string{"GRANT USAGE ON *.* TO " + account}
	for _, p := range user.Permissions {
		if len(p.Actions) == 0 {
			continue
		}
		privs := make([]string, 0, len(p.Actions))
		for _, a := range p.Actions {
			if a == "*" {
				privs = []string{"ALL PRIVILEGES"}
				break
			}
			privs = append(privs, strings.ToUpper(a))
		}
		target := "*.*"
		switch {
		case p.Table != "" && p.Table != "*":
			db := p.Database
			if db == "" {
				db = database
			}
			if db != "" {
				target = "`" + db + "`.`" + p.Table + "`"
			} else {
				target = "`" + p.Table + "`"
			}
		case p.Database != "" && p.Database != "*":
			target = "`" + p.Database + "`.*"
		}
		lines = append(lines, "GRANT "+strings.Join(privs, ", ")+" ON "+target+" TO "+account)
	}
	return lines
}
