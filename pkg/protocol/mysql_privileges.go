package protocol

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// adminPrivileges are the static privileges MySQL lists for an account
// with ALL PRIVILEGES ON *.* (information_schema.USER_PRIVILEGES).
var adminPrivileges = []string{
	"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "RELOAD", "SHUTDOWN", "PROCESS",
	"FILE", "REFERENCES", "INDEX", "ALTER", "SHOW DATABASES", "SUPER", "CREATE TEMPORARY TABLES",
	"LOCK TABLES", "EXECUTE", "REPLICATION SLAVE", "REPLICATION CLIENT", "CREATE VIEW", "SHOW VIEW",
	"CREATE ROUTINE", "ALTER ROUTINE", "CREATE USER", "EVENT", "TRIGGER", "CREATE TABLESPACE",
	"CREATE ROLE", "DROP ROLE",
}

// grantablePrivilegeNames are the privileges GRANT ALL gives a table or
// schema here (pkg/auth's grantable set).
var grantablePrivilegeNames = []string{"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER"}

// privilegeGrants lists the authenticator's accounts' privileges for
// information_schema (catalog.PrivilegeGrant): an administrator holds
// every static privilege on *.* with GRANT OPTION, other accounts USAGE
// plus their grants, on *.* (global), a schema, or a table.
func privilegeGrants(a *auth.Authenticator) []catalog.PrivilegeGrant {
	var out []catalog.PrivilegeGrant
	for _, name := range a.ListUsers() {
		user, err := a.GetUser(name)
		if err != nil {
			continue
		}
		if user.IsAdmin {
			for _, p := range adminPrivileges {
				out = append(out, catalog.PrivilegeGrant{User: name, Privilege: p, Grantable: true})
			}
			continue
		}
		out = append(out, catalog.PrivilegeGrant{User: name, Privilege: "USAGE"})
		for _, perm := range user.Permissions {
			schema, table := perm.Database, perm.Table
			if schema == "*" {
				schema = ""
			}
			if table == "*" {
				table = ""
			}
			for _, action := range perm.Actions {
				privs := []string{strings.ToUpper(action)}
				if action == "*" {
					privs = grantablePrivilegeNames
				}
				for _, p := range privs {
					out = append(out, catalog.PrivilegeGrant{User: name, Schema: schema, Table: table, Privilege: p})
				}
			}
		}
	}
	return out
}
