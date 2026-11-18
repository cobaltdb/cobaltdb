package catalog

import (
	"sort"
	"strings"
)

// mysql.user. Installers check whether their database account exists with
// `SELECT user FROM mysql.user WHERE user = ? AND host = ?` before CREATE
// USER (OpenEMR stopped there: "Table 'cobaltdb.user' doesn't exist").
// The catalog serves the server's accounts, from the lister the server
// sets (SetAccountLister), as a read-only result with MySQL's leading
// columns; every account's host is '%' (CobaltDB accounts have no host).
// Authorization treats it as a table (query.RequiredTableAccess), so only
// administrators and global grants read it, as in MySQL.

// accountLister lists the server's account names.
type accountLister struct {
	fn func() []string
}

// SetAccountLister sets the source of mysql.user's rows.
func (c *Catalog) SetAccountLister(fn func() []string) {
	c.accounts.Store(&accountLister{fn: fn})
}

// AccountLister returns the source SetAccountLister set, or nil.
func (c *Catalog) AccountLister() func() []string {
	if l := c.accounts.Load(); l != nil {
		return l.fn
	}
	return nil
}

// mysqlPrivilegeColumns are the Y/N privilege columns of mysql.user and
// mysql.db with the privilege each stands for.
var mysqlPrivilegeColumns = []struct{ column, privilege string }{
	{"Select_priv", "SELECT"}, {"Insert_priv", "INSERT"}, {"Update_priv", "UPDATE"}, {"Delete_priv", "DELETE"},
	{"Create_priv", "CREATE"}, {"Drop_priv", "DROP"}, {"Grant_priv", "GRANT OPTION"},
	{"References_priv", "REFERENCES"}, {"Index_priv", "INDEX"}, {"Alter_priv", "ALTER"},
	{"Create_tmp_table_priv", "CREATE TEMPORARY TABLES"}, {"Lock_tables_priv", "LOCK TABLES"},
	{"Create_view_priv", "CREATE VIEW"}, {"Show_view_priv", "SHOW VIEW"},
	{"Create_routine_priv", "CREATE ROUTINE"}, {"Alter_routine_priv", "ALTER ROUTINE"},
	{"Execute_priv", "EXECUTE"}, {"Event_priv", "EVENT"}, {"Trigger_priv", "TRIGGER"},
}

// mysqlUserOnlyPrivilegeColumns are mysql.user's global-only columns.
var mysqlUserOnlyPrivilegeColumns = []struct{ column, privilege string }{
	{"Reload_priv", "RELOAD"}, {"Shutdown_priv", "SHUTDOWN"}, {"Process_priv", "PROCESS"},
	{"File_priv", "FILE"}, {"Show_db_priv", "SHOW DATABASES"}, {"Super_priv", "SUPER"},
	{"Repl_slave_priv", "REPLICATION SLAVE"}, {"Repl_client_priv", "REPLICATION CLIENT"},
	{"Create_user_priv", "CREATE USER"}, {"Create_tablespace_priv", "CREATE TABLESPACE"},
	{"Create_role_priv", "CREATE ROLE"}, {"Drop_role_priv", "DROP ROLE"},
}

// privilegeSet collects the privileges of one (user, schema) scope.
func privilegeSet(grants []PrivilegeGrant, user, schema string) (map[string]bool, bool) {
	set := map[string]bool{}
	grantable := false
	for _, g := range grants {
		if g.User == user && g.Schema == schema && g.Table == "" {
			set[g.Privilege] = true
			grantable = grantable || g.Grantable
		}
	}
	if grantable {
		set["GRANT OPTION"] = true
	}
	return set, len(set) > 0
}

func yn(b bool) string {
	if b {
		return "Y"
	}
	return "N"
}

// mysqlSystemTableResult serves mysql.user, mysql.db, mysql.tables_priv
// and the (empty) column and routine privilege tables.
func (c *Catalog) mysqlSystemTableResult(name string) *cteResultSet {
	var grants []PrivilegeGrant
	if l := c.privileges.Load(); l != nil && l.fn != nil {
		grants = l.fn()
	}
	switch strings.TrimPrefix(name, "mysql.") {
	case "db":
		rs := &cteResultSet{columns: []string{"Host", "Db", "User"}}
		for _, pc := range mysqlPrivilegeColumns {
			rs.columns = append(rs.columns, pc.column)
		}
		type scope struct{ user, schema string }
		seen := map[scope]bool{}
		var scopes []scope
		for _, g := range grants {
			sc := scope{g.User, g.Schema}
			if g.Schema != "" && g.Table == "" && !seen[sc] {
				seen[sc] = true
				scopes = append(scopes, sc)
			}
		}
		sort.Slice(scopes, func(i, j int) bool {
			if scopes[i].user != scopes[j].user {
				return scopes[i].user < scopes[j].user
			}
			return scopes[i].schema < scopes[j].schema
		})
		for _, sc := range scopes {
			set, _ := privilegeSet(grants, sc.user, sc.schema)
			row := []interface{}{"%", sc.schema, sc.user}
			for _, pc := range mysqlPrivilegeColumns {
				row = append(row, yn(set[pc.privilege]))
			}
			rs.rows = append(rs.rows, row)
		}
		return rs
	case "tables_priv":
		rs := &cteResultSet{columns: []string{"Host", "Db", "User", "Table_name", "Grantor", "Timestamp", "Table_priv", "Column_priv"}}
		type scope struct{ user, schema, table string }
		privs := map[scope][]string{}
		var scopes []scope
		for _, g := range grants {
			if g.Table == "" {
				continue
			}
			schema := g.Schema
			if schema == "" {
				schema = c.currentSchemaName()
			}
			sc := scope{g.User, schema, g.Table}
			if _, ok := privs[sc]; !ok {
				scopes = append(scopes, sc)
			}
			p := strings.ToUpper(g.Privilege[:1]) + strings.ToLower(g.Privilege[1:])
			privs[sc] = append(privs[sc], p)
		}
		for _, sc := range scopes {
			rs.rows = append(rs.rows, []interface{}{"%", sc.schema, sc.user, sc.table, "", nil, strings.Join(privs[sc], ","), ""})
		}
		return rs
	case "columns_priv":
		return &cteResultSet{columns: []string{"Host", "Db", "User", "Table_name", "Column_name", "Timestamp", "Column_priv"}}
	case "procs_priv":
		return &cteResultSet{columns: []string{"Host", "Db", "User", "Routine_name", "Routine_type", "Grantor", "Proc_priv", "Timestamp"}}
	}
	return c.mysqlUserResult(grants)
}

func (c *Catalog) mysqlUserResult(grants []PrivilegeGrant) *cteResultSet {
	rs := &cteResultSet{columns: []string{"Host", "User"}}
	for _, pc := range mysqlPrivilegeColumns {
		rs.columns = append(rs.columns, pc.column)
	}
	for _, pc := range mysqlUserOnlyPrivilegeColumns {
		rs.columns = append(rs.columns, pc.column)
	}
	rs.columns = append(rs.columns, "plugin", "account_locked", "password_expired")
	if l := c.accounts.Load(); l != nil && l.fn != nil {
		names := append([]string(nil), l.fn()...)
		sort.Strings(names)
		for _, n := range names {
			set, _ := privilegeSet(grants, n, "")
			row := []interface{}{"%", n}
			for _, pc := range mysqlPrivilegeColumns {
				row = append(row, yn(set[pc.privilege]))
			}
			for _, pc := range mysqlUserOnlyPrivilegeColumns {
				row = append(row, yn(set[pc.privilege]))
			}
			rs.rows = append(rs.rows, append(row, "caching_sha2_password", "N", "N"))
		}
	}
	return rs
}
