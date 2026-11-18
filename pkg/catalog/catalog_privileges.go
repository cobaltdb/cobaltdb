package catalog

import (
	"sort"
	"strings"
)

// information_schema's privilege tables (USER_PRIVILEGES,
// SCHEMA_PRIVILEGES, TABLE_PRIVILEGES, COLUMN_PRIVILEGES) list the grants
// of the server's accounts, which the server supplies with
// SetPrivilegeLister (the engine knows no accounts). Administration tools
// (phpMyAdmin, DBeaver, Navicat) read them; they were unknown tables.

// PrivilegeGrant is one privilege of an account: global when Schema and
// Table are empty, on a schema when only Table is empty, else on a table
// (Schema empty: the session's database).
type PrivilegeGrant struct {
	User      string
	Schema    string
	Table     string
	Privilege string
	Grantable bool
}

type privilegeLister struct{ fn func() []PrivilegeGrant }

// SetPrivilegeLister sets the source of the privilege tables' rows.
func (c *Catalog) SetPrivilegeLister(fn func() []PrivilegeGrant) {
	c.privileges.Store(&privilegeLister{fn: fn})
}

// PrivilegeLister returns the source SetPrivilegeLister set, or nil.
func (c *Catalog) PrivilegeLister() func() []PrivilegeGrant {
	if l := c.privileges.Load(); l != nil {
		return l.fn
	}
	return nil
}

// visiblePrivilegeGrants are the grants the session's user may read:
// all of them for an account that may create users (MySQL: a user with
// access to the mysql schema), else the user's own; all without a
// session user (embedded use).
func (c *Catalog) visiblePrivilegeGrants() []PrivilegeGrant {
	l := c.privileges.Load()
	if l == nil || l.fn == nil {
		return nil
	}
	grants := l.fn()
	current := ""
	if v, ok := boundSessionValue("current_user"); ok && v != nil {
		current, _ = toString(v)
		current = strings.TrimSuffix(current, "@%")
	}
	if current == "" {
		return grants
	}
	for _, g := range grants {
		if g.User == current && g.Schema == "" && g.Table == "" && g.Privilege == "CREATE USER" {
			return grants
		}
	}
	var own []PrivilegeGrant
	for _, g := range grants {
		if g.User == current {
			own = append(own, g)
		}
	}
	return own
}

// privilegeGrantee is GRANTEE's text: 'user'@'%'.
func privilegeGrantee(user string) string {
	return "'" + strings.ReplaceAll(user, "'", "''") + "'@'%'"
}

func yesNo(b bool) string {
	if b {
		return "YES"
	}
	return "NO"
}

// privilegeTableResult builds one of the privilege tables; schema is the
// session's database (for table grants that name none).
func (c *Catalog) privilegeTableResult(table, schema string) *cteResultSet {
	rs := &cteResultSet{}
	grants := c.visiblePrivilegeGrants()
	sort.SliceStable(grants, func(i, j int) bool {
		a, b := grants[i], grants[j]
		if a.User != b.User {
			return a.User < b.User
		}
		if a.Schema != b.Schema {
			return a.Schema < b.Schema
		}
		return a.Table < b.Table
	})
	switch table {
	case "user_privileges":
		rs.columns = []string{"GRANTEE", "TABLE_CATALOG", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
		for _, g := range grants {
			if g.Schema == "" && g.Table == "" {
				rs.rows = append(rs.rows, []interface{}{privilegeGrantee(g.User), informationSchemaCatalog, g.Privilege, yesNo(g.Grantable)})
			}
		}
	case "schema_privileges":
		rs.columns = []string{"GRANTEE", "TABLE_CATALOG", "TABLE_SCHEMA", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
		for _, g := range grants {
			if g.Schema != "" && g.Table == "" {
				rs.rows = append(rs.rows, []interface{}{privilegeGrantee(g.User), informationSchemaCatalog, g.Schema, g.Privilege, yesNo(g.Grantable)})
			}
		}
	case "table_privileges":
		rs.columns = []string{"GRANTEE", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
		for _, g := range grants {
			if g.Table != "" {
				s := g.Schema
				if s == "" {
					s = schema
				}
				rs.rows = append(rs.rows, []interface{}{privilegeGrantee(g.User), informationSchemaCatalog, s, g.Table, g.Privilege, yesNo(g.Grantable)})
			}
		}
	case "column_privileges":
		// Column grants do not exist here.
		rs.columns = []string{"GRANTEE", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
	}
	return rs
}
