package catalog

import (
	"sort"
)

// mysql.user. Installers check whether their database account exists with
// `SELECT user FROM mysql.user WHERE user = ? AND host = ?` before CREATE
// USER (OpenEMR stopped there: "Table 'cobaltdb.user' doesn't exist").
// The catalog serves the server's accounts, from the lister the server
// sets (SetAccountLister), as a read-only result with MySQL's leading
// columns; every account's host is '%' (CobaltDB accounts have no host).
// Authorization treats it as a table (query.RequiredTableAccess), so only
// administrators and global grants read it, as in MySQL.

const mysqlUserTable = "mysql.user"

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

func (c *Catalog) mysqlUserResult() *cteResultSet {
	rs := &cteResultSet{columns: []string{"Host", "User", "plugin", "account_locked", "password_expired"}}
	if l := c.accounts.Load(); l != nil && l.fn != nil {
		names := append([]string(nil), l.fn()...)
		sort.Strings(names)
		for _, n := range names {
			rs.rows = append(rs.rows, []interface{}{"%", n, "caching_sha2_password", "N", "N"})
		}
	}
	return rs
}
