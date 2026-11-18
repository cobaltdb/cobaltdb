package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestInformationSchemaPrivilegeTables pins information_schema's
// USER_PRIVILEGES, SCHEMA_PRIVILEGES, TABLE_PRIVILEGES and
// COLUMN_PRIVILEGES (they were unknown tables, which administration tools
// query): rows come from the server's privilege source, and a session
// user without CREATE USER sees only its own, as in MySQL.
func TestInformationSchemaPrivilegeTables(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetPrivilegeLister(func() []catalog.PrivilegeGrant {
		return []catalog.PrivilegeGrant{
			{User: "root", Privilege: "SELECT", Grantable: true},
			{User: "root", Privilege: "CREATE USER", Grantable: true},
			{User: "bob", Privilege: "USAGE"},
			{User: "bob", Schema: "shop", Privilege: "SELECT"},
			{User: "bob", Table: "orders", Privilege: "INSERT"},
		}
	})
	ctx := context.Background()
	if got := rowsToStr(t, db, ctx, "SELECT GRANTEE, TABLE_CATALOG, PRIVILEGE_TYPE, IS_GRANTABLE FROM information_schema.USER_PRIVILEGES"); got != "'bob'@'%'|def|USAGE|NO;'root'@'%'|def|SELECT|YES;'root'@'%'|def|CREATE USER|YES" {
		t.Errorf("USER_PRIVILEGES = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT GRANTEE, TABLE_SCHEMA, PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES"); got != "'bob'@'%'|shop|SELECT" {
		t.Errorf("SCHEMA_PRIVILEGES = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT GRANTEE, TABLE_NAME, PRIVILEGE_TYPE FROM information_schema.TABLE_PRIVILEGES"); got != "'bob'@'%'|orders|INSERT" {
		t.Errorf("TABLE_PRIVILEGES = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.COLUMN_PRIVILEGES"); got != "0" {
		t.Errorf("COLUMN_PRIVILEGES = %s", got)
	}
	bob := engine.NewSession()
	bob.SetSystemVariable("current_user", "bob@%")
	bctx := engine.WithSession(ctx, bob)
	if got := rowsToStr(t, db, bctx, "SELECT GRANTEE, PRIVILEGE_TYPE FROM information_schema.USER_PRIVILEGES"); got != "'bob'@'%'|USAGE" {
		t.Errorf("bob's USER_PRIVILEGES = %s", got)
	}
	root := engine.NewSession()
	root.SetSystemVariable("current_user", "root@%")
	if got := rowsToStr(t, db, engine.WithSession(ctx, root), "SELECT COUNT(*) FROM information_schema.USER_PRIVILEGES"); got != "3" {
		t.Errorf("root sees %s rows, want 3", got)
	}
}

// TestMySQLPrivilegeSystemTables pins mysql.user's privilege columns and
// the mysql.db, mysql.tables_priv, mysql.columns_priv and mysql.procs_priv
// tables phpMyAdmin's user pages read (only mysql.user existed).
func TestMySQLPrivilegeSystemTables(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetAccountLister(func() []string { return []string{"root", "bob"} })
	db.SetPrivilegeLister(func() []catalog.PrivilegeGrant {
		return []catalog.PrivilegeGrant{
			{User: "root", Privilege: "SELECT", Grantable: true},
			{User: "root", Privilege: "SUPER", Grantable: true},
			{User: "bob", Privilege: "USAGE"},
			{User: "bob", Schema: "shop", Privilege: "SELECT"},
			{User: "bob", Schema: "shop", Privilege: "UPDATE"},
			{User: "bob", Schema: "shop", Table: "orders", Privilege: "INSERT"},
			{User: "bob", Schema: "shop", Table: "orders", Privilege: "DELETE"},
		}
	})
	ctx := context.Background()
	if got := rowsToStr(t, db, ctx, "SELECT Host, User, Select_priv, Grant_priv, Super_priv, plugin FROM mysql.user"); got != "%|bob|N|N|N|caching_sha2_password;%|root|Y|Y|Y|caching_sha2_password" {
		t.Errorf("mysql.user = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT Db, User, Select_priv, Update_priv, Insert_priv FROM mysql.db"); got != "shop|bob|Y|Y|N" {
		t.Errorf("mysql.db = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT Db, User, Table_name, Table_priv FROM mysql.tables_priv"); got != "shop|bob|orders|Insert,Delete" {
		t.Errorf("mysql.tables_priv = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM mysql.columns_priv JOIN mysql.procs_priv"); got != "0" {
		t.Errorf("column/routine privileges = %s", got)
	}
}
