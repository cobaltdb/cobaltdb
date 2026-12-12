package auth

import (
	"testing"
)

func TestMultiDBGrantDoesNotEscalateAcrossDatabases(t *testing.T) {
	a := NewAuthenticator()
	defer a.Stop()
	a.Enable()

	if err := a.CreateUser("alice", "Strong-Pass1!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	st, err := ParseUserStatement("GRANT SELECT ON tenant_a.* TO alice")
	if err != nil {
		t.Fatalf("ParseUserStatement: %v", err)
	}
	if err := a.ExecUserStatement(st); err != nil {
		t.Fatalf("ExecUserStatement: %v", err)
	}

	if !a.HasPermission("alice", "tenant_a", "orders", "SELECT") {
		t.Fatal("alice should have SELECT on tenant_a.orders")
	}
	if !a.HasPermission("alice", "TENANT_A", "orders", "SELECT") {
		t.Fatal("database grant matching should be case-insensitive")
	}
	if a.HasPermission("alice", "tenant_b", "orders", "SELECT") {
		t.Fatal("privilege escalation: tenant_a.* grant allowed SELECT on tenant_b.orders")
	}
	if a.HasPermission("alice", "", "orders", "SELECT") {
		t.Fatal("privilege escalation: tenant_a.* grant allowed SELECT with empty database")
	}

	if !a.HasAnyPrivilegeOnTableInDatabase("alice", "tenant_a", "orders") {
		t.Fatal("alice should see orders in tenant_a")
	}
	if !a.HasAnyPrivilegeOnTableInDatabase("alice", "TENANT_A", "orders") {
		t.Fatal("table visibility database match should be case-insensitive")
	}
	if a.HasAnyPrivilegeOnTableInDatabase("alice", "tenant_b", "orders") {
		t.Fatal("table visibility leak: tenant_a.* grant exposed tenant_b.orders")
	}
	if a.HasAnyPrivilegeOnTableInDatabase("alice", "", "orders") {
		t.Fatal("table visibility leak: tenant_a.* grant exposed orders with empty database")
	}
}

func TestSetUserPasswordInvalidatesActiveSessions(t *testing.T) {
	a := NewAuthenticator()
	defer a.Stop()
	a.Enable()

	if err := a.CreateUser("bob", "Old-Pass1!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	tok, err := a.Authenticate("bob", "Old-Pass1!")
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if _, err := a.ValidateToken(tok); err != nil {
		t.Fatalf("ValidateToken before reset: %v", err)
	}

	if err := a.SetUserPassword("bob", "New-Pass2!"); err != nil {
		t.Fatalf("SetUserPassword: %v", err)
	}
	if _, err := a.ValidateToken(tok); err == nil {
		t.Fatal("old session token remained valid after SetUserPassword")
	}
}
