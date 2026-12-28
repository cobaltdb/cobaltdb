package auth

import "testing"

func TestBindCurrentUserCaseSensitive(t *testing.T) {
	st, err := ParseUserStatement("SET PASSWORD FOR 'alice' = 'NewPass123!'")
	if err != nil {
		t.Fatalf("ParseUserStatement: %v", err)
	}
	// Case-sensitive usernames: 'Alice' must NOT be treated as self for 'alice'.
	if st.BindCurrentUser("Alice") {
		t.Fatal("BindCurrentUser matched different-case username 'Alice' against 'alice'")
	}
	if !st.BindCurrentUser("alice") {
		t.Fatal("BindCurrentUser failed to match exact username 'alice'")
	}
}

func TestGrantRevokeDatabaseCaseInsensitiveConsistency(t *testing.T) {
	a := NewAuthenticator()
	a.Enable()
	if err := a.CreateUser("bob", "BobPass123!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if err := a.GrantPermission("bob", "AppDB", "orders", []string{"SELECT"}); err != nil {
		t.Fatalf("GrantPermission: %v", err)
	}
	if !a.HasPermission("bob", "appdb", "orders", "SELECT") {
		t.Fatal("expected HasPermission to match case-insensitively")
	}
	// Revoking with different database casing must actually revoke the grant.
	if err := a.RevokePermission("bob", "appdb", "orders", []string{"SELECT"}); err != nil {
		t.Fatalf("RevokePermission: %v", err)
	}
	if a.HasPermission("bob", "AppDB", "orders", "SELECT") {
		t.Fatal("permission remained active after RevokePermission with different database case")
	}
}
