package auth

import (
	"errors"
	"testing"
)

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

func TestSetPasswordReplaceVerifiesCurrentPassword(t *testing.T) {
	a := NewAuthenticator()
	a.Enable()
	if err := a.CreateUser("carol", "OldPass123!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// Wrong REPLACE password must fail and leave the existing password intact.
	st, err := ParseUserStatement("SET PASSWORD FOR 'carol' = 'NewPass456!' REPLACE 'WrongPass!'")
	if err != nil {
		t.Fatalf("ParseUserStatement: %v", err)
	}
	if err := a.ExecUserStatement(st); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials for wrong REPLACE, got %v", err)
	}
	if err := a.ValidateCredentials("carol", "OldPass123!"); err != nil {
		t.Fatalf("old password should still work after failed REPLACE: %v", err)
	}

	// Matching REPLACE password must succeed.
	st, err = ParseUserStatement("SET PASSWORD FOR 'carol' = 'NewPass456!' REPLACE 'OldPass123!'")
	if err != nil {
		t.Fatalf("ParseUserStatement: %v", err)
	}
	if err := a.ExecUserStatement(st); err != nil {
		t.Fatalf("expected matching REPLACE to succeed, got %v", err)
	}
	if err := a.ValidateCredentials("carol", "NewPass456!"); err != nil {
		t.Fatalf("new password should work after REPLACE: %v", err)
	}
}

func TestValidateCredentialsEnforcesLockout(t *testing.T) {
	a := NewAuthenticator()
	a.Enable()
	if err := a.CreateUser("dave", "DavePass123!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	for i := 0; i < 5; i++ {
		if err := a.ValidateCredentials("dave", "WrongPass!"); !errors.Is(err, ErrInvalidCredentials) {
			t.Fatalf("attempt %d: expected ErrInvalidCredentials, got %v", i+1, err)
		}
	}
	// 6th attempt must be rejected with lockout even with the right password.
	err := a.ValidateCredentials("dave", "DavePass123!")
	if err == nil || errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected lockout error after 5 failed ValidateCredentials, got %v", err)
	}
}
