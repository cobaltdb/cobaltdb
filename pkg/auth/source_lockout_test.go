package auth

import (
	"crypto/sha1" // #nosec G505 -- test implements mysql_native_password compatibility.
	"errors"
	"strings"
	"testing"
	"time"
)

// Lockout used to be keyed by username alone, so an unauthenticated client
// could lock the server's only admin account for everyone with five bad
// logins every five minutes. It is now keyed per client source.
func TestMySQLChallengeLockoutIsPerSource(t *testing.T) {
	a := NewAuthenticator()
	defer a.Stop()
	if err := a.CreateUser("admin", "StrongPass1", true); err != nil {
		t.Fatal(err)
	}
	scramble := []byte("01234567890123456789")
	valid := mysqlChallengeResponseForTest("StrongPass1", scramble)
	invalid := make([]byte, sha1.Size)

	const attacker, operator = "203.0.113.7", "198.51.100.2"
	for i := 0; i < maxLoginAttempts; i++ {
		if err := a.VerifyMySQLNativeChallengeFrom("admin", attacker, scramble, invalid); !errors.Is(err, ErrInvalidCredentials) {
			t.Fatalf("attacker failure %d error = %v", i+1, err)
		}
	}
	if err := a.VerifyMySQLNativeChallengeFrom("admin", attacker, scramble, valid); err == nil || !strings.Contains(err.Error(), "temporarily locked") {
		t.Fatalf("attacking source was not locked out: %v", err)
	}
	if err := a.VerifyMySQLNativeChallengeFrom("admin", operator, scramble, valid); err != nil {
		t.Fatalf("legitimate admin from another source was locked out: %v", err)
	}
}

func TestPasswordLockoutIsPerSource(t *testing.T) {
	if testing.Short() {
		t.Skip("failed password logins back off for several seconds")
	}
	a := NewAuthenticator()
	defer a.Stop()
	if err := a.CreateUser("admin", "StrongPass1", true); err != nil {
		t.Fatal(err)
	}
	const attacker, operator = "203.0.113.7", "198.51.100.2"
	for i := 0; i < maxLoginAttempts; i++ {
		if _, err := a.AuthenticateFrom("admin", "wrong-password", attacker); !errors.Is(err, ErrInvalidCredentials) {
			t.Fatalf("attacker failure %d error = %v", i+1, err)
		}
	}
	if _, err := a.AuthenticateFrom("admin", "StrongPass1", attacker); err == nil || !strings.Contains(err.Error(), "temporarily locked") {
		t.Fatalf("attacking source was not locked out: %v", err)
	}
	if _, err := a.AuthenticateFrom("admin", "StrongPass1", operator); err != nil {
		t.Fatalf("legitimate admin from another source was locked out: %v", err)
	}
}

// Each Argon2id hash allocates 64 MiB and runs before authentication, so the
// number in flight must be bounded or concurrent bogus logins exhaust memory.
func TestPasswordHashingConcurrencyIsBounded(t *testing.T) {
	for i := 0; i < maxConcurrentPasswordHashes; i++ {
		passwordHashSlots <- struct{}{}
	}
	released := false
	defer func() {
		if !released {
			for i := 0; i < maxConcurrentPasswordHashes; i++ {
				<-passwordHashSlots
			}
		}
	}()

	done := make(chan struct{})
	go func() {
		_ = hashPassword("password", "salt")
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("hashPassword ran while every hashing slot was taken")
	case <-time.After(100 * time.Millisecond):
	}

	for i := 0; i < maxConcurrentPasswordHashes; i++ {
		<-passwordHashSlots
	}
	released = true
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("hashPassword did not run after a slot was freed")
	}
}
