package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"time"
)

// MySQL caching_sha2_password (the default authentication plugin of MySQL 8
// and the only built-in one left in MySQL 9 clients).
//
// The client answers the server's 20-byte nonce with
// SHA256(password) XOR SHA256(SHA256(SHA256(password)) || nonce). The server
// can check that only knowing SHA256(SHA256(password)), which it learns from
// a successful full authentication (the cleartext password over TLS, or
// RSA-encrypted) and keeps in memory, as MySQL does. Users are stored with
// Argon2id hashes, so the first login of each user after a restart is a
// full authentication.

// sha2CacheEntry is a cached SHA256(SHA256(password)) and the Argon2 hash it
// was derived for, so a password change invalidates it.
type sha2CacheEntry struct {
	digest       []byte
	passwordHash string
}

// ErrFullAuthRequired reports that the fast caching_sha2_password check
// cannot decide (no cached digest): the client must send the password.
var ErrFullAuthRequired = errors.New("caching_sha2_password: full authentication required")

// VerifyCachingSHA2FastFrom checks a caching_sha2_password scramble against
// the cached digest. It returns ErrFullAuthRequired when there is no usable
// cached digest (unknown user, first login, changed password), nil on
// success and ErrInvalidCredentials (counted toward lockout) on a mismatch.
func (a *Authenticator) VerifyCachingSHA2FastFrom(username, source string, nonce, response []byte) error {
	err := a.verifyCachingSHA2Fast(username, source, nonce, response)
	if !errors.Is(err, ErrFullAuthRequired) {
		a.reportAuth("caching_sha2_password", username, source, err)
	}
	return err
}

func (a *Authenticator) verifyCachingSHA2Fast(username, source string, nonce, response []byte) error {
	if username == "" || len(username) > maxUsernameBytes {
		return ErrInvalidCredentials
	}
	key := failedAttemptKey(username, source)
	if a.lockedOut(key) {
		return fmt.Errorf("account temporarily locked due to too many failed attempts")
	}
	a.mu.RLock()
	user, exists := a.users[username]
	entry, cached := a.sha2Cache[username]
	a.mu.RUnlock()
	if !exists || !cached || entry.passwordHash != user.PasswordHash || len(response) != sha256.Size {
		return ErrFullAuthRequired
	}
	if !verifyCachingSHA2Scramble(entry.digest, nonce, response) {
		a.recordFailedAttempt(key)
		return ErrInvalidCredentials
	}
	a.loginSucceeded(username, key)
	return nil
}

// VerifyCachingSHA2FullFrom checks the cleartext password a client sent for
// caching_sha2_password full authentication (Argon2id, with lockout
// accounting) and caches its digest for later fast authentication.
func (a *Authenticator) VerifyCachingSHA2FullFrom(username, source, password string) error {
	err := a.verifyCachingSHA2Full(username, source, password)
	a.reportAuth("caching_sha2_password", username, source, err)
	return err
}

func (a *Authenticator) verifyCachingSHA2Full(username, source, password string) error {
	if username == "" || len(username) > maxUsernameBytes {
		return ErrInvalidCredentials
	}
	key := failedAttemptKey(username, source)
	if a.lockedOut(key) {
		return fmt.Errorf("account temporarily locked due to too many failed attempts")
	}
	if err := validateCredentialInput(username, password); err != nil {
		// Includes an undecryptable answer (empty password): a failed attempt.
		sleepFailedAttempt(a.recordFailedAttempt(key))
		return ErrInvalidCredentials
	}
	a.mu.RLock()
	user, exists := a.users[username]
	var salt, stored string
	if exists {
		salt, stored = user.Salt, user.PasswordHash
	}
	a.mu.RUnlock()
	if !exists {
		_ = passwordHasher(password, authDecoySalt) // same cost as a wrong password
		sleepFailedAttempt(a.recordFailedAttempt(key))
		return ErrInvalidCredentials
	}
	if subtle.ConstantTimeCompare([]byte(passwordHasher(password, salt)), []byte(stored)) != 1 {
		sleepFailedAttempt(a.recordFailedAttempt(key))
		return ErrInvalidCredentials
	}
	first := sha256.Sum256([]byte(password))
	digest := sha256.Sum256(first[:])
	a.mu.Lock()
	if user, ok := a.users[username]; ok && user.PasswordHash == stored {
		if a.sha2Cache == nil {
			a.sha2Cache = make(map[string]sha2CacheEntry)
		}
		a.sha2Cache[username] = sha2CacheEntry{digest: digest[:], passwordHash: stored}
	}
	a.mu.Unlock()
	a.loginSucceeded(username, key)
	return nil
}

func (a *Authenticator) lockedOut(key string) bool {
	a.failedMu.RLock()
	defer a.failedMu.RUnlock()
	attempt := a.failedAttempts[key]
	return attempt != nil && time.Now().Before(attempt.lockUntil)
}

func (a *Authenticator) loginSucceeded(username, key string) {
	a.mu.Lock()
	if user, ok := a.users[username]; ok {
		user.LastLogin = time.Now()
	}
	a.mu.Unlock()
	a.failedMu.Lock()
	delete(a.failedAttempts, key)
	a.failedMu.Unlock()
}

// verifyCachingSHA2Scramble checks response = SHA256(p) XOR
// SHA256(digest || nonce) where digest = SHA256(SHA256(p)).
func verifyCachingSHA2Scramble(digest, nonce, response []byte) bool {
	h := sha256.New()
	_, _ = h.Write(digest)
	_, _ = h.Write(nonce)
	mask := h.Sum(nil)
	candidate := make([]byte, sha256.Size)
	for i := range candidate {
		candidate[i] = response[i] ^ mask[i]
	}
	check := sha256.Sum256(candidate)
	return subtle.ConstantTimeCompare(check[:], digest) == 1
}
