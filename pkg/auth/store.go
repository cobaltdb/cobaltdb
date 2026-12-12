package auth

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// User store persistence.
//
// Users and grants used to live only in memory: the standalone server knew a
// single admin created at startup and had no way to keep another account
// across a restart (S4). With a store path, every change to users or grants
// is written atomically to a 0600 JSON file holding the password hashes
// (Argon2id and the MySQL native hash), never the passwords.

const userStoreVersion = 1

type userStoreFile struct {
	Version int     `json:"version"`
	Users   []*User `json:"users"`
}

// OpenUserStore makes path the authenticator's persistent user store. An
// existing store replaces the in-memory users; a missing one starts empty
// and is created on the first change. It reports whether a store was loaded.
func (a *Authenticator) OpenUserStore(path string) (bool, error) {
	if path == "" {
		return false, errors.New("user store path is empty")
	}
	path = filepath.Clean(path)
	data, err := os.ReadFile(path) // #nosec G304 -- operator-configured store path under the data directory.
	if err != nil && !os.IsNotExist(err) {
		return false, fmt.Errorf("read user store: %w", err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.storePath = path
	if os.IsNotExist(err) {
		return false, nil
	}
	var f userStoreFile
	if err := json.Unmarshal(data, &f); err != nil {
		return false, fmt.Errorf("decode user store %s: %w", path, err)
	}
	if f.Version != userStoreVersion {
		return false, fmt.Errorf("user store %s has unsupported version %d", path, f.Version)
	}
	users := make(map[string]*User, len(f.Users))
	for _, u := range f.Users {
		if u == nil || validateUsername(u.Username) != nil || u.PasswordHash == "" || u.Salt == "" {
			return false, fmt.Errorf("user store %s holds an invalid user record", path)
		}
		if u.Permissions == nil {
			u.Permissions = make([]Permission, 0)
		}
		users[u.Username] = u
	}
	a.users = users
	return true, nil
}

// persistLocked writes the users to the store, if one is configured.
// Callers hold a.mu.
func (a *Authenticator) persistLocked() error {
	if a.storePath == "" {
		return nil
	}
	f := userStoreFile{Version: userStoreVersion, Users: make([]*User, 0, len(a.users))}
	for _, u := range a.users {
		f.Users = append(f.Users, u)
	}
	sort.Slice(f.Users, func(i, j int) bool { return f.Users[i].Username < f.Users[j].Username })
	data, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return fmt.Errorf("encode user store: %w", err)
	}
	if err := writeFileAtomic(a.storePath, data); err != nil {
		return fmt.Errorf("write user store: %w", err)
	}
	return nil
}

// writeFileAtomic writes data to path through a synced temporary file and a
// rename, then syncs the directory, so a crash leaves the old or the new file.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".users-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		cleanup()
		return err
	}
	d, err := os.Open(dir) // #nosec G304 -- directory of the operator-configured store path.
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// SetUserPassword replaces a user's password without the old one (an
// administrator's ALTER USER ... IDENTIFIED BY).
func (a *Authenticator) SetUserPassword(username, newPassword string) error {
	if err := validateUsername(username); err != nil {
		return err
	}
	if err := validatePasswordRequired(newPassword); err != nil {
		return err
	}
	a.mu.RLock()
	enforce := a.enforcePasswordPolicy
	a.mu.RUnlock()
	if enforce {
		if err := validatePasswordStrength(newPassword); err != nil {
			return err
		}
	}
	salt, err := generateSalt()
	if err != nil {
		return err
	}
	hash := passwordHasher(newPassword, salt)
	native := mysqlNativeHash(newPassword)

	a.mu.Lock()
	defer a.mu.Unlock()
	user, exists := a.users[username]
	if !exists {
		return ErrUserNotFound
	}
	user.Salt = salt
	user.PasswordHash = hash
	user.MySQLNativeHash = native
	// Revoke all active sessions for this user so password rotation takes effect immediately.
	for tok, sess := range a.sessions {
		if sess.Username == username {
			delete(a.sessions, tok)
		}
	}
	return a.persistLocked()
}
