package auth

import (
	"errors"
	"sync"
	"testing"
)

// TestAuthEventHookReportsEveryLoginAttempt: failed logins were not recorded
// anywhere (S6). Both login paths now report every attempt to the hook the
// server connects to the audit log.
func TestAuthEventHookReportsEveryLoginAttempt(t *testing.T) {
	a := NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("alice", "correct-horse-1", false); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var events []AuthEvent
	a.SetAuthEventHook(func(e AuthEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	})

	if _, err := a.AuthenticateFrom("alice", "correct-horse-1", "10.0.0.1"); err != nil {
		t.Fatalf("valid login: %v", err)
	}
	if _, err := a.AuthenticateFrom("alice", "wrong", "10.0.0.2"); err == nil {
		t.Fatal("wrong password accepted")
	}
	if _, err := a.AuthenticateFrom("mallory", "whatever", "10.0.0.3"); err == nil {
		t.Fatal("unknown user accepted")
	}
	if err := a.VerifyMySQLNativeChallengeFrom("alice", "10.0.0.4", make([]byte, 20), make([]byte, 20)); err == nil {
		t.Fatal("bad MySQL challenge response accepted")
	}

	want := []AuthEvent{
		{Username: "alice", Source: "10.0.0.1", Method: "password", Success: true},
		{Username: "alice", Source: "10.0.0.2", Method: "password"},
		{Username: "mallory", Source: "10.0.0.3", Method: "password"},
		{Username: "alice", Source: "10.0.0.4", Method: "mysql_native_password"},
	}
	if len(events) != len(want) {
		t.Fatalf("got %d events, want %d: %+v", len(events), len(want), events)
	}
	for i, w := range want {
		e := events[i]
		if e.Username != w.Username || e.Source != w.Source || e.Method != w.Method || e.Success != w.Success {
			t.Fatalf("event %d = %+v, want %+v", i, e, w)
		}
		if !e.Success && !errors.Is(e.Err, ErrInvalidCredentials) {
			t.Fatalf("event %d: failure without its cause: %v", i, e.Err)
		}
	}

	a.SetAuthEventHook(nil)
	if _, err := a.AuthenticateFrom("alice", "wrong", "10.0.0.5"); err == nil {
		t.Fatal("wrong password accepted")
	}
	if len(events) != len(want) {
		t.Fatal("a removed hook still received events")
	}
}
