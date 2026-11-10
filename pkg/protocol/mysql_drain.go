package protocol

import (
	"context"
	"sync"
	"time"
)

// Graceful shutdown. Stopping the server used to wait out the whole drain
// timeout (10 s) whether or not connections were active, and then closed
// every connection, so `docker stop` (SIGKILL after 10 s) killed it before
// it had shut down cleanly. Drain stops accepting, closes connections that
// are between commands right away (as MySQL's shutdown does; an open
// transaction is rolled back by the connection's cleanup) and waits for
// the ones running a command to finish it; Close then cancels whatever is
// still running.

// drainState tells Drain whether a connection is inside a command.
type drainState struct {
	mu      sync.Mutex
	busy    bool
	closing bool
}

// enter marks the start of a command, or reports false when the
// connection is being closed by a drain (the command is not run).
func (d *drainState) enter() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closing {
		return false
	}
	d.busy = true
	return true
}

// leave marks the end of a command (its response written).
func (d *drainState) leave() {
	d.mu.Lock()
	d.busy = false
	d.mu.Unlock()
}

// closeIfIdle marks an idle connection as closing and reports whether it
// was idle.
func (d *drainState) closeIfIdle() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.busy {
		return false
	}
	d.closing = true
	return true
}

// drainPollInterval is how often Drain looks for connections that went
// idle.
const drainPollInterval = 20 * time.Millisecond

// Drain stops accepting connections and returns once every connection has
// ended: idle ones (and ones still authenticating) are closed at once,
// busy ones as soon as their command is answered. It returns ctx's error
// when ctx ends first; Close then cancels the remaining statements.
func (s *MySQLServer) Drain(ctx context.Context) error {
	s.mu.Lock()
	listener := s.listener
	s.mu.Unlock()
	if listener != nil {
		_ = listener.Close() // the accept loop ends; Close ignores a second close
	}
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		remaining := len(s.clients)
		for id, conn := range s.clients {
			client := s.sessions[id]
			if client == nil || client.drain.closeIfIdle() {
				_ = conn.Close()
			}
		}
		s.mu.Unlock()
		if remaining == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
