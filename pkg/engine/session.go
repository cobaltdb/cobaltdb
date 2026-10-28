package engine

import (
	"context"
	"strings"
	"sync"
)

// Session holds the per-connection settings that SET changes, like MySQL
// session variables. The MySQL protocol server keeps one per connection
// (WithSession); without a session, SET statements are accepted and have no
// effect, as before.
type Session struct {
	mu               sync.Mutex
	foreignKeyChecks bool
	userVars         map[string]string
}

// NewSession returns a session with the default settings.
func NewSession() *Session {
	return &Session{foreignKeyChecks: true}
}

type sessionKey struct{}

// WithSession attaches s to ctx; statements run with the returned context
// read and change s.
func WithSession(ctx context.Context, s *Session) context.Context {
	return context.WithValue(ctx, sessionKey{}, s)
}

func sessionFrom(ctx context.Context) *Session {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(sessionKey{}).(*Session)
	return s
}

// ForeignKeyChecks reports whether foreign keys are enforced (MySQL
// FOREIGN_KEY_CHECKS, default on).
func (s *Session) ForeignKeyChecks() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.foreignKeyChecks
}

// applySet applies the assignments of a SET statement (the parser keeps its
// text as Variable and Value). It understands what mysqldump writes:
// SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0
// and SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS. User variables hold
// the values of such assignments; other system variables are ignored.
func (s *Session) applySet(variable, value string) {
	text := strings.ReplaceAll(variable, " ", "")
	if value != "" {
		text += "=" + value
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, assign := range strings.Split(text, ",") {
		lhs, rhs, ok := strings.Cut(assign, "=")
		if !ok {
			continue
		}
		lhs = strings.ReplaceAll(lhs, " ", "")
		rhs = s.resolveLocked(strings.TrimSpace(rhs))
		if strings.HasPrefix(lhs, "@") && !strings.HasPrefix(lhs, "@@") {
			if s.userVars == nil {
				s.userVars = make(map[string]string)
			}
			s.userVars[strings.ToUpper(lhs[1:])] = rhs
			continue
		}
		if systemVarName(lhs) == "FOREIGN_KEY_CHECKS" {
			// An unknown value (an unset user variable) restores the
			// default rather than leaving checks off.
			switch strings.ToUpper(rhs) {
			case "0", "OFF", "FALSE":
				s.foreignKeyChecks = false
			default:
				s.foreignKeyChecks = true
			}
		}
	}
}

// resolveLocked evaluates the right side of an assignment: @@system and
// @user variables, otherwise the literal with quotes removed.
func (s *Session) resolveLocked(rhs string) string {
	rhs = strings.ReplaceAll(rhs, " ", "")
	switch {
	case strings.HasPrefix(rhs, "@@"):
		if systemVarName(rhs) == "FOREIGN_KEY_CHECKS" {
			if s.foreignKeyChecks {
				return "1"
			}
			return "0"
		}
		return ""
	case strings.HasPrefix(rhs, "@"):
		return s.userVars[strings.ToUpper(rhs[1:])]
	}
	return strings.Trim(rhs, `'"`)
}

// systemVarName normalizes @@SESSION.x, SESSION x, @@x and x to X.
func systemVarName(name string) string {
	n := strings.ToUpper(strings.TrimPrefix(name, "@@"))
	for _, p := range []string{"SESSION.", "LOCAL.", "SESSION", "LOCAL"} {
		if strings.HasPrefix(n, p) && len(n) > len(p) {
			n = n[len(p):]
			break
		}
	}
	return n
}
