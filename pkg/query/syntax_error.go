package query

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// SyntaxError is a statement the lexer or parser refused, with where it
// failed: Near is the statement's text from the failing token (at most 80
// characters, MySQL's %-.80s) and Line its line. Error() keeps the
// parser's own message; MySQLMessage is MySQL's 1064 wording.
type SyntaxError struct {
	Err  error
	Near string
	Line int
	// Message replaces MySQL's "You have an error in your SQL syntax..."
	// for the few errors its grammar words itself (partition functions).
	Message string
}

func (e *SyntaxError) Error() string { return e.Err.Error() }

func (e *SyntaxError) Unwrap() error { return e.Err }

// MySQLMessage is the error as MySQL 8.4 words a syntax error.
func (e *SyntaxError) MySQLMessage() string {
	if e.Message != "" {
		return fmt.Sprintf("%s near '%s' at line %d", e.Message, e.Near, e.Line)
	}
	return fmt.Sprintf("You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '%s' at line %d", e.Near, e.Line)
}

// syntaxErrorAt wraps err with the position of tok in input (the end of
// the input for EOF and synthesized tokens).
func syntaxErrorAt(err error, input string, tok Token) error {
	if err == nil || input == "" {
		return err
	}
	var already *SyntaxError
	if errors.As(err, &already) {
		return err // placed where it failed, also inside a wrapping error
	}
	pos := len(input)
	if tok.Type != TokenEOF && tok.End > 0 && tok.Pos <= len(input) {
		pos = tok.Pos
	}
	near := input[pos:]
	// The statement's own terminator is not part of the text MySQL shows.
	near = strings.TrimRight(near, " \t\r\n;")
	if utf8.RuneCountInString(near) > 80 {
		n := 0
		for i := range near {
			if n == 80 {
				near = near[:i]
				break
			}
			n++
		}
	}
	return &SyntaxError{Err: err, Near: near, Line: 1 + strings.Count(input[:pos], "\n")}
}
