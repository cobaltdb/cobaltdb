package query

import (
	"fmt"
	"strings"
)

// namedWindowError is the error MySQL gives for the statement's named
// windows, nil when they resolve: a reference to an undefined window
// (3579), a cycle of references (3580), a window defining PARTITION BY
// over another (3581), a reference to a window with a frame (3582), an
// ORDER BY over a window that has one (3583) and a name defined twice in
// one WINDOW clause (3591). expandNamedWindows, which rewrites the
// windows, left such statements to fail to parse or picked a
// definition. Names are statement-wide, as there.
func namedWindowError(tokens []Token) error {
	type def struct {
		name string // as written
		spec []Token
	}
	matchParen := func(i int) int {
		depth := 0
		for j := i; j < len(tokens); j++ {
			switch tokens[j].Type {
			case TokenLParen:
				depth++
			case TokenRParen:
				depth--
				if depth == 0 {
					return j
				}
			case TokenEOF:
				return -1
			}
		}
		return -1
	}
	defStart := func(i int) bool {
		return i+2 < len(tokens) && tokens[i].Type == TokenIdentifier && tokens[i+1].Type == TokenAs && tokens[i+2].Type == TokenLParen
	}
	defs := map[string]def{}
	var order []def
	var dupErr error
	for i := 0; i < len(tokens); i++ {
		if tokens[i].Type != TokenWindow || !defStart(i+1) {
			continue
		}
		clause := map[string]bool{}
		j := i + 1
		for {
			end := matchParen(j + 2)
			if end < 0 {
				return nil // left to the parser
			}
			d := def{name: tokens[j].Literal, spec: tokens[j+3 : end]}
			lower := strings.ToLower(d.name)
			if clause[lower] && dupErr == nil {
				dupErr = fmt.Errorf("Window '%s' is defined twice.", defs[lower].name) //nolint:staticcheck // MySQL's message (3591)
			}
			clause[lower] = true
			if _, seen := defs[lower]; !seen {
				defs[lower] = d
			}
			order = append(order, d)
			j = end + 1
			if j < len(tokens) && tokens[j].Type == TokenComma && defStart(j+1) {
				j++
				continue
			}
			break
		}
		i = j - 1
	}
	// clauses reports which clauses a specification holds at its own level.
	clauses := func(spec []Token) (partition, orderBy, frame bool) {
		depth := 0
		for _, t := range spec {
			switch t.Type {
			case TokenLParen:
				depth++
			case TokenRParen:
				depth--
			case TokenPartition:
				partition = partition || depth == 0
			case TokenOrder:
				orderBy = orderBy || depth == 0
			case TokenRows, TokenRange:
				frame = frame || depth == 0
			default:
				if depth == 0 && strings.EqualFold(t.Literal, "GROUPS") && t.Type == TokenIdentifier {
					frame = true
				}
			}
		}
		return
	}
	// inherits checks a specification starting with a window's name.
	inherits := func(name string, spec []Token) error {
		if len(spec) == 0 || spec[0].Type != TokenIdentifier {
			return nil
		}
		base, ok := defs[strings.ToLower(spec[0].Literal)]
		if !ok {
			return fmt.Errorf("Window name '%s' is not defined.", spec[0].Literal) //nolint:staticcheck // MySQL's message (3579)
		}
		partition, orderBy, _ := clauses(spec[1:])
		_, baseOrder, baseFrame := clauses(base.spec)
		switch {
		case partition:
			return fmt.Errorf("A window which depends on another cannot define partitioning.") //nolint:staticcheck // MySQL's message (3581)
		case baseFrame:
			return fmt.Errorf("Window '%s' has a frame definition, so cannot be referenced by another window.", base.name) //nolint:staticcheck // MySQL's message (3582)
		case orderBy && baseOrder:
			return fmt.Errorf("Window '%s' cannot inherit '%s' since both contain an ORDER BY clause.", name, base.name) //nolint:staticcheck // MySQL's message (3583)
		}
		return nil
	}
	for _, d := range order {
		if len(d.spec) > 0 && d.spec[0].Type == TokenIdentifier {
			if _, ok := defs[strings.ToLower(d.spec[0].Literal)]; !ok {
				return fmt.Errorf("Window name '%s' is not defined.", d.spec[0].Literal) //nolint:staticcheck // MySQL's message (3579)
			}
		}
	}
	for _, d := range order {
		seen := map[string]bool{strings.ToLower(d.name): true}
		for spec := d.spec; len(spec) > 0 && spec[0].Type == TokenIdentifier; {
			next := strings.ToLower(spec[0].Literal)
			if seen[next] {
				return fmt.Errorf("There is a circularity in the window dependency graph.") //nolint:staticcheck // MySQL's message (3580)
			}
			seen[next] = true
			spec = defs[next].spec
		}
	}
	for _, d := range order {
		if err := inherits(d.name, d.spec); err != nil {
			return err
		}
	}
	if dupErr != nil {
		return dupErr
	}
	// A window function in a window's specification is 3595.
	hasOver := func(spec []Token) bool {
		for _, t := range spec {
			if t.Type == TokenOver {
				return true
			}
		}
		return false
	}
	for _, d := range order {
		if hasOver(d.spec) {
			return fmt.Errorf("You cannot nest a window function in the specification of window '%s'.", d.name) //nolint:staticcheck // MySQL's message (3595)
		}
	}
	for i := 0; i+1 < len(tokens); i++ {
		if tokens[i].Type != TokenOver {
			continue
		}
		switch next := tokens[i+1]; next.Type {
		case TokenIdentifier:
			if _, ok := defs[strings.ToLower(next.Literal)]; !ok {
				return fmt.Errorf("Window name '%s' is not defined.", next.Literal) //nolint:staticcheck // MySQL's message (3579)
			}
		case TokenLParen:
			if end := matchParen(i + 1); end > 0 {
				if hasOver(tokens[i+2 : end]) {
					return fmt.Errorf("You cannot nest a window function in the specification of window '<unnamed window>'.") //nolint:staticcheck // MySQL's message (3595)
				}
				if err := inherits("<unnamed window>", tokens[i+2:end]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
