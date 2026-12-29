package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SHOW CREATE writes identifiers as MySQL's append_identifier does: in
// double quotes when the session's sql_mode has ANSI_QUOTES (a routine's
// own stored sql_mode for SHOW CREATE PROCEDURE/FUNCTION), and bare when
// sql_quote_show_create is off unless the name needs quoting (a keyword,
// a character other than a letter, digit or '_', or digits only).

// showCreateQuoting is the session's quoting for SHOW CREATE: ansi when
// sql_mode has ANSI_QUOTES, all when sql_quote_show_create is on.
func showCreateQuoting(sess *Session) (ansi, all bool) {
	if sess == nil {
		return false, true
	}
	sess.mu.Lock()
	ansi = sess.ansiQuotes
	sess.mu.Unlock()
	all = true
	if v, ok := sess.variable("@@sql_quote_show_create"); ok {
		switch x := v.(type) {
		case int64:
			all = x != 0
		case string:
			all = !strings.EqualFold(x, "OFF") && x != "0"
		}
	}
	return ansi, all
}

// identifierNeedsQuotes is MySQL's require_quotes plus is_keyword.
func identifierNeedsQuotes(name string) bool {
	if name == "" || query.IsMySQLKeyword(name) {
		return true
	}
	digits := true
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
			digits = false
		default:
			return true
		}
	}
	return digits
}

// requoteShowCreate rewrites the backquoted identifiers of a SHOW CREATE
// text for the session's quoting, leaving string literals alone; after
// the first limit identifiers (a routine's or trigger's header; < 0: no
// limit) the rest, a body as written, is kept. In a CREATE TABLE (table)
// the expressions MySQL stores as text keep their backquotes under
// ANSI_QUOTES: generated columns, DEFAULT (expr) and functional key
// parts (identifiers three parentheses deep), and CHECK constraints are
// kept as they are.
func requoteShowCreate(text string, ansi, all bool, limit int, table bool) string {
	if !ansi && all {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	seen, depth, checkDepth := 0, 0, -1
	for i := 0; i < len(text); i++ {
		c := text[i]
		if limit >= 0 && seen >= limit {
			b.WriteString(text[i:])
			break
		}
		if table && checkDepth >= 0 {
			// Inside CHECK (...): copied as it is.
			switch c {
			case '(':
				depth++
			case ')':
				depth--
				if depth == checkDepth {
					checkDepth = -1
				}
			}
			b.WriteByte(c)
			continue
		}
		switch c {
		case '(':
			if table && depth == 1 && strings.HasSuffix(text[:i], "CHECK ") {
				checkDepth = depth
			}
			depth++
			b.WriteByte(c)
		case ')':
			depth--
			b.WriteByte(c)
		case '\'':
			j := i + 1
			for j < len(text) {
				if text[j] == '\\' && j+1 < len(text) {
					j += 2
					continue
				}
				if text[j] == '\'' {
					if j+1 < len(text) && text[j+1] == '\'' {
						j += 2
						continue
					}
					break
				}
				j++
			}
			if j >= len(text) {
				j = len(text) - 1
			}
			b.WriteString(text[i : j+1])
			i = j
		case '`':
			var name strings.Builder
			j := i + 1
			for j < len(text) {
				if text[j] == '`' {
					if j+1 < len(text) && text[j+1] == '`' {
						name.WriteByte('`')
						j += 2
						continue
					}
					break
				}
				name.WriteByte(text[j])
				j++
			}
			if j >= len(text) {
				b.WriteString(text[i:]) // unterminated: as it is
				return b.String()
			}
			n := name.String()
			switch {
			case !all && !identifierNeedsQuotes(n):
				b.WriteString(n)
			case ansi && !(table && depth >= 3):
				b.WriteString(`"` + strings.ReplaceAll(n, `"`, `""`) + `"`)
			default:
				b.WriteString("`" + strings.ReplaceAll(n, "`", "``") + "`")
			}
			seen++
			i = j
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// sqlModeHasANSIQuotes reports whether a stored sql_mode quotes
// identifiers with double quotes.
func sqlModeHasANSIQuotes(mode string) bool {
	for _, m := range strings.Split(strings.ToUpper(mode), ",") {
		if m == "ANSI_QUOTES" || m == "ANSI" {
			return true
		}
	}
	return false
}
