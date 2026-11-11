package query

import "strings"

// SplitStatements splits a script into ';'-terminated statements; each
// keeps its terminator and the text up to it. Semicolons do not split
// inside string literals ('...' and "..." with doubled-quote and backslash
// escapes, as the lexer reads them), `backtick` identifiers, comments
// (--, # and /* */) or the BEGIN ... END body of a CREATE TRIGGER,
// PROCEDURE, FUNCTION or EVENT (and ALTER EVENT) (nested BEGIN and CASE ... END included; END IF,
// END LOOP, END WHILE and END REPEAT do not close a block). A
// transaction's "BEGIN;" still ends at its semicolon.
func SplitStatements(sql string) []string {
	var statements []string
	var current strings.Builder
	inQuote := byte(0)      // the quote character of the open literal
	inCompound := false     // inside a CREATE TRIGGER/PROCEDURE/FUNCTION body
	blockDepth := 0         // BEGIN/CASE ... END nesting within the body
	inLineComment := false  // inside a -- or # comment
	inBlockComment := false // inside a /* */ comment

	isWordByte := func(b byte) bool {
		return b == '_' || b == '$' || b >= 0x80 || (b >= '0' && b <= '9') || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
	}
	isLetter := func(b byte) bool {
		return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
	}

	n := len(sql)
	for i := 0; i < n; i++ {
		ch := sql[i]
		switch {
		case inQuote != 0:
			current.WriteByte(ch)
			switch {
			case ch == '\\' && inQuote != '`' && i+1 < n:
				current.WriteByte(sql[i+1])
				i++
			case ch == inQuote && i+1 < n && sql[i+1] == inQuote:
				current.WriteByte(sql[i+1])
				i++
			case ch == inQuote:
				inQuote = 0
			}
			continue
		case inLineComment:
			current.WriteByte(ch)
			if ch == '\n' {
				inLineComment = false
			}
			continue
		case inBlockComment:
			current.WriteByte(ch)
			if ch == '*' && i+1 < n && sql[i+1] == '/' {
				current.WriteByte('/')
				i++
				inBlockComment = false
			}
			continue
		case ch == '\'' || ch == '"' || ch == '`':
			inQuote = ch
			current.WriteByte(ch)
			continue
		case ch == '-' && i+1 < n && sql[i+1] == '-', ch == '#':
			inLineComment = true
			current.WriteByte(ch)
			continue
		case ch == '/' && i+1 < n && sql[i+1] == '*':
			current.WriteString("/*")
			i++
			inBlockComment = true
			continue
		}

		// Keyword detection on word boundaries.
		if isLetter(ch) && (i == 0 || !isWordByte(sql[i-1])) {
			j := i
			for j < n && isWordByte(sql[j]) {
				j++
			}
			word := sql[i:j]
			current.WriteString(word)
			switch strings.ToUpper(word) {
			case "BEGIN":
				if inCompound {
					blockDepth++
				} else {
					up := strings.ToUpper(skipLeadingComments(StripExecutableComments(current.String())))
					if (strings.HasPrefix(up, "CREATE") || strings.HasPrefix(up, "ALTER EVENT")) &&
						(strings.Contains(up, "TRIGGER") || strings.Contains(up, "PROCEDURE") || strings.Contains(up, "FUNCTION") ||
							strings.Contains(up, "EVENT")) {
						inCompound = true
						blockDepth = 1
					}
				}
			case "CASE":
				if inCompound {
					blockDepth++
				}
			case "END":
				if inCompound {
					// END IF/LOOP/WHILE/REPEAT close statements that were not
					// counted; END CASE closes a counted CASE. The closing word
					// is consumed so CASE is not counted again.
					k := j
					for k < n && (sql[k] == ' ' || sql[k] == '\t' || sql[k] == '\n' || sql[k] == '\r') {
						k++
					}
					m := k
					for m < n && isWordByte(sql[m]) {
						m++
					}
					switch strings.ToUpper(sql[k:m]) {
					case "IF", "LOOP", "WHILE", "REPEAT":
						current.WriteString(sql[j:m])
						i = m - 1
						continue
					case "CASE":
						current.WriteString(sql[j:m])
						j = m
					}
					blockDepth--
					if blockDepth <= 0 {
						inCompound = false
						blockDepth = 0
					}
				}
			}
			i = j - 1
			continue
		}

		current.WriteByte(ch)
		if ch == ';' && !inCompound {
			statements = append(statements, current.String())
			current.Reset()
		}
	}

	if current.Len() > 0 {
		statements = append(statements, current.String())
	}
	return statements
}

// skipLeadingComments drops whitespace and /* */, -- and # comments from
// the start of a statement, so a commented CREATE PROCEDURE is still seen
// as one (Mattermost's migrations open with a /* ... */ description).
func skipLeadingComments(s string) string {
	for {
		s = strings.TrimSpace(s)
		switch {
		case strings.HasPrefix(s, "/*"):
			end := strings.Index(s[2:], "*/")
			if end < 0 {
				return ""
			}
			s = s[end+4:]
		case strings.HasPrefix(s, "--"), strings.HasPrefix(s, "#"):
			end := strings.IndexByte(s, '\n')
			if end < 0 {
				return ""
			}
			s = s[end+1:]
		default:
			return s
		}
	}
}
