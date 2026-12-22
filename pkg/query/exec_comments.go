package query

import "strings"

// StripExecutableComments removes the markers of MySQL executable comments
// (/*!NNNNN ... */) from sql and keeps their content, as MySQL does when it
// stores a statement's text (a comment for a version past MySQLVersionID
// is dropped whole). mysqldump wraps CREATE TRIGGER and CREATE VIEW
// in them; the stored definitions carried the markers into the next dump,
// which then nested them.
func StripExecutableComments(sql string) string {
	if !strings.Contains(sql, "/*!") {
		return sql
	}
	var b strings.Builder
	b.Grow(len(sql))
	inExec := false
	var quote byte
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		if quote != 0 {
			b.WriteByte(ch)
			if ch == '\\' && quote != '`' && i+1 < len(sql) {
				i++
				b.WriteByte(sql[i])
			} else if ch == quote {
				quote = 0
			}
			continue
		}
		switch {
		case ch == '\'' || ch == '"' || ch == '`':
			quote = ch
			b.WriteByte(ch)
		case !inExec && strings.HasPrefix(sql[i:], "/*!"):
			i += 3
			if version, ok := versionCommentNumber(sql[i:]); ok {
				i += 5
				if version > MySQLVersionID {
					// A newer server's text: a comment, as the lexer reads it.
					end := strings.Index(sql[i:], "*/")
					if end < 0 {
						i = len(sql)
						continue
					}
					i += end + 1 // the loop's i++ moves past the */
					continue
				}
			}
			i-- // the loop's i++ moves to the content
			inExec = true
		case inExec && strings.HasPrefix(sql[i:], "*/"):
			i++
			inExec = false
		default:
			b.WriteByte(ch)
		}
	}
	return strings.TrimSpace(b.String())
}
