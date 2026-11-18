package query

// IsDashComment reports whether s[i:] starts a "--" line comment as MySQL
// reads it: the second dash must be followed by whitespace, a control
// character or the end of the input. Otherwise "--" is two minus signs:
// SELECT --1 is 1 and 5--2 is 7 (both failed to parse, the rest of the
// line being skipped as a comment).
func IsDashComment(s string, i int) bool {
	if i+1 >= len(s) || s[i] != '-' || s[i+1] != '-' {
		return false
	}
	return i+2 >= len(s) || s[i+2] <= ' '
}
