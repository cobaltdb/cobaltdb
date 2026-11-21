package catalog

import "strings"

// MySQL's regular expressions are ICU's, whose classes are Unicode:
// [[:alpha:]] and \w match 'é' and 'İ', [[:digit:]] and \d any decimal
// digit, [[:punct:]] punctuation only ('$' and '+' are symbols). Go's
// are ASCII, so 'çağrı' REGEXP '^[[:alpha:]]+$' was false. icuRegexp
// rewrites the classes into Go's Unicode classes before compiling.

// icuPOSIXClasses maps a POSIX class name to the Unicode classes ICU
// gives it, written to sit inside a bracket expression.
var icuPOSIXClasses = map[string]string{
	"alpha": `\p{L}\p{M}`,
	"upper": `\p{Lu}`,
	"lower": `\p{Ll}`,
	"digit": `\p{Nd}`,
	"alnum": `\p{L}\p{M}\p{Nd}`,
	"punct": `\p{P}`,
	"space": `\s\p{Z}\x{0B}\x{85}`,
}

// icuEscapes maps \w, \d and \s to their Unicode classes (bracket
// content); the upper-case forms are their complements outside brackets.
var icuEscapes = map[byte]string{
	'w': `\p{L}\p{M}\p{Nd}\p{Pc}`,
	'd': `\p{Nd}`,
	's': `\s\p{Z}\x{0B}\x{85}`,
}

// icuRegexp rewrites ICU's Unicode classes in pattern into Go syntax.
func icuRegexp(pattern string) string {
	if !strings.ContainsAny(pattern, `[\`) {
		return pattern
	}
	var b strings.Builder
	inClass := false
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		switch {
		case c == '\\' && i+1 < len(pattern):
			n := pattern[i+1]
			if cls, ok := icuEscapes[n]; ok {
				if inClass {
					b.WriteString(cls)
				} else {
					b.WriteString("[" + cls + "]")
				}
				i++
				continue
			}
			if lower := n | 0x20; n >= 'A' && n <= 'Z' && !inClass {
				if cls, ok := icuEscapes[lower]; ok {
					b.WriteString("[^" + cls + "]")
					i++
					continue
				}
			}
			b.WriteByte(c)
			b.WriteByte(n)
			i++
		case c == '[' && !inClass:
			inClass = true
			b.WriteByte(c)
			// A ']' first in the class (after an optional '^') is literal.
			if i+1 < len(pattern) && pattern[i+1] == '^' {
				b.WriteByte('^')
				i++
			}
			if i+1 < len(pattern) && pattern[i+1] == ']' {
				b.WriteString(`\]`)
				i++
			}
		case c == '[' && inClass && strings.HasPrefix(pattern[i:], "[:"):
			end := strings.Index(pattern[i+2:], ":]")
			if end < 0 {
				b.WriteByte(c)
				continue
			}
			name := pattern[i+2 : i+2+end]
			if cls, ok := icuPOSIXClasses[name]; ok {
				b.WriteString(cls)
			} else {
				b.WriteString(pattern[i : i+2+end+2])
			}
			i += 2 + end + 1
		case c == ']' && inClass:
			inClass = false
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}
