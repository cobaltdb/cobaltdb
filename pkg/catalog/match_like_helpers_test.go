package catalog

// matchLikeSimple matches s against a SQL LIKE pattern (case-sensitively,
// which is this engine's established LIKE semantics). It uses the standard
// iterative two-pointer algorithm with a single backtrack point, giving
// O(len(s)*len(pattern)) worst case instead of the exponential blowup of a
// recursive matcher on patterns like %a%a%a%. It operates on runes so `_`
// matches exactly one character, not one byte.
func matchLikeSimple(s, pattern string, escapeChar ...byte) bool {
	var esc rune
	if len(escapeChar) > 0 && escapeChar[0] != 0 {
		esc = rune(escapeChar[0])
	}
	return matchLikeRunes(s, pattern, esc)
}
