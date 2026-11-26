package integration

import "testing"

// SOUNDEX counts MySQL's letters: A-Z, a-z and every character from
// U+00C0 (my_uni_isalpha), so an emoji first character is kept and
// '💡' SOUNDS LIKE 0 is false; Unicode's letter class skipped it.
func TestSoundexMySQLLetters(t *testing.T) {
	db, ctx := p2db(t)
	if got, want := rowsToStr(t, db, ctx, "SELECT HEX(SOUNDEX('💡')), SOUNDEX('💡b'), SOUNDEX('aé💡b'), "+
		"HEX(SOUNDEX('é')), SOUNDEX('Müller'), '💡' SOUNDS LIKE 0, HEX(SOUNDEX('ªb'))"),
		"F09F92A1303030|💡100|A100|C3A9303030|M460|false|42303030"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
