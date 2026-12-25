package catalog

import (
	"encoding/hex"
	"sort"
	"strings"
	"testing"
)

// TestFoldPunctuationOrder pins the order of printable ASCII under each
// case-insensitive collation kind to MySQL 8.4's (ORDER BY of every
// character from 0x20 to 0x7e, HEX of each; letters pair with their
// capitals): general_ci weighs letters as capitals, the UCA collations
// put punctuation before digits.
func TestFoldPunctuationOrder(t *testing.T) {
	const unicodeOrder = "20 60 5E 5F 2D 2C 3B 3A 21 3F 2E 27 22 28 29 5B 5D 7B 7D 40 2A 2F 5C 26 23 25 2B 3C 3D 3E 7C 7E 24 30 31 32 33 34 35 36 37 38 39"
	const order0900 = "20 5F 2D 2C 3B 3A 21 3F 2E 27 22 28 29 5B 5D 7B 7D 40 2A 2F 5C 26 23 25 60 5E 2B 3C 3D 3E 7C 7E 24 30 31 32 33 34 35 36 37 38 39"
	const letters = " 41 61 42 62 43 63 44 64 45 65 46 66 47 67 48 68 49 69 4A 6A 4B 6B 4C 6C 4D 6D 4E 6E 4F 6F 50 70 51 71 52 72 53 73 54 74 55 75 56 76 57 77 58 78 59 79 5A 7A"
	for _, c := range []struct{ collation, want string }{
		{"utf8mb4_general_ci", "20 21 22 23 24 25 26 27 28 29 2A 2B 2C 2D 2E 2F 30 31 32 33 34 35 36 37 38 39 3A 3B 3C 3D 3E 3F 40" + letters + " 5B 5C 5D 5E 5F 60 7B 7C 7D 7E"},
		{"utf8mb4_unicode_ci", unicodeOrder + letters},
		{"utf8mb4_unicode_520_ci", unicodeOrder + letters},
		{"utf8mb4_0900_ai_ci", order0900 + letters},
		{"utf8mb4_0900_as_ci", order0900 + letters},
	} {
		k := collationFoldKind(c.collation)
		chars := make([]string, 0, 95)
		for b := byte(0x20); b < 0x7f; b++ {
			chars = append(chars, string([]byte{b}))
		}
		key := func(s string) string {
			return k.foldString(s + "a") // the PAD SPACE folds drop a trailing space
		}
		sort.SliceStable(chars, func(i, j int) bool { return key(chars[i]) < key(chars[j]) })
		got := make([]string, len(chars))
		for i, ch := range chars {
			got[i] = strings.ToUpper(hex.EncodeToString([]byte(ch)))
		}
		if g := strings.Join(got, " "); g != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.collation, g, c.want)
		}
	}
	// Strings: punctuation inside a word.
	g := collationFoldKind("utf8mb4_general_ci")
	if !(g.foldString("foobar") < g.foldString("foo_bar")) {
		t.Error("general_ci: want foobar < foo_bar")
	}
	u := collationFoldKind("utf8mb4_0900_ai_ci")
	if !(u.foldString("a_1") < u.foldString("a-1") && u.foldString("a-1") < u.foldString("a1") && u.foldString("a b") < u.foldString("ab")) {
		t.Error("0900_ai_ci: want a_1 < a-1 < a1 and 'a b' < ab")
	}
	if u.foldString("A_B") != u.foldString("a_b") || g.foldString("A_B") != g.foldString("a_b") {
		t.Error("case still folds next to punctuation")
	}
	// Other punctuation and symbols: MySQL's weights, before the digits
	// ('“' and '€' before '0', '…' as '...', ignorable soft hyphen).
	for _, c := range []struct{ collation, a, b string }{
		{"utf8mb4_0900_ai_ci", "“Hello", "0"},
		{"utf8mb4_0900_ai_ci", "-h", "–dash"},
		{"utf8mb4_unicode_ci", "€5", "5"},
		{"utf8mb4_unicode_520_ci", "«q", "(p"},
	} {
		k := collationFoldKind(c.collation)
		if !(k.foldString(c.a) < k.foldString(c.b)) {
			t.Errorf("%s: want %q < %q", c.collation, c.a, c.b)
		}
	}
	if u.foldString("a…") != u.foldString("a...") || u.foldString("co\u00adop") != u.foldString("coop") {
		t.Error("0900_ai_ci: want '…' = '...' and soft hyphens ignored")
	}
	if g.foldString("“a") < g.foldString("z") {
		t.Error("general_ci: '“' sorts after the letters")
	}
	// Characters past the BMP: one weight in general_ci (U+FFFD's) and
	// unicode_ci, their own in unicode_520_ci and 0900_ai_ci.
	uc := collationFoldKind("utf8mb4_unicode_ci")
	if g.foldString("a😀") != g.foldString("a😁") || g.foldString("😀") != g.foldString("\ufffd") ||
		uc.foldString("😀") != uc.foldString("𝄞") || uc.foldString("😀") == uc.foldString("\ufffd") ||
		uc.foldString("o😀") == uc.foldString("ø") || !(uc.foldString("😀") > uc.foldString("一")) {
		t.Error("general_ci/unicode_ci: want one weight past the BMP")
	}
	tk := collationFoldKind("utf8mb4_turkish_ci")
	if !(tk.foldString("oz") < tk.foldString("ö") && tk.foldString("öz") < tk.foldString("ø") && tk.foldString("ı") < tk.foldString("ħ")) {
		t.Error("turkish_ci: want oz < ö < öz < ø and ı < ħ")
	}
	if u.foldString("😀") == u.foldString("😁") || !(u.foldString("😀") < u.foldString("a")) {
		t.Error("0900_ai_ci: want emoji apart and before the letters")
	}
}
