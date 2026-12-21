package charset

import (
	"encoding/hex"
	"testing"
)

func unhex(t *testing.T, s string) string {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestDecodeMatchesMySQL holds conversions MySQL 8.4 gives for
// CONVERT(CONVERT(0x.. USING cs) USING utf8mb4).
func TestDecodeMatchesMySQL(t *testing.T) {
	cases := []struct{ cs, in, want string }{
		{"sjis", "955C", "表"}, // trail byte 0x5C is no backslash
		{"sjis", "5C", `\`},
		{"sjis", "815F", `\`},
		{"sjis", "B1", "ｱ"}, // half-width katakana
		{"sjis", "8162", "｜"},
		{"sjis", "61815C62", "a―b"},
		{"cp932", "EEEF", "ⅰ"},
		{"cp932", "FA40", "ⅰ"},
		{"ujis", "8FA2B7", "~"}, // JIS X 0212 three-byte code
		{"ujis", "A4A2", "あ"},
		{"euckr", "B0A1", "가"},
		{"gbk", "B0A1", "啊"},
		{"gb2312", "B0A1", "啊"},
		{"big5", "A15A", "\uFFFD"},
		{"gb18030", "81308130", "\u0080"},
		{"gb18030", "84318730", "\uFE70"},
		{"gb18030", "95328236", "\U00020000"},
		{"gb18030", "E3329A35", "\U0010FFFF"},
		{"latin1", "80", "€"},
		{"latin1", "81", "\u0081"},
		{"latin1", "E7", "ç"},
		{"swe7", "5B", "Ä"},
		{"koi8r", "C1", "а"},
		{"cp1251", "C0", "А"},
		{"latin5", "FD", "ı"},
	}
	for _, c := range cases {
		if got := Lookup(c.cs).Decode(unhex(t, c.in)); got != c.want {
			t.Errorf("%s decode %s = %q, want %q", c.cs, c.in, got, c.want)
		}
	}
}

// TestDecodeKeepsInvalidBytes: bytes that are no character stay as they
// are, so writing them to a text column fails as invalid UTF-8 does.
func TestDecodeKeepsInvalidBytes(t *testing.T) {
	cases := []struct{ cs, in, want string }{
		{"sjis", "6181", "6181"},     // lone lead byte at the end
		{"sjis", "812762", "812762"}, // lead byte before a quote
		{"sjis", "80", "80"},
		{"ascii", "E9", "E9"},
		{"gb18030", "E3329A36", "E3329A36"}, // past U+10FFFF: four bytes kept one by one
	}
	for _, c := range cases {
		got := Lookup(c.cs).Decode(unhex(t, c.in))
		if want := unhex(t, c.want); got != want {
			t.Errorf("%s decode %s = %x, want %s", c.cs, c.in, got, c.want)
		}
	}
}

// TestEncodeMatchesMySQL holds conversions MySQL 8.4 gives for
// CONVERT(CHAR(n USING utf32) USING cs).
func TestEncodeMatchesMySQL(t *testing.T) {
	cases := []struct{ cs, in, want string }{
		{"sjis", "表", "955C"},
		{"sjis", `a\b`, "61815F62"}, // MySQL writes '\' as 0x815F
		{"sjis", "€", "3F"},
		{"sjis", "😀", "3F"},
		{"cp932", "ⅰ", "FA40"},
		{"cp932", `\`, "5C"},
		{"ujis", "~", "7E"},
		{"big5", "\uFFFD", "A2CE"},
		{"tis620", "\uFFFD", "FF"},
		{"gb18030", "\u0080", "81308130"},
		{"gb18030", "\U0001F600", "9439FC36"},
		{"gb18030", "\U0010FFFF", "E3329A35"},
		{"latin1", "€ç", "80E7"},
		{"latin1", "ğ", "3F"},
		{"latin5", "ğ", "F0"},
		{"ascii", "é", "3F"},
		{"swe7", "Ä[", "5B3F"},
		{"ucs2", "a😀", "0061003F"},
		{"utf16", "a😀", "0061D83DDE00"},
		{"utf16le", "a😀", "61003DD800DE"},
		{"utf32", "a😀", "000000610001F600"},
	}
	for _, c := range cases {
		got := Lookup(c.cs).Encode(c.in)
		if want := unhex(t, c.want); got != want {
			t.Errorf("%s encode %q = %X, want %s", c.cs, c.in, got, c.want)
		}
	}
}

func TestEncodeKeepsInvalidUTF8(t *testing.T) {
	if got := Lookup("sjis").Encode("a\xffb"); got != "a\xffb" {
		t.Errorf("sjis encode of invalid UTF-8 = %q", got)
	}
}

func TestLookup(t *testing.T) {
	for _, cs := range []string{"", "utf8mb4", "utf8mb3", "utf8", "binary", "nosuch"} {
		if Lookup(cs) != nil {
			t.Errorf("Lookup(%q) is a codec", cs)
		}
	}
	c := Lookup("sjis")
	if c != Lookup("sjis") || c.Name() != "sjis" || c.MaxLen() != 2 || c.CollationID() != 13 {
		t.Errorf("sjis codec = %q %d %d", c.Name(), c.MaxLen(), c.CollationID())
	}
	if c := Lookup("gb18030"); c.MaxLen() != 4 || c.CollationID() != 248 {
		t.Errorf("gb18030 codec = %d %d", c.MaxLen(), c.CollationID())
	}
	if name, id := DefaultCollation("latin1"); name != "latin1_swedish_ci" || id != 8 {
		t.Errorf("latin1 default collation = %s %d", name, id)
	}
	if name, id := DefaultCollation("utf8mb4"); name != "utf8mb4_0900_ai_ci" || id != 255 {
		t.Errorf("utf8mb4 default collation = %s %d", name, id)
	}
	if c, ok := CollationByID(95); !ok || c.Name != "cp932_japanese_ci" || c.Charset != "cp932" {
		t.Errorf("collation 95 = %+v", c)
	}
	for name := range tableNames {
		if !Known(name) || Lookup(name) == nil {
			t.Errorf("%s is not known", name)
		}
		if _, id := DefaultCollation(name); id == 0 {
			t.Errorf("%s has no default collation", name)
		}
	}
	if Known("nosuch") || !Known("utf8mb4") || ClientAllowed("utf16") || !ClientAllowed("sjis") {
		t.Error("Known/ClientAllowed")
	}
}

// TestRoundTrip: every character a set decodes encodes back to a code
// that decodes to it again.
func TestRoundTrip(t *testing.T) {
	for name := range tableNames {
		c := Lookup(name)
		tb := c.table()
		for code, r := range tb.multi {
			n := int(code >> 32)
			b := make([]byte, n)
			for k := 0; k < n; k++ {
				b[k] = byte(code >> (8 * (n - 1 - k)))
			}
			if got := c.Decode(string(b)); got != string(r) {
				t.Fatalf("%s decode %X = %q, want %q", name, b, got, string(r))
			}
			enc := c.Encode(string(r))
			if enc == "?" {
				continue // MySQL writes some decoded characters as '?'
			}
			if back := c.Decode(enc); back != string(r) {
				t.Fatalf("%s: %q encodes to %X, which decodes to %q", name, string(r), enc, back)
			}
		}
	}
}

func BenchmarkDecodeSJIS(b *testing.B) {
	c := Lookup("sjis")
	s := c.Encode("SELECT * FROM 表 WHERE 名前 = 'テスト' AND id = 42")
	b.ReportAllocs()
	for b.Loop() {
		c.Decode(s)
	}
}

func BenchmarkEncodeASCII(b *testing.B) {
	c := Lookup("latin1")
	s := "plain ascii result value"
	b.ReportAllocs()
	for b.Loop() {
		c.Encode(s)
	}
}
