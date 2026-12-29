package query

import "testing"

// MySQL's 3854 writes six bytes of the value (convert_to_printable),
// ASCII up to 0x7F as is, and "..." when more follow (MySQL 8.4's
// messages).
func TestConversionErrorText(t *testing.T) {
	for in, want := range map[string]string{
		"\xff\xff\xff\xff\xff\xff":      `\xFF\xFF\xFF\xFF\xFF\xFF`,
		"\xff\xff\xff\xff\xff\xff\xff":  `\xFF\xFF\xFF\xFF\xFF\xFF...`,
		"\xffABCDEFG":                   `\xFFABCDE...`,
		"ABCDEF\xff":                    `ABCDEF...`,
		"Ab,\xe2\x82,\xe2\x82,\xe2\x82": `Ab,\xE2\x82,...`,
		"\x7f\xff":                      "\x7f" + `\xFF`,
	} {
		if got := conversionErrorText(in); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
