package integration

import (
	"context"
	"testing"
)

// TestSoundexMultibyteFirstLetter pins MySQL 8.4's results: a first letter
// outside ASCII is kept whole and as written (SOUNDEX wrote the first byte
// of its UTF-8 form, an invalid string), and padding counts characters.
func TestSoundexMultibyteFirstLetter(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, context.Background(),
		"SELECT SOUNDEX('Ü'), SOUNDEX('Çağrı'), SOUNDEX('Ömer Lütfi'), SOUNDEX('ébène'), SOUNDEX('Straße'), SOUNDEX('日本'), SOUNDEX('aÜb'), SOUNDEX('Tymczak')")
	if want := "Ü000|Ç600|Ö56431|é150|S360|日000|A100|T520"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// TestSoundexSkipsInvalidBytes pins MySQL 8.4: a byte that is no UTF-8
// (a binary string's) is no letter; it was taken as one ('\xbc000').
func TestSoundexSkipsInvalidBytes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	got := rowsToStr(t, db, context.Background(), "SELECT HEX(SOUNDEX(UNHEX('abc'))), HEX(SOUNDEX(UNHEX('bc41')))")
	if want := "|41303030"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
